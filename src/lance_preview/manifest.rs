//! Read large flat manifests one protobuf field at a time. Only the fragments
//! intersecting this page are passed to Lance, with their original IDs intact.
use std::{io, ops::Range, sync::Arc};

use futures::TryStreamExt;
use lance::{Dataset, Error, Result, dataset::builder::DatasetBuilder, session::Session};
use lance_io::{
  object_store::{ObjectStoreProvider, ObjectStoreRegistry},
  utils::read_metadata_offset,
};
use lance_table::{
  format::{MAGIC, pb},
  io::commit::{CommitHandler, ConditionalPutCommitHandler},
};
use object_store::path::Path;
use prost::{Message, encoding};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::io::StreamReader;

use super::store::DatasetStore;

const BLOCK: usize = 64 << 10;
const URI: &str = "memory:///dataset";

// Project only the two DataFragment fields needed for logical offsets. Prost
// skips paths, column maps and inline row IDs without allocating them.
#[derive(Message)]
struct FragmentRows {
  #[prost(message, optional, tag = "3")]
  deletion_file: Option<pb::DeletionFile>,
  #[prost(uint64, tag = "4")]
  physical_rows: u64,
}

impl FragmentRows {
  fn count(self) -> Result<Option<usize>> {
    let deleted = match self.deletion_file {
      Some(file) if file.num_deleted_rows == 0 => return Ok(None),
      Some(file) => file.num_deleted_rows,
      None => 0,
    };
    if self.physical_rows == 0 {
      return Ok(None);
    }
    let rows = self
      .physical_rows
      .checked_sub(deleted)
      .ok_or_else(|| Error::io("invalid Lance deletion count"))?;
    Ok(Some(
      usize::try_from(rows).map_err(|_| Error::io("Lance row count overflow"))?,
    ))
  }
}

#[derive(Default)]
pub(super) struct Window {
  pub total: usize,
  pub fragments: usize,
  pub start: usize,
}

pub(super) async fn open(
  store: Arc<DatasetStore>,
  version: Option<u64>,
  range: Range<usize>,
) -> Result<(Dataset, Option<Window>)> {
  let storage = store.new_store(URI.parse()?, &Default::default()).await?;
  let base = Path::from("dataset");
  let location = match version {
    Some(v) => {
      ConditionalPutCommitHandler
        .resolve_version_location(&base, v, &storage.inner)
        .await?
    }
    None => {
      ConditionalPutCommitHandler
        .resolve_latest_location(&base, &storage)
        .await?
    }
  };
  let registry = Arc::new(ObjectStoreRegistry::empty());
  registry.insert("memory", store);
  let mut builder = DatasetBuilder::from_uri(URI)
    .with_session(Arc::new(Session::new(0, 2 << 20, registry)))
    .with_version(location.version);
  let reader = storage.open(&location.path).await?;
  let size = match location.size {
    Some(size) => size as usize,
    None => reader.size().await?,
  };
  let mut window = None;
  if size > BLOCK {
    let end = size - 16;
    let footer = reader.get_range(end..size).await?;
    let offset = read_metadata_offset(&footer)?;
    if !footer.ends_with(MAGIC) || offset > end - 4 {
      return Err(Error::io("invalid Lance manifest footer"));
    }
    let stream = reader.get_range_stream(offset..end).await?;
    let mut input = StreamReader::new(stream.map_err(io::Error::other));
    if input.read_u32_le().await? as usize != end - offset - 4 {
      return Err(Error::io("invalid Lance manifest length"));
    }
    if let Some((page, bytes)) = select(&mut input, end - offset - 4, range).await? {
      builder = builder.with_serialized_manifest(&bytes)?;
      window = Some(page);
    }
  }
  let ds = builder.load().await?;
  if ds.manifest().version != location.version {
    return Err(Error::io("Lance snapshot version mismatch"));
  }
  Ok((ds, window))
}

// Keep the wire representation of schema, feature flags and selected fragments.
// A field may straddle reads. Leave oversized fields and legacy row counts to
// the normal SDK loader, sharing the remaining budget and pinned version.
async fn select(
  input: &mut (impl AsyncRead + Unpin),
  mut remaining: usize,
  range: Range<usize>,
) -> Result<Option<(Window, Vec<u8>)>> {
  let mut page = Window::default();
  let mut selected = Vec::new();
  let mut buf = vec![0; BLOCK];
  let mut filled = 0;
  while remaining > 0 {
    if filled == BLOCK {
      return Ok(None);
    }
    let count = remaining.min(BLOCK - filled);
    input.read_exact(&mut buf[filled..filled + count]).await?;
    remaining -= count;
    filled += count;

    let mut rest = &buf[..filled];
    while !rest.is_empty() {
      let mut tail = rest;
      let field = encoding::decode_key(&mut tail).and_then(|(tag, wire)| {
        let value = tail;
        encoding::skip_field(wire, tag, &mut tail, Default::default())?;
        Ok((tag, wire, value))
      });
      let (tag, wire, value) = match field {
        Ok(field) => field,
        Err(_) if remaining > 0 => break,
        Err(e) => return Err(e.into()),
      };
      let bytes = &rest[..rest.len() - tail.len()];
      rest = tail;
      if tag == 22 {
        return Ok(None); // A fragment tree must be resolved by Lance.
      }
      // Manifest.fragments is repeated DataFragment (field 2).
      if tag == 2 {
        encoding::check_wire_type(encoding::WireType::LengthDelimited, wire)?;
        let Some(rows) = FragmentRows::decode_length_delimited(value)?.count()? else {
          return Ok(None);
        };
        let start = page.total;
        page.fragments += 1;
        page.total = start
          .checked_add(rows)
          .ok_or_else(|| Error::io("Lance row count overflow"))?;
        if page.total <= range.start {
          page.start = page.total;
        }
        if rows == 0 || start >= range.end || page.total <= range.start {
          continue;
        }
      }
      selected.extend_from_slice(bytes);
    }
    let consumed = filled - rest.len();
    buf.copy_within(consumed..filled, 0);
    filled -= consumed;
  }
  Ok(Some((page, selected)))
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn missing_counts_fall_back_but_corrupt_counts_and_truncation_fail() {
    let mut fragment = pb::DataFragment {
      physical_rows: 3,
      deletion_file: Some(pb::DeletionFile::default()),
      ..Default::default()
    };
    for deleted in [0, 4] {
      fragment.deletion_file.as_mut().unwrap().num_deleted_rows = deleted;
      let mut bytes = Vec::new();
      encoding::message::encode(2, &fragment, &mut bytes);
      let result = select(&mut bytes.as_slice(), bytes.len(), 0..1).await;
      if deleted == 0 {
        assert!(result.unwrap().is_none());
      } else {
        assert!(result.is_err());
      }
      bytes.pop();
      assert!(
        select(&mut bytes.as_slice(), bytes.len(), 0..1)
          .await
          .is_err()
      );
    }
  }
}
