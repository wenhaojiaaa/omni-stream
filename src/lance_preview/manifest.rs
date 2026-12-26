//! Read manifests one protobuf field at a time. Only the fragments
//! intersecting this page are passed to Lance, with their original IDs intact.
use std::{io, ops::Range, sync::Arc};

use futures::{StreamExt, TryStreamExt, stream};
use lance::{Dataset, Error, Result, dataset::builder::DatasetBuilder, session::Session};
use lance_io::{
  object_store::{ObjectStoreProvider, ObjectStoreRegistry},
  utils::read_metadata_offset,
};
use lance_table::{
  feature_flags::FLAG_FRAGMENT_TREE,
  format::{MAGIC, pb},
  io::commit::{CommitHandler, ConditionalPutCommitHandler},
};
use object_store::path::Path;
use prost::{Message, encoding};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::io::StreamReader;

use super::{sparse, store::DatasetStore, tree};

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

impl Window {
  pub(super) fn include(&mut self, rows: usize, range: &Range<usize>) -> Result<bool> {
    let start = self.total;
    self.fragments += 1;
    self.total = start
      .checked_add(rows)
      .ok_or_else(|| Error::io("Lance row count overflow"))?;
    if self.total <= range.start {
      self.start = self.total;
    }
    Ok(rows > 0 && start < range.end && self.total > range.start)
  }
}

pub(super) fn offset(footer: &bytes::Bytes, end: usize) -> Result<usize> {
  let offset = read_metadata_offset(footer)?;
  if !footer.ends_with(MAGIC) || end < 4 || offset > end - 4 {
    return Err(Error::io("invalid Lance manifest footer"));
  }
  Ok(offset)
}

pub(super) async fn open(
  store: Arc<DatasetStore>,
  version: Option<u64>,
  range: Range<usize>,
  budget: usize,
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
  registry.insert("memory", store.clone());
  let mut builder = DatasetBuilder::from_uri(URI)
    .with_session(Arc::new(Session::new(0, 2 << 20, registry)))
    .with_version(location.version);
  let reader = storage.open(&location.path).await?;
  let size = match location.size {
    Some(size) => size as usize,
    None => reader.size().await?,
  };
  let mut window = None;
  if size >= 20 {
    let end = size - 16;
    let footer = reader.get_range(end..size).await?;
    let offset = offset(&footer, end)?;
    let plan = if size > BLOCK {
      sparse::lookup(&store, &location.path, offset..end, &range).await?
    } else {
      None
    };
    let mut local = range.clone();
    let ranges = if let Some(plan) = &plan {
      local = local.start - plan.rows.start..local.end.saturating_sub(plan.rows.start);
      plan.ranges.clone()
    } else {
      [offset..end, 0..0, 0..0]
    };
    let len = ranges.iter().map(Range::len).sum::<usize>() - 4;
    let mut streams = Vec::with_capacity(3);
    for r in ranges {
      if !r.is_empty() {
        streams.push(reader.get_range_stream(r).await?);
      }
    }
    let stream = stream::iter(streams).flatten().map_err(io::Error::other);
    let mut input = StreamReader::new(stream);
    if input.read_u32_le().await? as usize != end - offset - 4 {
      return Err(Error::io("invalid Lance manifest length"));
    }
    if let Some((mut page, mut bytes)) = select(&mut input, len, local, None).await? {
      if let Some(plan) = plan {
        plan.apply(&mut page).await?;
      } else if page.fragments == 0 {
        let manifest = pb::Manifest::decode(bytes.as_slice())?;
        if manifest.fragment_tree.is_some() {
          (page, bytes) = tree::resolve(&storage, manifest, range, budget).await?;
        }
      }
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
pub(super) async fn select(
  input: &mut (impl AsyncRead + Unpin),
  len: usize,
  range: Range<usize>,
  mut index: Option<&mut sparse::Index>,
) -> Result<Option<(Window, Vec<u8>)>> {
  let mut remaining = len;
  let mut page = Window::default();
  let mut selected = Vec::new();
  let mut buf = vec![0; len.min(BLOCK)];
  let mut tree = false;
  let mut tree_flags = false;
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
      if matches!(tag, 9 | 10) {
        encoding::check_wire_type(encoding::WireType::Varint, wire)?;
        tree_flags |= encoding::decode_varint(&mut &value[..])? & FLAG_FRAGMENT_TREE != 0;
      }
      if tag == 22 {
        if tree || page.fragments != 0 || index.is_some() {
          return Err(Error::io("expected a single Lance fragment layout"));
        }
        tree = true;
      }
      // Manifest.fragments is repeated DataFragment (field 2).
      if tag == 2 {
        if tree {
          return Err(Error::io("mixed Lance fragment layouts"));
        }
        encoding::check_wire_type(encoding::WireType::LengthDelimited, wire)?;
        let Some(rows) = FragmentRows::decode_length_delimited(value)?.count()? else {
          return Ok(None);
        };
        if let Some(index) = index.as_deref_mut() {
          let end = len - remaining - rest.len();
          index.record(&page, end - bytes.len()..end)?;
        }
        if !page.include(rows, &range)? {
          continue;
        }
      }
      if index.is_none() {
        selected.extend_from_slice(bytes);
      }
    }
    let consumed = filled - rest.len();
    buf.copy_within(consumed..filled, 0);
    filled -= consumed;
  }
  if tree_flags != tree {
    return Err(Error::io("inconsistent Lance fragment tree flags"));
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
      let result = select(&mut bytes.as_slice(), bytes.len(), 0..1, None).await;
      if deleted == 0 {
        assert!(result.unwrap().is_none());
      } else {
        assert!(result.is_err());
      }
      bytes.pop();
      assert!(
        select(&mut bytes.as_slice(), bytes.len(), 0..1, None)
          .await
          .is_err()
      );
    }
  }
}
