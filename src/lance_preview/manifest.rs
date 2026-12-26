//! Read flat manifests one protobuf field at a time. Only the fragments
//! intersecting this page are passed to Lance, with their original IDs intact.
use std::{io, ops::Range, sync::Arc};

use futures::{StreamExt, TryStreamExt, stream};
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

use super::{sparse, store::DatasetStore};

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
  incomplete: bool,
}

impl Window {
  fn include(&mut self, rows: usize, range: &Range<usize>) -> Result<bool> {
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
) -> Result<(Dataset, Window)> {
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
  let builder = DatasetBuilder::from_uri(URI)
    .with_session(Arc::new(Session::new(0, 2 << 20, registry)))
    .with_version(location.version);
  let reader = storage.open(&location.path).await?;
  let size = match location.size {
    Some(size) => size as usize,
    None => reader.size().await?,
  };
  if size < 20 {
    return Err(Error::io("truncated Lance manifest"));
  }
  let end = size - 16;
  let plan = sparse::lookup(&store, &location.path, &range).await?;
  // A single bounded range is enough for a small, unindexed snapshot.
  let whole = plan.is_none() && size <= BLOCK && store.can_read(size);
  let tail = reader
    .get_range(if whole { 0..size } else { end..size })
    .await?;
  let offset = offset(&tail, end)?;
  let (mut page, bytes) = if whole {
    read(&mut &tail[offset..end], end - offset, end - offset, range).await?
  } else {
    let (ranges, local) = if let Some(plan) = &plan {
      let start = plan.rows.start;
      (
        plan.ranges(offset..end)?,
        range.start - start..range.end - start,
      )
    } else {
      ([offset..end, 0..0, 0..0], range)
    };
    let len = ranges.iter().map(Range::len).sum();
    let mut streams = Vec::with_capacity(3);
    for r in ranges {
      if !r.is_empty() {
        streams.push(reader.get_range_stream(r).await?);
      }
    }
    let stream = stream::iter(streams).flatten().map_err(io::Error::other);
    let mut input = StreamReader::new(stream);
    let (mut page, bytes) = read(&mut input, end - offset, len, local).await?;
    if let Some(plan) = plan {
      if page.incomplete {
        return Err(Error::io("incomplete indexed Lance fragment"));
      }
      plan.apply(&store, &location.path, &mut page).await?;
    }
    (page, bytes)
  };
  let builder = builder.with_serialized_manifest(&bytes)?;
  drop(bytes);
  let ds = builder.load().await?;
  if ds.manifest().version != location.version {
    return Err(Error::io("Lance snapshot version mismatch"));
  }
  if !ds.manifest().base_paths.is_empty() {
    return Err(Error::not_supported_source(
      "external Lance base paths".into(),
    ));
  }
  if page.incomplete {
    page.total = page
      .total
      .checked_add(ds.count_rows(None).await?)
      .ok_or_else(|| Error::io("Lance row count overflow"))?;
  }
  Ok((ds, page))
}

// Sparse reads omit fragment blocks but retain the original length prefix.
async fn read(
  input: &mut (impl AsyncRead + Unpin),
  full: usize,
  len: usize,
  range: Range<usize>,
) -> Result<(Window, Vec<u8>)> {
  if input.read_u32_le().await? as usize != full - 4 {
    return Err(Error::io("invalid Lance manifest length"));
  }
  select(input, len - 4, range, None).await
}

fn field_key(bytes: &mut &[u8]) -> Result<(u32, encoding::WireType)> {
  let key = encoding::decode_key(bytes)?;
  if key.0 == 22 {
    return Err(Error::not_supported_source(
      "only flat Lance manifests are supported".into(),
    ));
  }
  Ok(key)
}

// Preview needs the field definitions (including their metadata), but neither
// top-level schema_metadata nor table_metadata, regardless of entry size.
fn skip_field(tag: u32, indexing: bool) -> bool {
  matches!(tag, 5 | 19) || (indexing && tag != 2)
}

// A length-delimited field can span multiple blocks.
async fn extend_field(
  input: &mut (impl AsyncRead + Unpin),
  buf: &mut Vec<u8>,
  remaining: &mut usize,
  indexing: bool,
) -> Result<usize> {
  let mut rest = buf.as_slice();
  let (tag, wire) = field_key(&mut rest)?;
  encoding::check_wire_type(encoding::WireType::LengthDelimited, wire)?;
  let size = prost::decode_length_delimiter(&mut rest)?;
  let extra = size
    .checked_sub(rest.len())
    .filter(|n| *n > 0 && *n <= *remaining)
    .ok_or_else(|| Error::io("invalid Lance field length"))?;
  if skip_field(tag, indexing) {
    let n = tokio::io::copy(&mut input.take(extra as u64), &mut tokio::io::sink()).await?;
    if n != extra as u64 {
      return Err(Error::io("truncated Lance field"));
    }
    *remaining -= extra;
    return Ok(0);
  }
  buf.resize(BLOCK + extra, 0);
  Ok(BLOCK)
}

pub(super) async fn select(
  input: &mut (impl AsyncRead + Unpin),
  len: usize,
  range: Range<usize>,
  mut index: Option<&mut sparse::Index>,
) -> Result<(Window, Vec<u8>)> {
  let mut remaining = len;
  let mut page = Window::default();
  let mut selected = Vec::new();
  let mut skipped = 0;
  let mut buf = vec![0; len.min(BLOCK)];
  let mut filled = 0;
  while remaining > 0 {
    if filled == BLOCK {
      filled = extend_field(input, &mut buf, &mut remaining, index.is_some()).await?;
    }
    let count = remaining.min(buf.len() - filled);
    input.read_exact(&mut buf[filled..filled + count]).await?;
    remaining -= count;
    filled += count;

    let mut rest = &buf[..filled];
    while !rest.is_empty() {
      let mut tail = rest;
      let field = field_key(&mut tail).and_then(|(tag, wire)| {
        let value = tail;
        encoding::skip_field(wire, tag, &mut tail, Default::default())?;
        Ok((tag, wire, value))
      });
      let (tag, wire, value) = match field {
        Ok(field) => field,
        Err(_) if remaining > 0 => break,
        Err(e) => return Err(e),
      };
      let bytes = &rest[..rest.len() - tail.len()];
      rest = tail;
      if skip_field(tag, index.is_some()) {
        continue;
      }
      if tag == 2 {
        encoding::check_wire_type(encoding::WireType::LengthDelimited, wire)?;
        let rows = FragmentRows::decode_length_delimited(value)?.count()?;
        if let Some(index) = index.as_deref_mut() {
          if rows.is_none() {
            return Err(Error::io("cannot index a fragment with unknown row count"));
          }
          let end = len - remaining - rest.len();
          index.record(&page, end - bytes.len()..end)?;
        }
        if let Some(rows) = rows
          && !page.incomplete
        {
          if !page.include(rows, &range)? {
            skipped += rows;
            continue;
          }
        } else {
          // Keep the suffix so the SDK can count it without rereading the manifest.
          page.incomplete = true;
          page.total = skipped;
          page.fragments += 1;
        }
      }
      if index.is_none() {
        selected.extend_from_slice(bytes);
      }
    }
    let consumed = filled - rest.len();
    buf.copy_within(consumed..filled, 0);
    filled -= consumed;
    buf.truncate(BLOCK);
  }
  Ok((page, selected))
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn fields_cross_block_boundaries_without_reopening_the_manifest() {
    let mut bytes = Vec::new();
    let mut expected = Vec::new();
    for size in [BLOCK - 5, BLOCK, 2 * BLOCK] {
      let field = vec![1; size];
      encoding::bytes::encode(1, &field, &mut bytes);
      encoding::bytes::encode(1, &field, &mut expected);
      for tag in [5, 19] {
        encoding::bytes::encode(tag, &field, &mut bytes);
      }
    }
    let (_, selected) = select(&mut bytes.as_slice(), bytes.len(), 0..0, None)
      .await
      .unwrap();
    assert_eq!(selected, expected);
    bytes.pop();
    assert!(
      select(&mut bytes.as_slice(), bytes.len(), 0..0, None)
        .await
        .is_err()
    );
  }

  #[tokio::test]
  async fn non_flat_layout_is_not_an_empty_snapshot() {
    let mut bytes = Vec::new();
    encoding::bytes::encode(22, &Vec::new(), &mut bytes);
    assert!(
      select(&mut bytes.as_slice(), bytes.len(), 0..1, None)
        .await
        .is_err()
    );
    assert!(select(&mut &[][..], 0, 0..1, None).await.is_ok());
  }

  #[tokio::test]
  async fn missing_counts_use_the_sdk_but_corrupt_counts_and_truncation_fail() {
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
        assert!(result.unwrap().0.incomplete);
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
