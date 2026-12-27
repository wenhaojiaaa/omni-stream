//! Stream large flat manifests, retaining the original IDs of fragments on this page.
use std::{io, ops::Range, sync::Arc};

use futures::TryStreamExt;
use lance::{Dataset, Error, Result, dataset::builder::DatasetBuilder, session::Session};
use lance_io::{
  object_store::{ObjectStore, ObjectStoreProvider, ObjectStoreRegistry},
  utils::read_metadata_offset,
};
use lance_table::{
  format::{IndexMetadata, MAGIC, Manifest, Transaction, pb},
  io::commit::{
    CommitError, CommitHandler, ConditionalPutCommitHandler, ManifestLocation,
    ManifestNamingScheme, ManifestWriter,
  },
};
use object_store::path::Path;
use prost::{Message, encoding};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::io::StreamReader;

use super::store::DatasetStore;

const BLOCK: usize = 64 << 10;
const MAX_HEADER: usize = 5 + 10; // Protobuf key and length varints.
const URI: &str = "memory:///dataset";

// Field numbers from lance-table's table.proto.
const FRAGMENT: u32 = 2;
const SCHEMA_METADATA: u32 = 5;
const WRITER_VERSION: u32 = 13;
const TABLE_METADATA: u32 = 19;
const FRAGMENT_TREE: u32 = 22;

// The SDK resolves the location even for a serialized manifest. Bind this
// read-only request to the exact snapshot we just opened, without another HEAD.
#[derive(Debug)]
struct Snapshot(ManifestLocation);

#[async_trait::async_trait]
impl CommitHandler for Snapshot {
  async fn resolve_version_location(
    &self,
    base: &Path,
    version: u64,
    _: &dyn object_store::ObjectStore,
  ) -> Result<ManifestLocation> {
    if base.as_ref() != "dataset" || version != self.0.version {
      return Err(Error::io("Lance snapshot version mismatch"));
    }
    Ok(self.0.clone())
  }

  async fn commit(
    &self,
    _: &mut Manifest,
    _: Option<Vec<IndexMetadata>>,
    _: &Path,
    _: &ObjectStore,
    _: ManifestWriter,
    _: ManifestNamingScheme,
    _: Option<Transaction>,
  ) -> std::result::Result<ManifestLocation, CommitError> {
    Err(Error::io("read-only Lance preview").into())
  }
}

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
  skipped: usize,
  incomplete: bool,
  has_writer: bool,
}

impl Window {
  fn include(&mut self, fragment: FragmentRows, range: &Range<usize>) -> Result<bool> {
    self.fragments += 1;
    let rows = fragment.count()?;
    // Once a count is unknown, retain the suffix for the SDK to count.
    // Add back only rows from fragments omitted before that point.
    let Some(rows) = rows.filter(|_| !self.incomplete) else {
      self.incomplete = true;
      return Ok(true);
    };
    let start = self.total;
    self.total = start
      .checked_add(rows)
      .ok_or_else(|| Error::io("Lance row count overflow"))?;
    if self.total <= range.start {
      self.start = self.total;
    }
    let keep = rows > 0 && start < range.end && self.total > range.start;
    if !keep {
      self.skipped += rows;
    }
    Ok(keep)
  }
}

fn offset(footer: &bytes::Bytes, end: usize) -> Result<usize> {
  let offset = read_metadata_offset(footer)?;
  if !footer.ends_with(MAGIC) || offset > end - 4 {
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
  let reader = storage.open(&location.path).await?;
  let size = match location.size {
    Some(size) => usize::try_from(size).map_err(|_| Error::io("Lance manifest too large"))?,
    None => reader.size().await?,
  };
  if size < 20 {
    return Err(Error::io("truncated Lance manifest"));
  }
  let end = size - 16;
  let whole = size <= BLOCK;
  let tail = reader
    .get_range(if whole { 0..size } else { end..size })
    .await?;
  let offset = offset(&tail, end)?;
  let registry = Arc::new(ObjectStoreRegistry::empty());
  registry.insert("memory", store);
  let builder = DatasetBuilder::from_uri(URI)
    .with_session(Arc::new(Session::new(0, 2 << 20, registry)))
    .with_version(location.version)
    .with_commit_handler(Arc::new(Snapshot(location)));

  let (builder, window) = if whole {
    // Borrow the original message. Lance handles row counts and deletions.
    let mut bytes = tail
      .get(offset..end)
      .ok_or_else(|| Error::io("truncated Lance manifest"))?;
    check_length(bytes.read_u32_le().await?, end - offset - 4)?;
    validate(bytes)?;
    (builder.with_serialized_manifest(bytes)?, None)
  } else {
    let stream = reader
      .get_range_stream(offset..end)
      .await?
      .map_err(io::Error::other);
    let mut input = StreamReader::new(stream);
    let len = end - offset - 4;
    check_length(input.read_u32_le().await?, len)?;
    let (window, bytes) = select(&mut input, len, range).await?;
    // Legacy writers can record incorrect non-zero row counts. Writer version
    // can follow fragments on the wire, so decide only after the full scan.
    if window.has_writer {
      (builder.with_serialized_manifest(&bytes)?, Some(window))
    } else {
      (builder, None)
    }
  };
  let ds = builder.load().await?;
  if !ds.manifest().base_paths.is_empty() {
    return Err(Error::not_supported_source(
      "external Lance base paths".into(),
    ));
  }
  let mut page = window.unwrap_or_else(|| Window {
    fragments: ds.manifest().fragments.len(),
    incomplete: true,
    ..Default::default()
  });
  if page.incomplete {
    page.total = page
      .skipped
      .checked_add(ds.count_rows(None).await?)
      .ok_or_else(|| Error::io("Lance row count overflow"))?;
  }
  Ok((ds, page))
}

fn check_length(actual: u32, expected: usize) -> Result<()> {
  if actual as usize != expected {
    return Err(Error::io("invalid Lance manifest length"));
  }
  Ok(())
}

// Decode a field header without requiring its whole payload in memory.
fn header(mut bytes: &[u8]) -> Result<(u32, usize, usize)> {
  let len = bytes.len();
  let (tag, wire) = encoding::decode_key(&mut bytes)?;
  if tag == FRAGMENT_TREE {
    return Err(Error::not_supported_source(
      "only flat Lance manifests are supported".into(),
    ));
  }
  if matches!(
    tag,
    FRAGMENT | WRITER_VERSION | SCHEMA_METADATA | TABLE_METADATA
  ) {
    encoding::check_wire_type(encoding::WireType::LengthDelimited, wire)?;
  }
  let size = if wire == encoding::WireType::LengthDelimited {
    prost::decode_length_delimiter(&mut bytes)?
  } else {
    encoding::skip_field(wire, tag, &mut bytes, Default::default())?;
    0
  };
  Ok((tag, len - bytes.len(), size))
}

// Validate counts before Lance computes offsets, without copying the message.
fn validate(mut bytes: &[u8]) -> Result<()> {
  let mut rows = 0usize;
  while !bytes.is_empty() {
    let (tag, prefix, size) = header(bytes)?;
    let (value, rest) = bytes[prefix..]
      .split_at_checked(size)
      .ok_or_else(|| Error::io("truncated Lance field"))?;
    if tag == FRAGMENT {
      let count = FragmentRows::decode(value)?.count()?.unwrap_or_default();
      rows = rows
        .checked_add(count)
        .ok_or_else(|| Error::io("Lance row count overflow"))?;
    }
    bytes = rest;
  }
  Ok(())
}

async fn select(
  input: &mut (impl AsyncRead + Unpin),
  mut remaining: usize,
  range: Range<usize>,
) -> Result<(Window, Vec<u8>)> {
  let mut page = Window::default();
  let mut selected = Vec::new();
  let mut buf = vec![0; remaining.min(BLOCK)];
  let (mut start, mut end) = (0, 0);
  while remaining > 0 || start < end {
    if end - start < MAX_HEADER && remaining > 0 {
      buf.copy_within(start..end, 0);
      end -= start;
      start = 0;
      let n = remaining.min(BLOCK - end);
      input.read_exact(&mut buf[end..end + n]).await?;
      end += n;
      remaining -= n;
    }
    let (tag, prefix, size) = header(&buf[start..end])?;
    let value = start + prefix;
    if size > end - value + remaining {
      return Err(Error::io("truncated Lance field"));
    }
    let next = value + size;
    let extra = next.saturating_sub(end);
    remaining -= extra;
    // Table and schema metadata are not displayed. Skip even a multi-block
    // entry without resizing the buffer. Field definitions retain their metadata.
    if matches!(tag, SCHEMA_METADATA | TABLE_METADATA) {
      if extra > 0
        && tokio::io::copy(&mut input.take(extra as u64), &mut tokio::io::sink()).await?
          != extra as u64
      {
        return Err(Error::io("truncated Lance field"));
      }
      start = next.min(end);
      continue;
    }
    if extra > 0 {
      buf.resize(next, 0);
      input.read_exact(&mut buf[end..]).await?;
      end = next;
    }
    page.has_writer |= tag == WRITER_VERSION;
    if tag != FRAGMENT || page.include(FragmentRows::decode(&buf[value..next])?, &range)? {
      selected.extend_from_slice(&buf[start..next]);
    }
    start = next;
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
      for tag in [SCHEMA_METADATA, TABLE_METADATA] {
        encoding::bytes::encode(tag, &field, &mut bytes);
      }
    }
    let (_, selected) = select(&mut bytes.as_slice(), bytes.len(), 0..0)
      .await
      .unwrap();
    assert_eq!(selected, expected);
    assert!(validate(&bytes).is_ok());
    bytes.pop();
    assert!(validate(&bytes).is_err());
    assert!(
      select(&mut bytes.as_slice(), bytes.len(), 0..0)
        .await
        .is_err()
    );
  }

  #[tokio::test]
  async fn rejects_invalid_lengths_and_wire_types() {
    for bytes in [&[0x12, 0x80][..], &[0x10, 1], &[0x12, 4, 0]] {
      assert!(validate(bytes).is_err());
      assert!(select(&mut &bytes[..], bytes.len(), 0..1).await.is_err());
    }
  }

  #[tokio::test]
  async fn non_flat_layout_is_not_an_empty_snapshot() {
    let mut bytes = Vec::new();
    encoding::bytes::encode(FRAGMENT_TREE, &Vec::new(), &mut bytes);
    assert!(validate(&bytes).is_err());
    assert!(
      select(&mut bytes.as_slice(), bytes.len(), 0..1)
        .await
        .is_err()
    );
    assert!(select(&mut &[][..], 0, 0..1).await.is_ok());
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
      assert_eq!(validate(&bytes).is_ok(), deleted == 0);
      let result = select(&mut bytes.as_slice(), bytes.len(), 0..1).await;
      if deleted == 0 {
        assert!(result.unwrap().0.incomplete);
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
