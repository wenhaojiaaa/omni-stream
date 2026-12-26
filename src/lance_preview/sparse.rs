//! Offline, snapshot-specific offsets into a flat Manifest.fragments field.
//! Each pair is (visible rows before the block, byte offset in the protobuf).
use std::{
  io::SeekFrom,
  ops::Range,
  path::{Path, PathBuf},
  time::UNIX_EPOCH,
};

use anyhow::{Context, ensure};
use bytes::{Buf, BufMut};
use lance::{Error, Result};
use object_store::{ObjectStoreExt, path::Path as ObjectPath};
use sha2::{Digest, Sha256};
use tokio::{
  fs,
  io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

use super::{
  manifest::{self, Window},
  store::DatasetStore,
};

const STRIDE: usize = 256;
const MAX_SIZE: usize = 256 << 10;

// Lance versions are immutable. Also distinguish copies and replaced files at
// the same path without reading the whole snapshot on every page.
async fn name(path: &Path) -> std::io::Result<String> {
  let path = fs::canonicalize(path).await?;
  let meta = fs::metadata(&path).await?;
  let mut hash = Sha256::new();
  hash.update(b"omni-lance-v1");
  hash.update(path.as_os_str().as_encoded_bytes());
  hash.update(meta.len().to_le_bytes());
  hash.update(
    meta
      .modified()?
      .duration_since(UNIX_EPOCH)
      .map_err(std::io::Error::other)?
      .as_nanos()
      .to_le_bytes(),
  );
  #[cfg(unix)]
  {
    use std::os::unix::fs::MetadataExt;
    hash.update(meta.dev().to_le_bytes());
    hash.update(meta.ino().to_le_bytes());
    hash.update(meta.ctime().to_le_bytes());
    hash.update(meta.ctime_nsec().to_le_bytes());
  }
  Ok(format!("{:x}.idx", hash.finalize()))
}

fn checksum(name: &str, data: &[u8]) -> [u8; 32] {
  Sha256::new()
    .chain_update(name)
    .chain_update(data)
    .finalize()
    .into()
}

#[derive(Default)]
pub(super) struct Index {
  bytes: Vec<u8>,
  end: usize,
}

impl Index {
  pub fn record(&mut self, page: &Window, field: Range<usize>) -> Result<()> {
    if page.fragments != 0 && field.start != self.end {
      return Err(Error::io("non-contiguous Lance fragments"));
    }
    if page.fragments.is_multiple_of(STRIDE) {
      if self.bytes.len() + 72 > MAX_SIZE {
        return Err(Error::io("Lance sparse index too large"));
      }
      self.bytes.put_u64_le(page.total as u64);
      self.bytes.put_u64_le(field.start as u64);
    }
    self.end = field.end;
    Ok(())
  }
}

pub(crate) async fn build_index(path: &Path, dir: &Path) -> anyhow::Result<()> {
  let dir = fs::canonicalize(dir).await?;
  ensure!(
    !dir.ancestors().any(|p| p
      .extension()
      .is_some_and(|s| s.eq_ignore_ascii_case("lance"))),
    "choose an index directory outside Lance datasets"
  );
  let path = fs::canonicalize(path).await?;
  ensure!(
    path.extension().is_some_and(|s| s == "manifest")
      && path
        .parent()
        .and_then(Path::file_name)
        .is_some_and(|s| s == "_versions"),
    "expected a Lance _versions/*.manifest file"
  );
  let key = name(&path).await?;
  let mut file = fs::File::open(&path).await?;
  let end = file.seek(SeekFrom::End(-16)).await? as usize;
  let mut footer = vec![0; 16];
  file.read_exact(&mut footer).await?;
  let offset = manifest::offset(&bytes::Bytes::from(footer), end)?;
  file.seek(SeekFrom::Start(offset as u64)).await?;
  let len = file.read_u32_le().await? as usize;
  ensure!(len == end - offset - 4, "invalid Lance manifest length");
  let mut index = Index::default();
  let (page, _) = manifest::select(&mut file, len, 0..0, Some(&mut index))
    .await?
    .context("expected a flat manifest with known row counts")?;
  ensure!(page.fragments > 0, "no flat fragments to index");
  let mut data = index.bytes;
  data.put_u64_le(page.total as u64);
  data.put_u64_le(index.end as u64);
  data.put_u64_le(page.fragments as u64);
  data.extend_from_slice(&checksum(&key, &data));
  ensure!(
    key == name(&path).await?,
    "manifest changed during indexing"
  );

  let temp = dir.join(format!(".{key}.{}", std::process::id()));
  let mut out = fs::File::create_new(&temp).await?;
  out.write_all(&data).await?;
  out.sync_all().await?;
  fs::rename(&temp, dir.join(&key)).await?;
  println!(
    "{key}  {} fragments, {} rows, {} bytes",
    page.fragments,
    page.total,
    data.len()
  );
  Ok(())
}

pub(super) struct Plan {
  file: PathBuf,
  key: String,
  pub ranges: [Range<usize>; 3],
  pub rows: Range<usize>,
  fragments: usize,
  total: usize,
  count: usize,
}

impl Plan {
  pub async fn apply(self, page: &mut Window) -> Result<()> {
    if page.total != self.rows.len()
      || page.fragments != self.count
      || name(&self.file).await? != self.key
    {
      return Err(Error::io("Lance sparse index does not match manifest"));
    }
    page.start += self.rows.start;
    page.total = self.total;
    page.fragments = self.fragments;
    Ok(())
  }
}

pub(super) async fn lookup(
  store: &DatasetStore,
  path: &ObjectPath,
  body: Range<usize>,
  range: &Range<usize>,
) -> Result<Option<Plan>> {
  let Some((file, dir)) = store.backend.lance_index_paths(&store.key(path)?) else {
    return Ok(None);
  };
  let key = name(&file).await?;
  let index = store.sidecar(dir, key.clone());
  let path = ObjectPath::from("selected-file");
  let size = match index.head(&path).await {
    Ok(meta) => meta.size,
    Err(object_store::Error::NotFound { .. }) => return Ok(None),
    Err(e) => return Err(e.into()),
  };
  let invalid = || Error::io("invalid Lance sparse index");
  if !(72..=MAX_SIZE as u64).contains(&size) || !(size - 40).is_multiple_of(16) {
    return Err(invalid());
  }
  let bytes = index.get_range(&path, 0..size).await?;
  if bytes.len() != size as usize {
    return Err(invalid());
  }
  let (data, digest) = bytes.split_at(bytes.len() - 32);
  if checksum(&key, data) != digest {
    return Err(invalid());
  }
  let (pairs, mut tail) = data.split_at(data.len() - 8);
  let fragments = tail.get_u64_le() as usize;
  let points: Vec<_> = pairs
    .chunks_exact(16)
    .map(|mut p| (p.get_u64_le() as usize, p.get_u64_le() as usize))
    .collect();
  let last = points.len() - 1;
  let (total, stop) = points[last];
  if fragments.div_ceil(STRIDE) != last
    || points[0].0 != 0
    || stop > body.len() - 4
    || points
      .windows(2)
      .any(|p| p[0].0 > p[1].0 || p[0].1 >= p[1].1)
  {
    return Err(invalid());
  }
  // Schema and EOF only need the common fields and the final counts.
  let (first, after) = if range.is_empty() || range.start >= total {
    (0, 0)
  } else {
    (
      points.partition_point(|p| p.0 <= range.start) - 1,
      points.partition_point(|p| p.0 < range.end).min(last),
    )
  };
  let base = body.start + 4;
  Ok(Some(Plan {
    key,
    file,
    ranges: [
      body.start..base + points[0].1,
      base + points[first].1..base + points[after].1,
      base + stop..body.end,
    ],
    rows: points[first].0..points[after].0,
    count: (after * STRIDE).min(fragments) - first * STRIDE,
    total,
    fragments,
  }))
}
