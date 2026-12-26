//! Offline, snapshot-specific offsets into a flat Manifest.fragments field.
//! Each pair is (visible rows before the block, byte offset in the protobuf).
use std::{io::SeekFrom, ops::Range, path::Path};

use anyhow::ensure;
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
use crate::storage::lance_index_name;

const STRIDE: usize = 256;
const MAX_SIZE: usize = 256 << 10;
const POINT: usize = 2 * size_of::<u64>();
const DIGEST: usize = 32;
const TRAILER: usize = size_of::<u64>() + DIGEST;
const MIN_SIZE: usize = 2 * POINT + TRAILER;

fn checksum(name: &str, data: &[u8]) -> [u8; DIGEST] {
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
      if self.bytes.len() + MIN_SIZE > MAX_SIZE {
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
  let key = lance_index_name(&path).await?;
  let mut file = fs::File::open(&path).await?;
  let end = file.seek(SeekFrom::End(-16)).await? as usize;
  let mut footer = vec![0; 16];
  file.read_exact(&mut footer).await?;
  let offset = manifest::offset(&bytes::Bytes::from(footer), end)?;
  file.seek(SeekFrom::Start(offset as u64)).await?;
  let len = file.read_u32_le().await? as usize;
  ensure!(len == end - offset - 4, "invalid Lance manifest length");
  let mut index = Index::default();
  let (page, _) = manifest::select(&mut file, len, 0..0, Some(&mut index)).await?;
  ensure!(page.fragments > 0, "no flat fragments to index");
  let mut data = index.bytes;
  data.put_u64_le(page.total as u64);
  data.put_u64_le(index.end as u64);
  data.put_u64_le(page.fragments as u64);
  data.extend_from_slice(&checksum(&key, &data));
  ensure!(
    key == lance_index_name(&path).await?,
    "manifest changed during indexing"
  );

  let temp = dir.join(format!(".{key}.{}", std::process::id()));
  let mut out = fs::File::create_new(&temp).await?;
  let result = async {
    out.write_all(&data).await?;
    out.sync_all().await?;
    drop(out);
    fs::rename(&temp, dir.join(&key)).await
  }
  .await;
  if let Err(e) = result {
    let _ = fs::remove_file(&temp).await;
    return Err(e.into());
  }
  println!(
    "{key}  {} fragments, {} rows, {} bytes",
    page.fragments,
    page.total,
    data.len()
  );
  Ok(())
}

pub(super) struct Plan {
  key: String,
  offsets: [usize; 4],
  pub rows: Range<usize>,
  fragments: usize,
  total: usize,
  count: usize,
}

impl Plan {
  pub fn ranges(&self, body: Range<usize>) -> Result<[Range<usize>; 3]> {
    let [start, first, after, stop] = self.offsets;
    if stop > body.len() - 4 {
      return Err(Error::io("invalid Lance sparse index"));
    }
    let base = body.start + 4;
    Ok([
      body.start..base + start,
      base + first..base + after,
      base + stop..body.end,
    ])
  }

  pub async fn apply(
    self,
    store: &DatasetStore,
    path: &ObjectPath,
    page: &mut Window,
  ) -> Result<()> {
    if page.total != self.rows.len()
      || page.fragments != self.count
      || store
        .sidecar(path)
        .await?
        .is_none_or(|index| index.root != self.key)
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
  manifest: &ObjectPath,
  range: &Range<usize>,
) -> Result<Option<Plan>> {
  let Some(index) = store.sidecar(manifest).await? else {
    return Ok(None);
  };
  let path = ObjectPath::from("selected-file");
  let size = match index.head(&path).await {
    Ok(meta) => meta.size,
    Err(object_store::Error::NotFound { .. }) => return Ok(None),
    Err(e) => return Err(e.into()),
  };
  let invalid = || Error::io("invalid Lance sparse index");
  if !(MIN_SIZE as u64..=MAX_SIZE as u64).contains(&size)
    || !(size as usize - TRAILER).is_multiple_of(POINT)
  {
    return Err(invalid());
  }
  let bytes = index.get_range(&path, 0..size).await?;
  if bytes.len() != size as usize {
    return Err(invalid());
  }
  let (data, digest) = bytes.split_at(bytes.len() - DIGEST);
  if checksum(&index.root, data) != digest {
    return Err(invalid());
  }
  let (pairs, mut tail) = data.split_at(data.len() - size_of::<u64>());
  let fragments = tail.get_u64_le() as usize;
  // Search the checked index in place, without allocating a second point table.
  let (points, _) = pairs.as_chunks::<POINT>();
  let point = |bytes: &[u8; POINT]| {
    let mut p = bytes.as_slice();
    (p.get_u64_le() as usize, p.get_u64_le() as usize)
  };
  let last = points.len() - 1;
  let (zero, start) = point(&points[0]);
  let (total, stop) = point(&points[last]);
  if fragments.div_ceil(STRIDE) != last
    || zero != 0
    || !points
      .iter()
      .map(point)
      .is_sorted_by(|a, b| a.0 <= b.0 && a.1 < b.1)
  {
    return Err(invalid());
  }
  // Schema and EOF only need the common fields and the final counts.
  let (first, after) = if range.is_empty() || range.start >= total {
    (0, 0)
  } else {
    (
      points.partition_point(|p| point(p).0 <= range.start) - 1,
      points.partition_point(|p| point(p).0 < range.end).min(last),
    )
  };
  let (row, offset) = point(&points[first]);
  let (end_row, end_offset) = point(&points[after]);
  Ok(Some(Plan {
    key: index.root,
    offsets: [start, offset, end_offset, stop],
    rows: row..end_row,
    count: (after * STRIDE).min(fragments) - first * STRIDE,
    total,
    fragments,
  }))
}
