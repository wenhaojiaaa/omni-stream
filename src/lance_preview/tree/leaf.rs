//! Decode the columnar fragment records of a materialized tree leaf.
use std::ops::Range;

use arrow_array::{
  Array, BinaryArray, DictionaryArray, ListArray, StringArray, StructArray, UInt32Array,
  UInt64Array, types::Int32Type,
};
use arrow_schema::{DataType, Field, Schema};
use bytes::Buf;
use futures::TryStreamExt;
use lance::Result;
use lance_io::ReadBatchParams;
use lance_table::format::pb;
use object_store::path::Path;
use prost::Message;

use super::{Changes, Page, counts, invalid, sum, summary};

fn schema() -> Schema {
  use DataType::*;
  let mapping = Dictionary(Box::new(Int32), Box::new(Binary));
  let field = |name, ty| Field::new(name, ty, false);
  let file = Struct(
    vec![
      field("path", Utf8),
      field("field_ids", mapping.clone()),
      field("column_indices", mapping),
      field("major_version", UInt32),
      field("minor_version", UInt32),
      field("file_size_bytes", UInt64),
      Field::new("base_id", UInt32, true),
    ]
    .into(),
  );
  let overlay = Struct(
    vec![
      field("data_file", file.clone()),
      field("overlay_meta", Binary),
    ]
    .into(),
  );
  let list = |ty| List(field("item", ty).into());
  Schema::new(vec![
    field("id", UInt64),
    field("fragment_meta", Binary),
    field("files", list(file)),
    field("overlays", list(overlay)),
  ])
}

fn array<T: Array + 'static>(a: &dyn Array) -> Result<&T> {
  a.as_any()
    .downcast_ref::<T>()
    .filter(|a| a.null_count() == 0)
    .ok_or_else(invalid)
}

fn mapping(a: &dyn Array, i: usize) -> Result<Vec<i32>> {
  let dict = array::<DictionaryArray<Int32Type>>(a)?;
  let values = array::<BinaryArray>(dict.values())?;
  let k = dict
    .key(i)
    .filter(|k| *k < values.len())
    .ok_or_else(invalid)?;
  let mut bytes = values.value(k);
  if !bytes.len().is_multiple_of(4) {
    return Err(invalid());
  }
  Ok((0..bytes.len() / 4).map(|_| bytes.get_i32_le()).collect())
}

fn file(a: &StructArray, i: usize) -> Result<pb::DataFile> {
  if a.column(6).is_valid(i) {
    return Err(invalid());
  }
  Ok(pb::DataFile {
    path: array::<StringArray>(a.column(0))?.value(i).to_owned(),
    fields: mapping(a.column(1), i)?,
    column_indices: mapping(a.column(2), i)?,
    file_major_version: array::<UInt32Array>(a.column(3))?.value(i),
    file_minor_version: array::<UInt32Array>(a.column(4))?.value(i),
    file_size_bytes: array::<UInt64Array>(a.column(5))?.value(i),
    base_id: None,
  })
}

pub(super) async fn read(
  page: &mut Page<'_>,
  path: &Path,
  child: &pb::FragmentTreeChild,
  keys: Range<u64>,
  mut pending: Changes,
) -> Result<()> {
  let reader =
    super::super::open_file(page.storage.clone(), path, child.object_size, page.budget).await?;
  if reader.num_rows() != child.num_keys {
    return Err(invalid());
  }
  let schema = schema();
  let mut batches = reader
    .read_stream(
      ReadBatchParams::RangeFull,
      64,
      1,
      lance_encoding::decoder::FilterExpression::no_filter(),
    )
    .await?;
  let mut previous = None;
  let mut actual = [0; 3];
  while let Some(batch) = batches.try_next().await? {
    if batch.schema().fields() != schema.fields() {
      return Err(invalid());
    }
    let ids = array::<UInt64Array>(batch.column(0))?;
    let meta = array::<BinaryArray>(batch.column(1))?;
    let files = array::<ListArray>(batch.column(2))?;
    let overlays = array::<ListArray>(batch.column(3))?;
    let data = array::<StructArray>(files.values())?;
    let overlay = array::<StructArray>(overlays.values())?;
    for i in 0..batch.num_rows() {
      let id = ids.value(i);
      let mut f = pb::DataFragment::decode(meta.value(i))?;
      if f.id != 0
        || !f.files.is_empty()
        || !f.overlays.is_empty()
        || !keys.contains(&id)
        || page.max_id.is_none_or(|max| id > max as u64)
        || previous.is_some_and(|prev| prev >= id)
      {
        return Err(invalid());
      }
      f.id = id;
      let indices =
        |a: &ListArray| a.value_offsets()[i] as usize..a.value_offsets()[i + 1] as usize;
      for j in indices(files) {
        f.files.push(file(data, j)?);
      }
      for j in indices(overlays) {
        let mut o = pb::DataOverlayFile::decode(array::<BinaryArray>(overlay.column(1))?.value(j))?;
        if o.data_file.is_some() {
          return Err(invalid());
        }
        o.data_file = Some(file(array::<StructArray>(overlay.column(0))?, j)?);
        f.overlays.push(o);
      }
      previous = Some(id);
      actual = sum([actual, counts(&f)?].into_iter());
      // Replay changes in key order, including inserts absent from the leaf.
      while pending.first_key_value().is_some_and(|(&k, _)| k < id) {
        page.select(None, pending.pop_first().ok_or_else(invalid)?.1)?;
      }
      page.select(Some(f), pending.remove(&id).unwrap_or_default())?;
    }
  }
  if actual != summary(child) {
    return Err(invalid());
  }
  for changes in pending.into_values() {
    page.select(None, changes)?;
  }
  Ok(())
}
