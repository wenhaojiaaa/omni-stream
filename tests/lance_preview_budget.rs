#![cfg(feature = "lance")]

use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::{Dataset, dataset::WriteParams};
use lance_file::version::LanceFileVersion;
use lance_table::{format::Manifest, io::commit::write_manifest_file_to_path};
use serde_json::json;
use std::{collections::HashMap, path::Path, process::Stdio, sync::Arc};
use tokio::{io::AsyncWriteExt, process::Command};

async fn preview(root: &Path, key: &str, query: serde_json::Value) -> std::process::Output {
  let mut child = Command::new(env!("CARGO_BIN_EXE_omni-stream"))
    .arg("lance-preview-worker")
    .env("TOKIO_WORKER_THREADS", "2")
    .env("LANCE_CPU_THREADS", "2")
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .kill_on_drop(true)
    .spawn()
    .unwrap();
  let request = json!([
    {"name":"test","type":"local","local":{"root_path":root}},
    key,
    query
  ]);
  let mut input = child.stdin.take().unwrap();
  input
    .write_all(request.to_string().as_bytes())
    .await
    .unwrap();
  drop(input);
  child.wait_with_output().await.unwrap()
}

fn page(output: std::process::Output) -> serde_json::Value {
  assert!(output.status.success());
  assert_eq!(&output.stdout[..2], &200_u16.to_be_bytes());
  serde_json::from_slice(&output.stdout[2..]).unwrap()
}

#[tokio::test]
async fn compressed_rows_are_rejected_during_decode_in_both_readers() {
  let root = tempfile::tempdir().unwrap();
  for (name, bytes, columns) in [
    ("small", 48, 1),
    ("single", 5 << 20, 1),
    ("combined", 3 << 20, 2),
  ] {
    let schema = Arc::new(Schema::new(
      (0..columns)
        .map(|i| {
          Field::new(format!("text{i}"), DataType::Utf8, false).with_metadata(HashMap::from([(
            "lance-encoding:compression".to_owned(),
            "zstd".to_owned(),
          )]))
        })
        .collect::<Vec<_>>(),
    ));
    let text = "a".repeat(bytes);
    let batch = RecordBatch::try_new(
      schema.clone(),
      (0..columns)
        .map(|_| Arc::new(StringArray::from(vec![text.as_str()])) as _)
        .collect(),
    )
    .unwrap();
    let reader = RecordBatchIterator::new([Ok(batch)], schema);
    let key = format!("{name}.lance");
    let dataset = Dataset::write(
      reader,
      root.path().join(&key).to_str().unwrap(),
      Some(WriteParams {
        data_storage_version: Some(LanceFileVersion::V2_1),
        ..Default::default()
      }),
    )
    .await
    .unwrap();
    let file = format!(
      "{key}/data/{}",
      dataset.get_fragments()[0].metadata().files[0].path
    );
    assert!(std::fs::metadata(root.path().join(&file)).unwrap().len() < 64 << 10);
    for (key, physical) in [(&key, false), (&file, true)] {
      let output = preview(root.path(), key, json!({"physical":physical,"limit":1})).await;
      if bytes > 48 {
        // The allocation guard exits before returning a decoded batch. The
        // later Arrow/JSON display checks would instead send a framed HTTP 413.
        assert_eq!(output.status.code(), Some(75));
        assert!(output.stdout.is_empty());
        if columns == 2 {
          // Selecting one field must avoid decoding the other one.
          let selected = preview(
            root.path(),
            key,
            json!({"physical":physical,"limit":1,"columns":"[1]"}),
          )
          .await;
          let page = page(selected);
          assert_eq!(page["columns"].as_array().unwrap().len(), 1);
          assert_eq!(page["rows"][0], json!({"text1": text}));
        }
      } else {
        let page = page(output);
        assert_eq!(page["rows"][0]["text0"], text);
      }
    }
  }
}

async fn replace_manifest(ds: &Dataset, manifest: &mut Manifest) {
  let store = ds.object_store(None).await.unwrap();
  write_manifest_file_to_path(&store, manifest, None, &ds.manifest_location().path, None)
    .await
    .unwrap();
}

#[tokio::test]
async fn large_manifest_pages_keep_logical_offsets_and_the_original_snapshot() {
  let root = tempfile::tempdir().unwrap();
  let key = "large.lance";
  let batch = RecordBatch::try_from_iter([
    ("", Arc::new(StringArray::from(vec!["a", "b", "c"])) as _),
    (
      "name",
      Arc::new(StringArray::from(vec!["x", "y", "z"])) as _,
    ),
  ])
  .unwrap();
  let schema = batch.schema();
  let reader = RecordBatchIterator::new([Ok(batch)], schema);
  let mut ds = Dataset::write(reader, root.path().join(key).to_str().unwrap(), None)
    .await
    .unwrap();
  // Reuse the same file in 25,000 fragments. Only the first has a deletion.
  let original = ds.manifest().fragments[0].clone();
  ds.delete("name = 'y'").await.unwrap();
  let mut manifest = ds.manifest().clone();
  Arc::make_mut(&mut manifest.fragments).extend((1..25_000).map(|id| {
    let mut fragment = original.clone();
    fragment.id = id;
    fragment
  }));
  manifest.update_max_fragment_id();
  replace_manifest(&ds, &mut manifest).await;

  for (offset, rows) in [
    (1, json!([{"":"c"}, {"":"a"}, {"":"b"}])),
    (57_001, json!([{"":"c"}, {"":"a"}, {"":"b"}])),
    (74_998, json!([{"":"c"}])),
    (74_999, json!([])),
  ] {
    let query = json!({"version":2, "offset":offset, "limit":3, "columns":"[0]"});
    let output = preview(root.path(), key, query).await;
    let page = page(output);
    assert_eq!(page["total"], 74_999);
    assert_eq!(page["fragments"], 25_000);
    assert_eq!(page["version"], 2);
    assert_eq!(page["offset"], offset);
    assert_eq!(page["rows"], rows);
  }
}

#[tokio::test]
async fn legacy_snapshots_count_physical_rows_before_selecting_fragments() {
  let root = tempfile::tempdir().unwrap();
  let key = "legacy.lance";
  let batch = RecordBatch::try_from_iter([(
    "name",
    Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f"])) as _,
  )])
  .unwrap();
  let schema = batch.schema();
  let ds = Dataset::write(
    RecordBatchIterator::new([Ok(batch)], schema),
    root.path().join(key).to_str().unwrap(),
    Some(WriteParams {
      max_rows_per_file: 3,
      ..Default::default()
    }),
  )
  .await
  .unwrap();
  let mut manifest = ds.manifest().clone();
  assert_eq!(manifest.fragments.len(), 2);
  // Early writers could undercount a fragment even when the count was nonzero.
  manifest.writer_version = None;
  Arc::make_mut(&mut manifest.fragments)[0].physical_rows = Some(2);
  for size in [0, 64 << 10] {
    manifest
      .table_metadata
      .insert("note".into(), "x".repeat(size));
    replace_manifest(&ds, &mut manifest).await;
    let schema = page(preview(root.path(), key, json!({"schema_only":true})).await);
    assert_eq!(schema["total"], 6);
    let query = json!({"version":1, "offset":2, "limit":2});
    let data = page(preview(root.path(), key, query).await);
    assert_eq!(data["total"], 6);
    assert_eq!(data["rows"], json!([{"name":"c"},{"name":"d"}]));
  }
}
