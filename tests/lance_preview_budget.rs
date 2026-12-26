#![cfg(feature = "lance")]

use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::{Dataset, dataset::WriteParams};
use lance_file::version::LanceFileVersion;
use serde_json::json;
use std::{collections::HashMap, path::Path, process::Stdio, sync::Arc};
use tokio::{io::AsyncWriteExt, process::Command};

async fn preview(
  root: &Path,
  key: &str,
  physical: bool,
  columns: Option<&str>,
  limits: serde_json::Value,
) -> std::process::Output {
  read_page(
    json!({"root_path":root}),
    key,
    json!({"physical":physical,"limit":1,"columns":columns}),
    limits,
  )
  .await
}

async fn read_page(
  local: serde_json::Value,
  key: &str,
  query: serde_json::Value,
  limits: serde_json::Value,
) -> std::process::Output {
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
    {"name":"test","type":"local","local":local},
    key,
    query,
    limits
  ]);
  let mut input = child.stdin.take().unwrap();
  input
    .write_all(request.to_string().as_bytes())
    .await
    .unwrap();
  drop(input);
  child.wait_with_output().await.unwrap()
}

#[tokio::test]
async fn lance_environment_limits_override_the_file() {
  let root = tempfile::tempdir().unwrap();
  let file = root.path().join("config.toml");
  std::fs::write(
    &file,
    r#"
[lance]
max_read_bytes = 1024
max_decode_bytes = 1024
max_display_bytes = 1024
[[storages]]
name = "test"
type = "local"
local = { root_path = "." }
"#,
  )
  .unwrap();

  // This subcommand loads the runtime config without starting a server.
  for kind in ["READ", "DECODE", "DISPLAY"] {
    let out = Command::new(env!("CARGO_BIN_EXE_omni-stream"))
      .args(["cache", "--help"])
      .env("OMNI_CONFIG", &file)
      .env(format!("OMNI_LANCE_MAX_{kind}_BYTES"), "0")
      .output()
      .await
      .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("lance.max_read_bytes"));
  }
}

const KEY: &str = "large.lance";

// The first fragment has one deletion. All copies reuse the original three-row file.
async fn snapshot(
  root: &Path,
  count: u64,
  edit: impl FnOnce(&mut lance_table::format::Manifest),
) -> std::path::PathBuf {
  use lance_table::io::commit::write_manifest_file_to_path;

  let batch = RecordBatch::try_from_iter([(
    "name",
    Arc::new(StringArray::from(vec!["a", "b", "c"])) as _,
  )])
  .unwrap();
  let schema = batch.schema();
  let reader = RecordBatchIterator::new([Ok(batch)], schema);
  let mut ds = Dataset::write(reader, root.join(KEY).to_str().unwrap(), None)
    .await
    .unwrap();
  let original = ds.manifest().fragments[0].clone();
  ds.delete("name = 'b'").await.unwrap();

  let store = ds.object_store(None).await.unwrap();
  let snapshot = root
    .join(KEY)
    .join("_versions")
    .join(ds.manifest_location().path.filename().unwrap());
  let mut manifest = ds.manifest().clone();
  Arc::make_mut(&mut manifest.fragments).extend((1..count).map(|id| {
    let mut fragment = original.clone();
    fragment.id = id;
    fragment
  }));
  edit(&mut manifest);
  manifest.update_max_fragment_id();
  write_manifest_file_to_path(
    &store,
    &mut manifest,
    None,
    &ds.manifest_location().path,
    None,
  )
  .await
  .unwrap();
  snapshot
}

fn build(snapshot: &Path, dir: &Path) -> Command {
  let mut cmd = Command::new(env!("CARGO_BIN_EXE_omni-stream"));
  cmd.arg("lance-index").arg(snapshot).arg(dir);
  cmd
}

fn page(output: std::process::Output) -> serde_json::Value {
  assert!(output.status.success(), "{:?}", output.status);
  assert_eq!(
    &output.stdout[..2],
    &200_u16.to_be_bytes(),
    "{}",
    String::from_utf8_lossy(&output.stdout[2..])
  );
  serde_json::from_slice(&output.stdout[2..]).unwrap()
}

#[tokio::test]
async fn small_manifests_use_indexes_under_tight_budgets() {
  let root = tempfile::tempdir().unwrap();
  let indexes = tempfile::tempdir().unwrap();
  let snapshot = snapshot(root.path(), 128, |_| {}).await;
  let local = json!({"root_path":root.path(), "lance_index_dir":indexes.path()});
  assert!(snapshot.metadata().unwrap().len() < 64 << 10);
  let schema = json!({"version":2, "schema_only":true});
  let budget = json!({"max_read_bytes":4096});
  let out = read_page(
    json!({"root_path":root.path()}),
    KEY,
    schema.clone(),
    budget.clone(),
  )
  .await;
  assert_eq!(&out.stdout[..2], &413_u16.to_be_bytes());
  assert!(
    build(&snapshot, indexes.path())
      .status()
      .await
      .unwrap()
      .success()
  );
  let out = read_page(local, KEY, schema, budget).await;
  assert_eq!(&out.stdout[..2], &200_u16.to_be_bytes());
}

#[tokio::test]
async fn missing_counts_preserve_rows_without_reopening_the_snapshot() {
  let root = tempfile::tempdir().unwrap();
  let indexes = tempfile::tempdir().unwrap();
  let snapshot = snapshot(root.path(), 128, |manifest| {
    Arc::make_mut(&mut manifest.fragments)[2].physical_rows = None;
    manifest
      .schema
      .metadata
      .insert("notes".into(), "x".repeat(70 << 10));
  })
  .await;
  let out = read_page(
    json!({"root_path":root.path()}),
    KEY,
    json!({"version":2,"offset":4,"limit":3}),
    json!({"max_read_bytes":128 << 10}),
  )
  .await;
  let page = page(out);
  assert_eq!(page["total"], 383);
  assert_eq!(
    page["rows"],
    json!([{"name":"c"},{"name":"a"},{"name":"b"}])
  );
  let out = build(&snapshot, indexes.path()).output().await.unwrap();
  assert!(!out.status.success());
  assert!(String::from_utf8_lossy(&out.stderr).contains("unknown row count"));
}

#[tokio::test]
async fn small_table_metadata_entries_are_skipped_in_both_paths() {
  let root = tempfile::tempdir().unwrap();
  let indexes = tempfile::tempdir().unwrap();
  let snapshot = snapshot(root.path(), 1, |m| {
    for n in 0..33 {
      m.table_metadata.insert(n.to_string(), "x".repeat(50 << 10));
    }
  })
  .await;
  assert!(
    build(&snapshot, indexes.path())
      .status()
      .await
      .unwrap()
      .success()
  );
  for dir in [None, Some(indexes.path())] {
    let local = json!({"root_path":root.path(), "lance_index_dir":dir});
    let out = read_page(local, KEY, json!({"version":2}), json!({})).await;
    assert_eq!(page(out)["rows"], json!([{"name":"a"},{"name":"c"}]));
  }
}

#[tokio::test]
async fn large_manifest_pages_keep_logical_offsets_and_the_original_snapshot() {
  let root = tempfile::tempdir().unwrap();
  snapshot(root.path(), 25_000, |_| {}).await;
  for (offset, rows) in [
    (1, json!([{"name":"c"}, {"name":"a"}, {"name":"b"}])),
    (74_998, json!([{"name":"c"}])),
    (74_999, json!([])),
  ] {
    let query = json!({"version":2, "offset":offset, "limit":3, "columns":"[\"name\"]"});
    let output = read_page(json!({"root_path":root.path()}), KEY, query, json!({})).await;
    let page = page(output);
    assert_eq!(page["total"], 74_999);
    assert_eq!(page["fragments"], 25_000);
    assert_eq!(page["version"], 2);
    assert_eq!(page["offset"], offset);
    assert_eq!(page["rows"], rows);
  }
  let limited = read_page(
    json!({"root_path":root.path()}),
    KEY,
    json!({}),
    json!({"max_read_bytes":65536}),
  )
  .await;
  assert_eq!(&limited.stdout[..2], &413_u16.to_be_bytes());
}

#[tokio::test]
async fn sparse_pages_check_offsets_and_snapshot_identity() {
  let root = tempfile::tempdir().unwrap();
  let indexes = tempfile::tempdir().unwrap();
  let snapshot = snapshot(root.path(), 25_000, |_| {}).await;
  let local = json!({"root_path":root.path(), "lance_index_dir":indexes.path()});
  assert!(
    !build(&snapshot, snapshot.parent().unwrap())
      .output()
      .await
      .unwrap()
      .status
      .success()
  );
  let out = build(&snapshot, indexes.path()).output().await.unwrap();
  assert!(
    out.status.success(),
    "{:?}",
    String::from_utf8_lossy(&out.stderr)
  );
  let name = String::from_utf8(out.stdout).unwrap();
  let index = indexes.path().join(name.split_whitespace().next().unwrap());

  // A failed rename leaves the original destination intact.
  let blocked = tempfile::tempdir().unwrap();
  let target = blocked.path().join(index.file_name().unwrap());
  std::fs::create_dir(&target).unwrap();
  assert!(
    !build(&snapshot, blocked.path())
      .output()
      .await
      .unwrap()
      .status
      .success()
  );
  assert!(target.is_dir());
  assert_eq!(std::fs::read_dir(blocked.path()).unwrap().count(), 1);

  let indexed = |offset, budget| {
    read_page(
      local.clone(),
      KEY,
      json!({"version":2,"offset":offset,"limit":3}),
      json!({"max_read_bytes":budget}),
    )
  };
  for (offset, rows) in [
    (766, json!([{"name":"c"},{"name":"a"},{"name":"b"}])),
    (767, json!([{"name":"a"},{"name":"b"},{"name":"c"}])),
    (74_998, json!([{"name":"c"}])),
    (74_999, json!([])),
  ] {
    let out = indexed(offset, 65536).await;
    let page = page(out);
    assert_eq!(page["rows"], rows);
    assert_eq!(page["total"], 74_999);
    assert_eq!(page["fragments"], 25_000);
  }
  assert_eq!(
    &indexed(766, 1024).await.stdout[..2],
    &413_u16.to_be_bytes()
  );
  let mut bytes = std::fs::read(&index).unwrap();
  bytes[16] ^= 1;
  std::fs::write(&index, bytes).unwrap();
  assert_ne!(
    &indexed(766, 65536).await.stdout[..2],
    &200_u16.to_be_bytes()
  );

  // An atomically replaced snapshot must never reuse the previous offsets.
  let copy = root.path().join("replacement");
  std::fs::copy(&snapshot, &copy).unwrap();
  std::fs::rename(copy, &snapshot).unwrap();
  assert_eq!(
    &indexed(766, 65536).await.stdout[..2],
    &413_u16.to_be_bytes()
  );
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
      let output = preview(root.path(), key, physical, None, json!({})).await;
      if bytes > 48 {
        // The allocation guard exits before returning a decoded batch. The
        // later Arrow/JSON display checks would instead send a framed HTTP 413.
        assert_eq!(output.status.code(), Some(75));
        assert!(output.stdout.is_empty());
        if columns == 2 {
          // Selecting one field must avoid decoding the other one.
          let selected = preview(root.path(), key, physical, Some(r#"["text1"]"#), json!({})).await;
          assert!(selected.status.success());
          assert_eq!(&selected.stdout[..2], &200_u16.to_be_bytes());
          let page: serde_json::Value = serde_json::from_slice(&selected.stdout[2..]).unwrap();
          assert_eq!(page["columns"].as_array().unwrap().len(), 1);
          assert_eq!(page["rows"][0], json!({"text1": text}));
        }
      } else {
        assert!(output.status.success());
        assert_eq!(&output.stdout[..2], &200_u16.to_be_bytes());
        let page: serde_json::Value = serde_json::from_slice(&output.stdout[2..]).unwrap();
        assert_eq!(page["rows"][0]["text0"], text);

        for (limits, reason) in [
          (json!({"max_read_bytes": 1}), "storage read limit"),
          (json!({"max_display_bytes": 1}), "display limit"),
        ] {
          let output = preview(root.path(), key, physical, None, limits).await;
          assert_eq!(&output.stdout[..2], &413_u16.to_be_bytes());
          assert!(String::from_utf8_lossy(&output.stdout[2..]).contains(reason));
        }
        let tiny = preview(
          root.path(),
          key,
          physical,
          None,
          json!({"max_decode_bytes": 1}),
        )
        .await;
        assert_eq!(tiny.status.code(), Some(75));
      }
    }
  }
}
