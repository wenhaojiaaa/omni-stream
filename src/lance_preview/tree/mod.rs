//! Read the proposed Fragment Tree layout into a page-local flat manifest.
//! Child summaries include their own buffer, but exclude ancestor mutations.
mod leaf;

use std::{
  collections::{BTreeMap, HashSet},
  ops::Range,
};

use lance::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_table::{
  feature_flags::{FLAG_FRAGMENT_TREE, can_read_dataset},
  format::pb::{
    self, DataFragment, FragmentTreeChild as Child, FragmentTreeMutation as Mutation,
    fragment_action::Action, fragment_tree::Root, fragment_tree_metadata::Layout,
  },
};
use object_store::{ObjectStoreExt, path::Path};
use prost::Message;

use super::manifest::Window;

type Changes = BTreeMap<u64, Vec<Mutation>>;
// Signed, wide accumulators for [fragments, physical rows, visible rows].
type Counts = [i128; 3];

fn invalid() -> Error {
  Error::io("invalid or unsupported Lance fragment tree")
}

fn summary(c: &Child) -> Counts {
  [
    c.num_keys.into(),
    c.total_rows.into(),
    c.visible_rows.into(),
  ]
}

fn counts(f: &DataFragment) -> Result<Counts> {
  let deleted = f.deletion_file.map_or(0, |d| d.num_deleted_rows);
  let visible = f.physical_rows.checked_sub(deleted).ok_or_else(invalid)?;
  Ok([1, f.physical_rows.into(), visible.into()])
}

fn delta(m: &Mutation) -> Counts {
  [
    m.fragment_count_delta.into(),
    m.total_rows_delta.into(),
    m.visible_rows_delta.into(),
  ]
}

fn sum(values: impl Iterator<Item = Counts>) -> Counts {
  values.fold([0; 3], |a, b| [a[0] + b[0], a[1] + b[1], a[2] + b[2]])
}

fn target(m: &Mutation) -> Result<u64> {
  Ok(
    match m
      .action
      .as_ref()
      .and_then(|a| a.action.as_ref())
      .ok_or_else(invalid)?
    {
      Action::UpsertFragment(f) => f.id,
      Action::RemoveFragment(id) => *id,
      Action::AddDataFile(a) => {
        a.file.as_ref().ok_or_else(invalid)?;
        a.frag_id
      }
      Action::RemoveDataFile(a) => a.frag_id,
      Action::ReplaceDataFile(a) => a.frag_id,
      Action::AddDeletionFile(a) => {
        a.deletion_file.ok_or_else(invalid)?;
        a.frag_id
      }
      Action::ClearDeletionFile(a) => a.frag_id,
    },
  )
}

fn apply(record: &mut Option<DataFragment>, change: Mutation) -> Result<()> {
  let get = |f: &Option<DataFragment>| f.as_ref().map_or(Ok([0; 3]), counts);
  let expected = sum([get(record)?, delta(&change)].into_iter());
  let current = record.as_mut().ok_or_else(invalid);
  match change.action.and_then(|a| a.action).ok_or_else(invalid)? {
    Action::UpsertFragment(f) => *record = Some(f),
    Action::RemoveFragment(_) => *record = None,
    Action::AddDataFile(a) => current?.files.push(a.file.ok_or_else(invalid)?),
    Action::RemoveDataFile(a) => current?.files.retain(|file| file.path != a.path),
    Action::AddDeletionFile(a) => current?.deletion_file = a.deletion_file,
    Action::ClearDeletionFile(_) => current?.deletion_file = None,
    Action::ReplaceDataFile(a) => {
      let file = current?
        .files
        .iter_mut()
        .find(|file| file.path == a.expected_path)
        .ok_or_else(invalid)?;
      file.path = a.path;
      file.file_size_bytes = a.file_size_bytes;
      file.base_id = a.base_id;
    }
  }
  if expected != get(record)? {
    return Err(invalid());
  }
  Ok(())
}

struct Page<'a> {
  storage: &'a ObjectStore,
  budget: usize,
  max_id: Option<u32>,
  next: u64,
  seen: HashSet<u64>,
  range: Range<usize>,
  window: Window,
  fragments: Vec<DataFragment>,
}

impl Page<'_> {
  fn merge(
    &mut self,
    pending: &mut Changes,
    changes: Vec<Mutation>,
    keys: &Range<u64>,
    seq: Range<u64>,
  ) -> Result<()> {
    for m in changes {
      let id = target(&m)?;
      if !keys.contains(&id)
        || self.max_id.is_none_or(|max| id > max as u64)
        || !seq.contains(&m.action_sequence)
        || !self.seen.insert(m.action_sequence)
      {
        return Err(invalid());
      }
      pending.entry(id).or_default().push(m);
    }
    Ok(())
  }

  fn select(&mut self, mut record: Option<DataFragment>, mut changes: Vec<Mutation>) -> Result<()> {
    changes.sort_unstable_by_key(|m| m.action_sequence);
    for m in changes {
      apply(&mut record, m)?;
    }
    if let Some(f) = record {
      let rows = usize::try_from(counts(&f)?[2]).map_err(|_| invalid())?;
      if self.window.include(rows, &self.range)? {
        self.fragments.push(f);
      }
    }
    Ok(())
  }

  async fn walk(
    &mut self,
    children: Vec<Child>,
    keys: Range<u64>,
    mut pending: Changes,
  ) -> Result<()> {
    let mut paths = HashSet::new();
    if children.first().is_none_or(|c| c.min_key != keys.start) {
      return Err(invalid());
    }
    for (i, c) in children.iter().enumerate() {
      let end = children.get(i + 1).map_or(keys.end, |next| next.min_key);
      if c.min_key >= end
        || end > keys.end
        || c.base_id.is_some()
        || c.object_size == 0
        || c.num_keys == 0
        || c.num_keys > end - c.min_key
        || self
          .max_id
          .is_none_or(|max| c.min_key + c.num_keys > u64::from(max) + 1)
        || c.visible_rows > c.total_rows
        || !c.path.starts_with("_bt/")
        || c
          .path
          .split('/')
          .any(|s| matches!(s, "" | "." | "..") || s.contains('\\'))
        || !paths.insert(&c.path)
        || c.height != children[0].height
        || c.height > 32
        || c.materialized_through_action_sequence >= self.next
        || (c.height == 0 && c.num_children != 0)
        || (c.height != 0 && (c.num_children < 2 || c.materialized_through_action_sequence != 0))
      {
        return Err(invalid());
      }
      let keys = c.min_key..end;
      let later = pending.split_off(&end);
      let mut updates = std::mem::replace(&mut pending, later);
      let changes = updates.values().flatten();
      if changes
        .clone()
        .any(|m| m.action_sequence <= c.materialized_through_action_sequence)
      {
        return Err(invalid());
      }
      let [n, physical, visible] = sum(std::iter::once(summary(c)).chain(changes.map(delta)));
      if n < 0
        || n > (keys.end - keys.start) as i128
        || visible < 0
        || visible > physical
        || physical > i128::from(u64::MAX)
      {
        return Err(invalid());
      }
      let stop = self
        .window
        .total
        .checked_add(usize::try_from(visible).map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
      let count = self
        .window
        .fragments
        .checked_add(usize::try_from(n).map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
      if stop <= self.range.start || self.window.total >= self.range.end || visible == 0 {
        self.window.total = stop;
        self.window.fragments = count;
        if stop <= self.range.start {
          self.window.start = stop;
        }
        continue;
      }
      let path = Path::parse(format!("dataset/{}", c.path)).map_err(|_| invalid())?;
      if self.storage.inner.head(&path).await?.size != c.object_size {
        return Err(invalid());
      }
      if c.height == 0 {
        leaf::read(self, &path, c, keys, updates).await?;
      } else {
        let bytes = self
          .storage
          .inner
          .get_range(&path, 0..c.object_size)
          .await?;
        let node = pb::FragmentTreeNode::decode(bytes)?;
        if node.children.len() != c.num_children as usize
          || node.children.iter().any(|v| v.height != c.height - 1)
          || sum(
            node
              .children
              .iter()
              .map(summary)
              .chain(node.buffer.iter().map(delta)),
          ) != summary(c)
        {
          return Err(invalid());
        }
        self.merge(&mut updates, node.buffer, &keys, 1..self.next)?;
        Box::pin(self.walk(node.children, keys, updates)).await?;
      }
      if self.window.total != stop || self.window.fragments != count {
        return Err(invalid());
      }
    }
    Ok(())
  }
}

pub(super) async fn resolve(
  storage: &ObjectStore,
  mut manifest: pb::Manifest,
  range: Range<usize>,
  budget: usize,
) -> Result<(Window, Vec<u8>)> {
  if manifest.reader_feature_flags & manifest.writer_feature_flags & FLAG_FRAGMENT_TREE == 0
    || !can_read_dataset(manifest.reader_feature_flags & !FLAG_FRAGMENT_TREE)
    || !manifest.fragments.is_empty()
    || !manifest.base_paths.is_empty()
  {
    return Err(invalid());
  }
  let Layout::Tree(tree) = manifest
    .fragment_tree
    .take()
    .and_then(|t| t.layout)
    .ok_or_else(invalid)?;
  let root = match tree.root.ok_or_else(invalid)? {
    Root::InlineRoot(root) if tree.mutations_since_root.is_empty() => root,
    Root::RootUuid(id) => {
      let hex = format!(
        "{:032x}",
        u128::from_be_bytes(id.try_into().map_err(|_| invalid())?)
      );
      let uuid = format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
      );
      let path = Path::from(format!("dataset/_bt/root/{uuid}.root"));
      let size = storage.inner.head(&path).await?.size;
      if size > budget as u64 {
        return Err(invalid());
      }
      pb::FragmentTreeRoot::decode(storage.inner.get_range(&path, 0..size).await?)?
    }
    _ => return Err(invalid()),
  };
  let next = root.next_action_sequence;
  if next == 0 || tree.next_action_sequence < next {
    return Err(invalid());
  }
  let keys = 0..1u64 << 32;
  let mut page = Page {
    storage,
    budget,
    max_id: manifest.max_fragment_id,
    next,
    seen: HashSet::new(),
    range,
    window: Window::default(),
    fragments: Vec::new(),
  };
  let mut changes = Changes::new();
  page.merge(&mut changes, root.buffer, &keys, 1..next)?;
  page.merge(
    &mut changes,
    tree.mutations_since_root,
    &keys,
    next..tree.next_action_sequence,
  )?;
  if root.children.is_empty() {
    for changes in changes.into_values() {
      page.select(None, changes)?;
    }
  } else {
    page.walk(root.children, keys, changes).await?;
  }
  // Only the in-memory projection passed to the SDK has a flat layout.
  manifest.reader_feature_flags &= !FLAG_FRAGMENT_TREE;
  manifest.writer_feature_flags &= !FLAG_FRAGMENT_TREE;
  manifest.fragments = page.fragments;
  Ok((page.window, manifest.encode_to_vec()))
}

#[cfg(test)]
mod tests {
  use super::*;

  fn snapshot(root: Root, next: u64) -> pb::Manifest {
    pb::Manifest {
      reader_feature_flags: FLAG_FRAGMENT_TREE,
      writer_feature_flags: FLAG_FRAGMENT_TREE,
      max_fragment_id: Some(4),
      fragment_tree: Some(pb::FragmentTreeMetadata {
        layout: Some(Layout::Tree(pb::FragmentTree {
          root: Some(root),
          next_action_sequence: next,
          ..Default::default()
        })),
      }),
      ..Default::default()
    }
  }

  #[tokio::test]
  async fn inline_tree_replays_changes_in_order_and_rejects_inconsistent_deltas() {
    let storage = ObjectStore::memory();
    let insert = |id, seq| Mutation {
      action_sequence: seq,
      action: Some(pb::FragmentAction {
        action: Some(Action::UpsertFragment(DataFragment {
          id,
          physical_rows: 5,
          ..Default::default()
        })),
      }),
      fragment_count_delta: 1,
      total_rows_delta: 5,
      visible_rows_delta: 5,
    };
    let mut root = pb::FragmentTreeRoot {
      buffer: vec![
        Mutation {
          action_sequence: 4,
          action: Some(pb::FragmentAction {
            action: Some(Action::RemoveFragment(2)),
          }),
          fragment_count_delta: -1,
          total_rows_delta: -5,
          visible_rows_delta: -5,
        },
        insert(4, 3),
        insert(2, 2),
        insert(0, 1),
      ],
      next_action_sequence: 5,
      ..Default::default()
    };
    let read = |root| resolve(&storage, snapshot(Root::InlineRoot(root), 5), 5..6, 4096);
    let (page, bytes) = read(root.clone()).await.unwrap();
    assert_eq!((page.start, page.total, page.fragments), (5, 10, 2));
    let flat = pb::Manifest::decode(bytes.as_slice()).unwrap();
    assert_eq!(flat.fragments.len(), 1);
    assert_eq!(flat.fragments[0].id, 4);
    assert_eq!(flat.reader_feature_flags, 0);
    root.buffer[0].visible_rows_delta = 0;
    assert!(read(root.clone()).await.is_err());
    root.buffer[0].visible_rows_delta = -5;
    root.buffer[0].action_sequence = 1;
    assert!(read(root).await.is_err());
  }

  #[tokio::test]
  async fn external_tree_checks_routes_without_opening_unneeded_leaves() {
    let storage = ObjectStore::memory();
    let path = Path::from("dataset/_bt/root/00000000-0000-0000-0000-000000000000.root");
    let mut root = pb::FragmentTreeRoot {
      children: vec![Child {
        path: "_bt/leaf/unavailable.lance".into(),
        num_keys: 2,
        total_rows: 12,
        visible_rows: 9,
        object_size: 128,
        ..Default::default()
      }],
      next_action_sequence: 1,
      ..Default::default()
    };
    storage.put(&path, &root.encode_to_vec()).await.unwrap();
    let manifest = snapshot(Root::RootUuid(vec![0; 16]), 1);
    let read = |range| resolve(&storage, manifest.clone(), range, 4096);
    let (page, _) = read(0..0).await.unwrap();
    assert_eq!((page.total, page.fragments), (9, 2));
    assert!(read(9..10).await.is_ok());
    assert!(read(8..9).await.is_err());
    root.children[0].path = "_bt/../data/outside.lance".into();
    storage.put(&path, &root.encode_to_vec()).await.unwrap();
    assert!(read(0..0).await.is_err());
  }
}
