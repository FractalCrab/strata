//! Append-only catalog with optimistic commits and checkpoints.
//!
//! Commit N is the object `_catalog/{N:020}.json`. A writer creates commit
//! N+1 with create-if-absent semantics (a staged file plus hard link on
//! local disk, `If-None-Match: *` on S3), so the object appears whole or not
//! at all. If it already exists another writer won, and this one gets
//! [`StrataError::CommitConflict`], refreshes and retries.
//!
//! Every commit is validated against the snapshot it builds on: a segment
//! can be added once and removed once, only to an existing group, so two
//! racing compactions cannot both remove the same input.
//!
//! Every `checkpoint_interval` versions the full snapshot is written to
//! `_catalog/{N:020}.checkpoint.json` and `_catalog/_last_checkpoint`
//! points at it. Opening a snapshot reads one checkpoint plus the commits
//! after it, instead of replaying the whole history.

use crate::schema::GroupMeta;
use crate::segment::{SegmentMeta, storage};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use strata_core::{Result, StrataError};

/// How many commit objects are fetched at once while replaying.
const FETCH_CONCURRENCY: usize = 16;
/// Default distance between checkpoints.
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 50;

/// One change recorded in a commit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Action {
    /// A new feature group.
    CreateGroup(GroupMeta),
    /// The next schema version of an existing group.
    EvolveGroup(GroupMeta),
    /// A new segment becomes visible.
    Add(SegmentMeta),
    /// A segment stops being visible (after compaction). The file is deleted
    /// later by vacuum, once no retained snapshot can still read it.
    Remove {
        /// Id of the segment being removed.
        id: String,
    },
}

#[derive(Serialize, Deserialize)]
struct Commit {
    version: u64,
    /// Wall-clock time of the commit, µs since the epoch. Informational.
    #[serde(default)]
    committed_at: i64,
    actions: Vec<Action>,
}

#[derive(Serialize, Deserialize)]
struct LastCheckpoint {
    version: u64,
}

/// The groups and live segments at one catalog version.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Catalog version this snapshot reflects (0 = empty store).
    pub version: u64,
    /// Feature groups by name.
    #[serde(default)]
    pub groups: BTreeMap<String, GroupMeta>,
    /// Live segments by id.
    pub segments: BTreeMap<String, SegmentMeta>,
}

impl Snapshot {
    /// A feature group, or `NotFound`.
    pub fn group(&self, name: &str) -> Result<&GroupMeta> {
        self.groups
            .get(name)
            .ok_or_else(|| StrataError::NotFound(format!("feature group {name:?}")))
    }

    /// Live segments of one group.
    pub fn segments_of<'a>(&'a self, group: &'a str) -> impl Iterator<Item = &'a SegmentMeta> {
        self.segments.values().filter(move |s| s.group == group)
    }

    /// Live segments of one group and bucket.
    pub fn bucket<'a>(
        &'a self,
        group: &'a str,
        bucket: u16,
    ) -> impl Iterator<Item = &'a SegmentMeta> {
        self.segments_of(group).filter(move |s| s.bucket == bucket)
    }

    /// Has a write with this idempotency key already been committed?
    pub fn has_write(&self, write_id: &str) -> bool {
        self.segments
            .values()
            .any(|s| s.write_ids.iter().any(|w| w == write_id))
    }

    /// The snapshot after applying `actions` as commit `version`, or an
    /// error if any action does not fit this snapshot.
    pub fn apply(&self, version: u64, actions: &[Action]) -> Result<Snapshot> {
        if version != self.version + 1 {
            return Err(corrupt(format!(
                "commit {version} cannot follow version {}",
                self.version
            )));
        }
        let mut next = self.clone();
        next.version = version;
        for action in actions {
            match action {
                Action::CreateGroup(meta) => {
                    if next.groups.contains_key(&meta.name) {
                        return Err(StrataError::InvalidInput(format!(
                            "feature group {:?} already exists",
                            meta.name
                        )));
                    }
                    if meta.schema_version != 1 || meta.features.iter().any(|f| f.since != 1) {
                        return Err(StrataError::InvalidInput(
                            "a new group starts at schema version 1".into(),
                        ));
                    }
                    let check = GroupMeta::new(
                        meta.name.clone(),
                        meta.entity.clone(),
                        meta.buckets,
                        meta.features
                            .iter()
                            .map(|f| (f.name.clone(), f.data_type.clone()))
                            .collect(),
                    )?;
                    debug_assert_eq!(&check, meta);
                    next.groups.insert(meta.name.clone(), meta.clone());
                }
                Action::EvolveGroup(meta) => {
                    next.group(&meta.name)?.check_evolution(meta)?;
                    next.groups.insert(meta.name.clone(), meta.clone());
                }
                Action::Add(seg) => {
                    let group = next.group(&seg.group)?;
                    if seg.schema_version == 0 || seg.schema_version > group.schema_version {
                        return Err(StrataError::SchemaMismatch(format!(
                            "segment {} has schema version {}, group {:?} is at {}",
                            seg.id, seg.schema_version, seg.group, group.schema_version
                        )));
                    }
                    if seg.bucket >= group.buckets {
                        return Err(StrataError::InvalidInput(format!(
                            "segment {} is in bucket {}, group has {}",
                            seg.id, seg.bucket, group.buckets
                        )));
                    }
                    if seg.version != version {
                        return Err(StrataError::InvalidInput(format!(
                            "segment {} is stamped with version {}, commit is {version}",
                            seg.id, seg.version
                        )));
                    }
                    if next.segments.insert(seg.id.clone(), seg.clone()).is_some() {
                        return Err(StrataError::InvalidInput(format!(
                            "segment {} is already in the catalog",
                            seg.id
                        )));
                    }
                }
                Action::Remove { id } => {
                    if next.segments.remove(id).is_none() {
                        return Err(StrataError::NotFound(format!(
                            "segment {id} (already removed by another commit?)"
                        )));
                    }
                }
            }
        }
        Ok(next)
    }
}

/// A catalog stored under `root/_catalog/` in an object store.
#[derive(Clone, Debug)]
pub struct Catalog {
    store: Arc<dyn ObjectStore>,
    dir: Path,
    checkpoint_interval: u64,
}

impl Catalog {
    /// A catalog under `root/_catalog`.
    pub fn new(store: Arc<dyn ObjectStore>, root: &Path) -> Self {
        Catalog {
            store,
            dir: root.clone().join("_catalog"),
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
        }
    }

    /// Write a checkpoint every `n` versions (at least 1).
    pub fn with_checkpoint_interval(mut self, n: u64) -> Self {
        self.checkpoint_interval = n.max(1);
        self
    }

    fn commit_path(&self, version: u64) -> Path {
        self.dir.clone().join(format!("{version:020}.json"))
    }

    fn checkpoint_path(&self, version: u64) -> Path {
        self.dir
            .clone()
            .join(format!("{version:020}.checkpoint.json"))
    }

    fn hint_path(&self) -> Path {
        self.dir.clone().join("_last_checkpoint")
    }

    /// The highest committed version, or 0 for an empty store.
    ///
    /// Lists only the commits after the last checkpoint.
    pub async fn latest_version(&self) -> Result<u64> {
        let hint = self.read_hint().await;
        let offset = self.commit_path(hint);
        let mut latest = hint;
        let mut listing = self.store.list_with_offset(Some(&self.dir), &offset);
        while let Some(meta) = listing.next().await {
            let meta = match meta {
                Ok(m) => m,
                Err(object_store::Error::NotFound { .. }) => break,
                Err(e) => return Err(storage(e)),
            };
            if let Some(v) = meta.location.filename().and_then(parse_commit_name) {
                latest = latest.max(v);
            }
        }
        Ok(latest)
    }

    /// Snapshot at `version`, or at the latest version when `None`.
    pub async fn snapshot(&self, version: Option<u64>) -> Result<Snapshot> {
        let latest = self.latest_version().await?;
        let target = version.unwrap_or(latest);
        if target > latest {
            return Err(StrataError::NotFound(format!("catalog version {target}")));
        }
        let base = self.load_checkpoint(target).await?;
        self.replay(base, target).await
    }

    /// Bring `snapshot` up to the latest version by replaying only the
    /// commits after it.
    pub async fn refresh(&self, snapshot: &Snapshot) -> Result<Snapshot> {
        let latest = self.latest_version().await?;
        self.replay(snapshot.clone(), latest).await
    }

    /// The actions of commits `after + 1 ..= upto`, in order.
    pub async fn commits(&self, after: u64, upto: u64) -> Result<Vec<(u64, Vec<Action>)>> {
        stream::iter((after + 1)..=upto)
            .map(|v| async move {
                let commit = self.read_commit(v).await?;
                Ok::<_, StrataError>((v, commit.actions))
            })
            .buffered(FETCH_CONCURRENCY)
            .try_collect()
            .await
    }

    /// Commit `actions` on top of `base` as version `base.version + 1`.
    ///
    /// Returns the new snapshot. Fails with [`StrataError::CommitConflict`]
    /// if another writer already created that version: refresh and retry.
    /// Fails with a validation error, writing nothing, if the actions do not
    /// fit `base`.
    pub async fn commit(&self, base: &Snapshot, actions: Vec<Action>) -> Result<Snapshot> {
        let version = base.version + 1;
        let next = base.apply(version, &actions)?;
        let body = serde_json::to_vec_pretty(&Commit {
            version,
            committed_at: now_micros(),
            actions,
        })
        .map_err(storage)?;
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self
            .store
            .put_opts(&self.commit_path(version), PutPayload::from(body), opts)
            .await
        {
            Ok(_) => {}
            Err(object_store::Error::AlreadyExists { .. }) => {
                return Err(StrataError::CommitConflict { version });
            }
            Err(e) => return Err(storage(e)),
        }
        if version % self.checkpoint_interval == 0 {
            // Best effort: a missing checkpoint only makes reads replay more.
            let _ = self.write_checkpoint(&next).await;
        }
        Ok(next)
    }

    /// Write a checkpoint of `snapshot` and point `_last_checkpoint` at it.
    pub async fn write_checkpoint(&self, snapshot: &Snapshot) -> Result<()> {
        let body = serde_json::to_vec(snapshot).map_err(storage)?;
        self.store
            .put(&self.checkpoint_path(snapshot.version), body.into())
            .await
            .map_err(storage)?;
        let hint = serde_json::to_vec(&LastCheckpoint {
            version: snapshot.version,
        })
        .map_err(storage)?;
        self.store
            .put(&self.hint_path(), hint.into())
            .await
            .map_err(storage)?;
        Ok(())
    }

    async fn read_hint(&self) -> u64 {
        match self.store.get(&self.hint_path()).await {
            Ok(got) => match got.bytes().await {
                Ok(b) => serde_json::from_slice::<LastCheckpoint>(&b)
                    .map(|h| h.version)
                    .unwrap_or(0),
                Err(_) => 0,
            },
            Err(_) => 0,
        }
    }

    /// The newest checkpoint at or before `target`, or an empty snapshot.
    async fn load_checkpoint(&self, target: u64) -> Result<Snapshot> {
        let hint = self.read_hint().await;
        let floor = target - target % self.checkpoint_interval;
        let mut candidates = vec![];
        if hint <= target && hint > 0 {
            candidates.push(hint);
        }
        // Checkpoints are best effort, so look a couple of intervals back.
        candidates.extend(
            (0..3)
                .map(|i| floor.saturating_sub(i * self.checkpoint_interval))
                .filter(|&v| v > 0 && v != hint),
        );
        candidates.sort_unstable_by(|a, b| b.cmp(a));
        for v in candidates {
            match self.store.get(&self.checkpoint_path(v)).await {
                Ok(got) => {
                    let bytes = got.bytes().await.map_err(storage)?;
                    let snap: Snapshot = serde_json::from_slice(&bytes)
                        .map_err(|e| corrupt(format!("checkpoint {v}: {e}")))?;
                    if snap.version != v {
                        return Err(corrupt(format!(
                            "checkpoint {v} holds version {}",
                            snap.version
                        )));
                    }
                    return Ok(snap);
                }
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(e) => return Err(storage(e)),
            }
        }
        Ok(Snapshot::default())
    }

    async fn replay(&self, mut snap: Snapshot, target: u64) -> Result<Snapshot> {
        if snap.version >= target {
            return Ok(snap);
        }
        for (v, actions) in self.commits(snap.version, target).await? {
            snap = snap
                .apply(v, &actions)
                .map_err(|e| corrupt(format!("commit {v} does not apply: {e}")))?;
        }
        Ok(snap)
    }

    async fn read_commit(&self, version: u64) -> Result<Commit> {
        let got = match self.store.get(&self.commit_path(version)).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(corrupt(format!("commit {version} is missing")));
            }
            Err(e) => return Err(storage(e)),
        };
        let bytes = got.bytes().await.map_err(storage)?;
        let commit: Commit = serde_json::from_slice(&bytes)
            .map_err(|e| corrupt(format!("commit {version}: {e}")))?;
        if commit.version != version {
            return Err(corrupt(format!(
                "commit file {version} holds version {}",
                commit.version
            )));
        }
        Ok(commit)
    }
}

/// `00000000000000000042.json` -> 42. Checkpoints and other files -> None.
fn parse_commit_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".json")?;
    if digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()) {
        digits.parse().ok()
    } else {
        None
    }
}

fn corrupt(msg: String) -> StrataError {
    StrataError::Storage(format!("catalog: {msg}"))
}

pub(crate) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use object_store::memory::InMemory;
    use strata_core::Timestamp;

    fn group() -> GroupMeta {
        GroupMeta::new("g", "id", 4, vec![("x".into(), DataType::Float64)]).unwrap()
    }

    fn seg(id: &str, version: u64) -> SegmentMeta {
        SegmentMeta {
            id: id.into(),
            group: "g".into(),
            schema_version: 1,
            bucket: 0,
            rows: 1,
            known_at_range: (Timestamp(0), Timestamp(1)),
            event_time_range: (Timestamp(0), Timestamp(1)),
            version,
            compacted: false,
            write_ids: vec![],
            bytes: 0,
        }
    }

    fn catalog() -> Catalog {
        Catalog::new(Arc::new(InMemory::new()), &Path::from("store"))
    }

    async fn with_group(cat: &Catalog) -> Snapshot {
        cat.commit(&Snapshot::default(), vec![Action::CreateGroup(group())])
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn commits_and_snapshots() {
        let cat = catalog();
        assert_eq!(cat.latest_version().await.unwrap(), 0);
        let s1 = with_group(&cat).await;
        let s2 = cat
            .commit(
                &s1,
                vec![Action::Add(seg("a", 2)), Action::Add(seg("b", 2))],
            )
            .await
            .unwrap();
        cat.commit(
            &s2,
            vec![Action::Remove { id: "a".into() }, Action::Add(seg("c", 3))],
        )
        .await
        .unwrap();

        let v2 = cat.snapshot(Some(2)).await.unwrap();
        assert_eq!(v2.segments.keys().collect::<Vec<_>>(), ["a", "b"]);
        let v3 = cat.snapshot(None).await.unwrap();
        assert_eq!(v3.version, 3);
        assert_eq!(v3.segments.keys().collect::<Vec<_>>(), ["b", "c"]);
        assert!(cat.snapshot(Some(4)).await.is_err());
    }

    #[tokio::test]
    async fn concurrent_writers_conflict_instead_of_overwriting() {
        let cat = catalog();
        let s1 = with_group(&cat).await;
        cat.commit(&s1, vec![Action::Add(seg("a", 2))])
            .await
            .unwrap();
        // A second writer that also read version 1 loses.
        let err = cat
            .commit(&s1, vec![Action::Add(seg("b", 2))])
            .await
            .unwrap_err();
        assert!(matches!(err, StrataError::CommitConflict { version: 2 }));
        // It refreshes and retries on top of version 2.
        let fresh = cat.refresh(&s1).await.unwrap();
        assert_eq!(fresh.version, 2);
        cat.commit(&fresh, vec![Action::Add(seg("b", 3))])
            .await
            .unwrap();
        assert_eq!(cat.snapshot(None).await.unwrap().segments.len(), 2);
    }

    #[tokio::test]
    async fn invalid_actions_are_rejected_before_anything_is_written() {
        let cat = catalog();
        let s1 = with_group(&cat).await;
        // Removing a segment that is not live (e.g. a racing compaction got it).
        assert!(
            cat.commit(&s1, vec![Action::Remove { id: "zz".into() }])
                .await
                .is_err()
        );
        // Adding the same segment twice.
        let dup = vec![Action::Add(seg("a", 2)), Action::Add(seg("a", 2))];
        assert!(cat.commit(&s1, dup).await.is_err());
        // Adding to a group that does not exist.
        let mut stray = seg("b", 2);
        stray.group = "nope".into();
        assert!(cat.commit(&s1, vec![Action::Add(stray)]).await.is_err());
        // Wrong version stamp.
        assert!(
            cat.commit(&s1, vec![Action::Add(seg("c", 7))])
                .await
                .is_err()
        );
        // Creating a group twice.
        assert!(
            cat.commit(&s1, vec![Action::CreateGroup(group())])
                .await
                .is_err()
        );
        assert_eq!(cat.latest_version().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn checkpoints_give_the_same_snapshots_as_full_replay() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let root = Path::from("store");
        let cat = Catalog::new(store.clone(), &root).with_checkpoint_interval(3);
        let mut snap = with_group(&cat).await;
        for i in 0..10 {
            let v = snap.version + 1;
            let mut actions = vec![Action::Add(seg(&format!("s{i}"), v))];
            if i % 3 == 2 {
                actions.push(Action::Remove {
                    id: format!("s{}", i - 1),
                });
            }
            snap = cat.commit(&snap, actions).await.unwrap();
        }
        assert_eq!(snap.version, 11);
        assert_eq!(cat.read_hint().await, 9);

        let no_checkpoints =
            Catalog::new(store.clone(), &Path::from("store")).with_checkpoint_interval(1_000_000);
        for v in 1..=11 {
            let mut replayed = Snapshot::default();
            for (version, actions) in no_checkpoints.commits(0, v).await.unwrap() {
                replayed = replayed.apply(version, &actions).unwrap();
            }
            assert_eq!(
                cat.snapshot(Some(v)).await.unwrap(),
                replayed,
                "version {v}"
            );
        }

        // With a checkpoint at 9, commits before it are not needed any more.
        store.delete(&cat.commit_path(2)).await.unwrap();
        assert_eq!(cat.snapshot(None).await.unwrap(), snap);
        assert_eq!(cat.latest_version().await.unwrap(), 11);
    }

    #[test]
    fn commit_names() {
        assert_eq!(parse_commit_name("00000000000000000042.json"), Some(42));
        assert_eq!(
            parse_commit_name("00000000000000000042.checkpoint.json"),
            None
        );
        assert_eq!(parse_commit_name("_last_checkpoint"), None);
    }
}
