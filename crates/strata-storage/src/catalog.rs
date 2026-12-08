//! Append-only catalog with optimistic commits.
//!
//! Commit N is the file `_catalog/{N:020}.json`. A writer creates commit N+1
//! with create-new semantics (`O_EXCL` here, a conditional PUT on S3); if the
//! file already exists another writer won, and this one gets
//! [`StrataError::CommitConflict`] and retries on top of the new version.
//! Readers replay commits up to a version to get a consistent [`Snapshot`].

use crate::SegmentMeta;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use strata_core::{Result, StrataError};

/// One change recorded in a commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Action {
    /// A new segment becomes visible.
    Add(SegmentMeta),
    /// A segment stops being visible (after compaction). The file is deleted
    /// later, once no pinned snapshot can still read it.
    Remove {
        /// Id of the segment being removed.
        id: String,
    },
}

#[derive(Serialize, Deserialize)]
struct Commit {
    version: u64,
    actions: Vec<Action>,
}

/// The set of live segments at one catalog version.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Catalog version this snapshot reflects (0 = empty store).
    pub version: u64,
    /// Live segments by id.
    pub segments: BTreeMap<String, SegmentMeta>,
}

impl Snapshot {
    /// Live segments of one group and bucket.
    pub fn bucket<'a>(
        &'a self,
        group: &'a str,
        bucket: u16,
    ) -> impl Iterator<Item = &'a SegmentMeta> {
        self.segments
            .values()
            .filter(move |s| s.group == group && s.bucket == bucket)
    }
}

/// A catalog stored in a local directory.
pub struct LocalCatalog {
    dir: PathBuf,
}

impl LocalCatalog {
    /// Open (or create) the catalog under `root/_catalog`.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let dir = root.as_ref().join("_catalog");
        fs::create_dir_all(&dir)?;
        Ok(LocalCatalog { dir })
    }

    fn commit_path(&self, version: u64) -> PathBuf {
        self.dir.join(format!("{version:020}.json"))
    }

    /// The highest committed version, or 0 for an empty store.
    pub fn latest_version(&self) -> Result<u64> {
        let mut v = 0;
        while self.commit_path(v + 1).exists() {
            v += 1;
        }
        Ok(v)
    }

    /// Snapshot at `version`, or at the latest version when `None`.
    pub fn snapshot(&self, version: Option<u64>) -> Result<Snapshot> {
        let latest = self.latest_version()?;
        let target = version.unwrap_or(latest);
        if target > latest {
            return Err(StrataError::NotFound(format!("catalog version {target}")));
        }
        let mut snap = Snapshot::default();
        for v in 1..=target {
            let bytes = fs::read(self.commit_path(v))?;
            let commit: Commit = serde_json::from_slice(&bytes)
                .map_err(|e| StrataError::InvalidInput(format!("commit {v}: {e}")))?;
            for action in commit.actions {
                match action {
                    Action::Add(meta) => {
                        snap.segments.insert(meta.id.clone(), meta);
                    }
                    Action::Remove { id } => {
                        snap.segments.remove(&id);
                    }
                }
            }
            snap.version = v;
        }
        Ok(snap)
    }

    /// Commit `actions` as version `base + 1`.
    ///
    /// Fails with [`StrataError::CommitConflict`] if another writer already
    /// created that version; the caller re-reads and retries.
    pub fn commit(&self, base: u64, actions: Vec<Action>) -> Result<u64> {
        let version = base + 1;
        let body = serde_json::to_vec_pretty(&Commit { version, actions })
            .map_err(|e| StrataError::InvalidInput(e.to_string()))?;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.commit_path(version));
        match file {
            Ok(mut f) => {
                f.write_all(&body)?;
                f.sync_all()?;
                Ok(version)
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                Err(StrataError::CommitConflict { version })
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_core::Timestamp;

    fn seg(id: &str) -> SegmentMeta {
        SegmentMeta {
            id: id.into(),
            group: "g".into(),
            schema_version: 1,
            bucket: 0,
            rows: 1,
            known_at_range: (Timestamp(0), Timestamp(1)),
            event_time_range: (Timestamp(0), Timestamp(1)),
        }
    }

    fn temp_root(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("strata-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&p);
        p
    }

    #[test]
    fn commits_and_snapshots() {
        let root = temp_root("snap");
        let cat = LocalCatalog::open(&root).unwrap();
        assert_eq!(cat.latest_version().unwrap(), 0);
        cat.commit(0, vec![Action::Add(seg("a")), Action::Add(seg("b"))])
            .unwrap();
        cat.commit(
            1,
            vec![Action::Remove { id: "a".into() }, Action::Add(seg("c"))],
        )
        .unwrap();

        let v1 = cat.snapshot(Some(1)).unwrap();
        assert_eq!(v1.segments.keys().collect::<Vec<_>>(), ["a", "b"]);
        let v2 = cat.snapshot(None).unwrap();
        assert_eq!(v2.version, 2);
        assert_eq!(v2.segments.keys().collect::<Vec<_>>(), ["b", "c"]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn concurrent_writers_conflict_instead_of_overwriting() {
        let root = temp_root("conflict");
        let cat = LocalCatalog::open(&root).unwrap();
        assert_eq!(cat.commit(0, vec![Action::Add(seg("a"))]).unwrap(), 1);
        // A second writer that also read version 0 loses.
        let err = cat.commit(0, vec![Action::Add(seg("b"))]).unwrap_err();
        assert!(matches!(err, StrataError::CommitConflict { version: 1 }));
        // It retries on top of version 1 and succeeds.
        assert_eq!(cat.commit(1, vec![Action::Add(seg("b"))]).unwrap(), 2);
        fs::remove_dir_all(root).unwrap();
    }
}
