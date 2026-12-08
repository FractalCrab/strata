//! The offline store: feature groups, writes, scans, compaction and vacuum
//! on any `object_store` backend (local disk, memory, S3, GCS, Azure).
//!
//! Write path: validate and convert the batch, split it by entity bucket,
//! sort each part by `(entity key, known_at)`, upload one Parquet segment per
//! bucket, then commit them to the catalog in one atomic commit. If another
//! writer committed first, refresh and retry; the uploaded files are
//! immutable and stay valid. A crash before the commit leaves only orphan
//! files, which vacuum deletes after a grace period.
//!
//! Ordering: two records with the same entity, event time and knowledge
//! time are resolved in favour of the later write. "Later" is the catalog
//! version that committed the row, kept per row through compaction, so
//! the answer does not depend on file names, clocks or compaction.

use crate::catalog::{Action, Catalog, Snapshot, now_micros};
use crate::compaction;
use crate::input::{self, Rounding};
use crate::schema::{
    EVENT_TIME, FeatureField, GroupMeta, KNOWLEDGE_TIME, TOMBSTONE, col, lossless, system_fields,
};
use crate::segment::{self, SegmentMeta, storage};
use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, RecordBatch, TimestampMicrosecondArray, UInt32Array,
    UInt64Array, new_null_array,
};
use arrow::compute::{cast, concat_batches, take_record_batch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimestampMicrosecondType, UInt64Type};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;
use strata_core::{EntityKey, Result, StrataError, Timestamp};

const IO_CONCURRENCY: usize = 16;
const MAX_COMMIT_ATTEMPTS: usize = 32;

/// Options for [`OfflineStore::write`].
#[derive(Clone, Debug, Default)]
pub struct WriteOptions {
    /// Idempotency key. A write whose key is already committed does nothing,
    /// so a job can safely retry after a timeout or crash.
    pub write_id: Option<String>,
}

/// What a write did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteResult {
    /// Catalog version that holds the write.
    pub version: u64,
    /// Rows written.
    pub rows: u64,
    /// Segment files created.
    pub segments: usize,
    /// The write id was already committed; nothing was written.
    pub duplicate: bool,
}

/// Which segments and columns a scan reads.
#[derive(Clone, Debug, Default)]
pub struct ScanFilter {
    /// Only these entity buckets.
    pub buckets: Option<BTreeSet<u16>>,
    /// Skip segments whose every record was known after this time.
    pub max_known_at: Option<Timestamp>,
    /// Skip segments whose every event happened after this time.
    pub max_event_time: Option<Timestamp>,
    /// Only these features (default: all, at the current schema version).
    pub features: Option<Vec<String>>,
}

/// What compaction did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompactionReport {
    /// Merge jobs committed.
    pub jobs: usize,
    /// Input segments replaced.
    pub merged_segments: usize,
    /// Jobs dropped because another commit removed one of their inputs.
    pub skipped: usize,
    /// Catalog version after compaction.
    pub version: u64,
}

/// Options for [`OfflineStore::vacuum`].
#[derive(Clone, Debug)]
pub struct VacuumOptions {
    /// Keep every file readable by the last `retain_versions` snapshots.
    /// Readers pinned to older versions may find files gone.
    pub retain_versions: u64,
    /// Never delete a file younger than this: it may belong to a write
    /// that has uploaded but not yet committed.
    pub grace: Duration,
    /// Report what would be deleted without deleting it.
    pub dry_run: bool,
}

impl Default for VacuumOptions {
    fn default() -> Self {
        VacuumOptions {
            retain_versions: 100,
            grace: Duration::from_secs(3600),
            dry_run: false,
        }
    }
}

/// What vacuum deleted (or would delete, in a dry run).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VacuumReport {
    /// Paths of deleted files.
    pub deleted: Vec<String>,
    /// Oldest catalog version whose files were all kept.
    pub retained_from: u64,
}

/// An offline feature store rooted at one path of an object store.
#[derive(Clone, Debug)]
pub struct OfflineStore {
    store: Arc<dyn ObjectStore>,
    root: Path,
    catalog: Catalog,
}

impl OfflineStore {
    /// A store at `root` in `store`.
    pub fn new(store: Arc<dyn ObjectStore>, root: Path) -> Self {
        let catalog = Catalog::new(store.clone(), &root);
        OfflineStore {
            store,
            root,
            catalog,
        }
    }

    /// Open a store by URI.
    ///
    /// * `memory://` — in memory, for tests.
    /// * `file:///abs/path` or a plain path — local disk (created if needed).
    /// * `s3://bucket/prefix`, `gs://…`, `az://…` — cloud storage, with the
    ///   matching cargo feature (`s3`, `gcs`, `azure`). Credentials and
    ///   options come from the environment (`AWS_REGION`, …). On S3, commits
    ///   rely on conditional writes (`If-None-Match`), which AWS S3 supports;
    ///   check before using an S3-compatible store.
    pub fn open(uri: &str) -> Result<Self> {
        if uri.starts_with("memory://") {
            return Ok(Self::in_memory());
        }
        if let Some(path) = uri.strip_prefix("file://") {
            return Self::open_local(path);
        }
        if uri.contains("://") {
            let url = url::Url::parse(uri)
                .map_err(|e| StrataError::InvalidInput(format!("bad store URI {uri:?}: {e}")))?;
            let (store, root) =
                object_store::parse_url_opts(&url, std::env::vars()).map_err(|e| {
                    StrataError::InvalidInput(format!(
                        "cannot open {uri:?}: {e} (is the cargo feature for this scheme enabled?)"
                    ))
                })?;
            return Ok(Self::new(Arc::from(store), root));
        }
        Self::open_local(uri)
    }

    /// A store in a local directory, created if missing. Writes are fsynced.
    pub fn open_local(dir: impl AsRef<std::path::Path>) -> Result<Self> {
        std::fs::create_dir_all(dir.as_ref())?;
        let fs = LocalFileSystem::new_with_prefix(dir.as_ref())
            .map_err(storage)?
            .with_fsync(true);
        Ok(Self::new(Arc::new(fs), Path::default()))
    }

    /// An in-memory store.
    pub fn in_memory() -> Self {
        Self::new(Arc::new(InMemory::new()), Path::default())
    }

    /// Use a different checkpoint interval (default 50 commits).
    pub fn with_checkpoint_interval(mut self, n: u64) -> Self {
        self.catalog = self.catalog.with_checkpoint_interval(n);
        self
    }

    /// The catalog.
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Snapshot at a version, or the latest.
    pub async fn snapshot(&self, version: Option<u64>) -> Result<Snapshot> {
        self.catalog.snapshot(version).await
    }

    /// Create a feature group.
    pub async fn create_group(&self, meta: GroupMeta) -> Result<Snapshot> {
        self.commit_with_retry(|snap| {
            if snap.groups.contains_key(&meta.name) {
                return Err(StrataError::InvalidInput(format!(
                    "feature group {:?} already exists",
                    meta.name
                )));
            }
            Ok(vec![Action::CreateGroup(meta.clone())])
        })
        .await
    }

    /// Add features to a group (a new schema version). Existing data reads
    /// back with nulls for the new features.
    pub async fn evolve_group(
        &self,
        group: &str,
        added: Vec<(String, DataType)>,
    ) -> Result<Snapshot> {
        self.commit_with_retry(|snap| {
            Ok(vec![Action::EvolveGroup(
                snap.group(group)?.evolve(added.clone())?,
            )])
        })
        .await
    }

    /// Write a batch of feature values.
    ///
    /// The batch has the group's entity column (strings or integers),
    /// `event_time` and `knowledge_time` (timestamps, dates or Int64 µs),
    /// an optional `tombstone` (boolean) and every feature of the group's
    /// current schema (null where there is no value). Unknown columns are
    /// rejected so a typo cannot silently drop data.
    pub async fn write(
        &self,
        group: &str,
        batch: &RecordBatch,
        opts: &WriteOptions,
    ) -> Result<WriteResult> {
        let mut snap = self.catalog.snapshot(None).await?;
        let duplicate = |version| WriteResult {
            version,
            rows: 0,
            segments: 0,
            duplicate: true,
        };
        if let Some(id) = &opts.write_id
            && snap.has_write(id)
        {
            return Ok(duplicate(snap.version));
        }
        let meta = snap.group(group)?.clone();
        let canon = canonicalize(&meta, batch)?;
        let rows = canon.num_rows() as u64;
        if rows == 0 {
            return Ok(WriteResult {
                version: snap.version,
                rows: 0,
                segments: 0,
                duplicate: false,
            });
        }

        let write_ids: Vec<String> = opts.write_id.iter().cloned().collect();
        let mut files = Vec::new();
        for (bucket, part) in partition_sorted(&canon, meta.buckets)? {
            files.push(segment::encode(
                &part,
                ulid::Ulid::generate().to_string(),
                &meta.name,
                meta.schema_version,
                bucket,
                false,
                write_ids.clone(),
            )?);
        }
        let metas: Vec<SegmentMeta> = files.iter().map(|(m, _)| m.clone()).collect();
        let uploaded = stream::iter(files)
            .map(|(m, bytes)| async move { self.put_new(&m, bytes).await })
            .buffer_unordered(IO_CONCURRENCY)
            .try_collect::<Vec<()>>()
            .await;
        if let Err(e) = uploaded {
            self.delete_files(&metas).await;
            return Err(e);
        }

        for _ in 0..MAX_COMMIT_ATTEMPTS {
            let version = snap.version + 1;
            let actions = metas
                .iter()
                .map(|m| {
                    Action::Add(SegmentMeta {
                        version,
                        ..m.clone()
                    })
                })
                .collect();
            match self.catalog.commit(&snap, actions).await {
                Ok(next) => {
                    return Ok(WriteResult {
                        version: next.version,
                        rows,
                        segments: metas.len(),
                        duplicate: false,
                    });
                }
                Err(StrataError::CommitConflict { .. }) => {
                    snap = self.catalog.refresh(&snap).await?;
                    if let Some(id) = &opts.write_id
                        && snap.has_write(id)
                    {
                        self.delete_files(&metas).await;
                        return Ok(duplicate(snap.version));
                    }
                }
                Err(e) => {
                    self.delete_files(&metas).await;
                    return Err(e);
                }
            }
        }
        self.delete_files(&metas).await;
        Err(StrataError::Storage(format!(
            "gave up after {MAX_COMMIT_ATTEMPTS} conflicting commits"
        )))
    }

    /// Read a group's records at a snapshot, oldest write first.
    ///
    /// Columns: the managed `__*` columns of [`col`] (always including
    /// `__write_version`), then the requested features. Features a segment
    /// predates come back as nulls.
    pub async fn scan(
        &self,
        snapshot: &Snapshot,
        group: &str,
        filter: &ScanFilter,
    ) -> Result<RecordBatch> {
        let meta = snapshot.group(group)?;
        let features: Vec<FeatureField> = match &filter.features {
            None => meta.features.clone(),
            Some(names) => names
                .iter()
                .map(|n| {
                    meta.feature(n).cloned().ok_or_else(|| {
                        StrataError::NotFound(format!("feature {n:?} in group {group:?}"))
                    })
                })
                .collect::<Result<_>>()?,
        };
        let schema = scan_schema(&features);
        let segments: Vec<&SegmentMeta> = snapshot
            .segments_of(group)
            .filter(|s| {
                filter
                    .buckets
                    .as_ref()
                    .is_none_or(|b| b.contains(&s.bucket))
            })
            .filter(|s| {
                filter
                    .max_known_at
                    .is_none_or(|t| s.may_contain_known_by(t))
            })
            .filter(|s| {
                filter
                    .max_event_time
                    .is_none_or(|t| s.may_contain_event_by(t))
            })
            .collect();

        let parts: Vec<RecordBatch> = stream::iter(segments)
            .map(|s| {
                let (features, schema) = (&features, &schema);
                async move {
                    let batch = self.read_segment(s).await?;
                    align(&batch, s, features, schema)
                }
            })
            .buffered(IO_CONCURRENCY)
            .try_collect()
            .await?;
        let batch = concat_batches(&schema, &parts).map_err(storage)?;
        sort_rows(&batch, |wv, _, _| wv)
    }

    /// Merge small segments of a group into segments of about `target_rows`.
    ///
    /// Every row, version and tombstone is kept, and so is each row's write
    /// order, so queries return the same results before and after.
    pub async fn compact(&self, group: &str, target_rows: u64) -> Result<CompactionReport> {
        let mut snap = self.catalog.snapshot(None).await?;
        let meta = snap.group(group)?.clone();
        let live: Vec<SegmentMeta> = snap.segments_of(group).cloned().collect();
        let mut report = CompactionReport::default();

        for job in compaction::plan(&live, target_rows) {
            let (schema_version, bucket) = (job[0].schema_version, job[0].bucket);
            let schema = meta.segment_schema(schema_version, true);
            let features: Vec<FeatureField> = meta.fields_at(schema_version).cloned().collect();
            let parts: Vec<RecordBatch> = stream::iter(&job)
                .map(|s| {
                    let (features, schema) = (&features, &schema);
                    async move {
                        let batch = self.read_segment(s).await?;
                        let aligned = align(&batch, s, features, &scan_schema(features))?;
                        // scan_schema and the compacted segment schema hold
                        // the same columns in the same order.
                        RecordBatch::try_new(schema.clone(), aligned.columns().to_vec())
                            .map_err(storage)
                    }
                })
                .buffered(IO_CONCURRENCY)
                .try_collect()
                .await?;
            let merged = concat_batches(&schema, &parts).map_err(storage)?;
            let merged = sort_rows(&merged, |wv, key, known_at| (key, known_at, wv))?;
            let write_ids = job.iter().flat_map(|s| s.write_ids.clone()).collect();
            let (out, bytes) = segment::encode(
                &merged,
                ulid::Ulid::generate().to_string(),
                group,
                schema_version,
                bucket,
                true,
                write_ids,
            )?;
            self.put_new(&out, bytes).await?;

            let mut done = false;
            for _ in 0..MAX_COMMIT_ATTEMPTS {
                let mut actions = vec![Action::Add(SegmentMeta {
                    version: snap.version + 1,
                    ..out.clone()
                })];
                actions.extend(job.iter().map(|s| Action::Remove { id: s.id.clone() }));
                match self.catalog.commit(&snap, actions).await {
                    Ok(next) => {
                        snap = next;
                        report.jobs += 1;
                        report.merged_segments += job.len();
                        done = true;
                        break;
                    }
                    Err(StrataError::CommitConflict { .. }) => {
                        snap = self.catalog.refresh(&snap).await?;
                        if job.iter().any(|s| !snap.segments.contains_key(&s.id)) {
                            break; // someone else compacted these; drop our copy
                        }
                    }
                    Err(e) => {
                        self.delete_files(std::slice::from_ref(&out)).await;
                        return Err(e);
                    }
                }
            }
            if !done {
                self.delete_files(std::slice::from_ref(&out)).await;
                report.skipped += 1;
            }
        }
        report.version = snap.version;
        Ok(report)
    }

    /// Delete segment files no retained snapshot can read: segments removed
    /// by compaction before the retention window, and orphans from writes
    /// that never committed. Catalog commits are never deleted.
    pub async fn vacuum(&self, opts: &VacuumOptions) -> Result<VacuumReport> {
        let latest = self.catalog.snapshot(None).await?;
        let from = latest.version.saturating_sub(opts.retain_versions);
        let base = self.catalog.snapshot(Some(from)).await?;
        let mut keep: HashSet<Path> = base
            .segments
            .values()
            .map(|s| self.segment_path(s))
            .collect();
        for (_, actions) in self.catalog.commits(from, latest.version).await? {
            for action in actions {
                if let Action::Add(s) = action {
                    keep.insert(self.segment_path(&s));
                }
            }
        }

        let cutoff = now_micros().saturating_sub(opts.grace.as_micros() as i64);
        let prefix = self.root.clone().join("groups");
        let mut doomed = Vec::new();
        let mut listing = self.store.list(Some(&prefix));
        while let Some(obj) = listing.next().await {
            let obj = match obj {
                Ok(o) => o,
                Err(object_store::Error::NotFound { .. }) => break,
                Err(e) => return Err(storage(e)),
            };
            if !keep.contains(&obj.location) && obj.last_modified.timestamp_micros() < cutoff {
                doomed.push(obj.location);
            }
        }
        doomed.sort();
        if !opts.dry_run {
            stream::iter(doomed.iter())
                .map(|p| async move {
                    match self.store.delete(p).await {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                        Err(e) => Err(storage(e)),
                    }
                })
                .buffer_unordered(IO_CONCURRENCY)
                .try_collect::<Vec<()>>()
                .await?;
        }
        Ok(VacuumReport {
            deleted: doomed.iter().map(|p| p.to_string()).collect(),
            retained_from: from,
        })
    }

    fn segment_path(&self, seg: &SegmentMeta) -> Path {
        seg.path()
            .split('/')
            .fold(self.root.clone(), |p, part| p.join(part))
    }

    async fn read_segment(&self, seg: &SegmentMeta) -> Result<RecordBatch> {
        let path = self.segment_path(seg);
        let bytes = match self.store.get(&path).await {
            Ok(got) => got.bytes().await.map_err(storage)?,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(StrataError::NotFound(format!(
                    "segment file {path} (deleted by vacuum? read a newer snapshot)"
                )));
            }
            Err(e) => return Err(storage(e)),
        };
        let batch = segment::decode(bytes)?;
        if batch.num_rows() as u64 != seg.rows {
            return Err(StrataError::Storage(format!(
                "segment {path} has {} rows, catalog says {}",
                batch.num_rows(),
                seg.rows
            )));
        }
        Ok(batch)
    }

    async fn put_new(&self, seg: &SegmentMeta, bytes: Bytes) -> Result<()> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        self.store
            .put_opts(&self.segment_path(seg), PutPayload::from(bytes), opts)
            .await
            .map(|_| ())
            .map_err(storage)
    }

    /// Best effort: anything left behind is an orphan for vacuum.
    async fn delete_files(&self, segs: &[SegmentMeta]) {
        for s in segs {
            let _ = self.store.delete(&self.segment_path(s)).await;
        }
    }

    async fn commit_with_retry(
        &self,
        build: impl Fn(&Snapshot) -> Result<Vec<Action>>,
    ) -> Result<Snapshot> {
        let mut snap = self.catalog.snapshot(None).await?;
        for _ in 0..MAX_COMMIT_ATTEMPTS {
            let actions = build(&snap)?;
            match self.catalog.commit(&snap, actions).await {
                Err(StrataError::CommitConflict { .. }) => {
                    snap = self.catalog.refresh(&snap).await?;
                }
                other => return other,
            }
        }
        Err(StrataError::Storage(format!(
            "gave up after {MAX_COMMIT_ATTEMPTS} conflicting commits"
        )))
    }
}

/// Validate a user batch against the group schema and convert it to the
/// canonical segment layout, in input order.
fn canonicalize(meta: &GroupMeta, batch: &RecordBatch) -> Result<RecordBatch> {
    let mismatch =
        |msg: String| StrataError::SchemaMismatch(format!("group {:?}: {msg}", meta.name));
    let fixed = [meta.entity.as_str(), EVENT_TIME, KNOWLEDGE_TIME, TOMBSTONE];
    for field in batch.schema().fields() {
        let name = field.name().as_str();
        if !fixed.contains(&name) && meta.feature(name).is_none() {
            return Err(mismatch(format!(
                "column {name:?} is not a feature of this group (add it with evolve_group)"
            )));
        }
    }
    let column = |name: &str| {
        batch.column_by_name(name).ok_or_else(|| {
            mismatch(format!(
                "missing column {name:?} (every feature must be present; use nulls for no value)"
            ))
        })
    };

    let n = batch.num_rows();
    if n > u32::MAX as usize {
        return Err(StrataError::InvalidInput(format!(
            "a single write is limited to {} rows",
            u32::MAX
        )));
    }
    let ids = input::entity_ids(column(&meta.entity)?, &meta.entity)?;
    let event = input::micros(column(EVENT_TIME)?, EVENT_TIME, Rounding::Ceil)?;
    let knowledge = input::micros(column(KNOWLEDGE_TIME)?, KNOWLEDGE_TIME, Rounding::Ceil)?;
    let tombstone = match batch.column_by_name(TOMBSTONE) {
        None => BooleanArray::from(vec![false; n]),
        Some(c) if c.data_type() == &DataType::Boolean => c
            .as_boolean()
            .iter()
            .map(|v| Some(v.unwrap_or(false)))
            .collect(),
        Some(c) => {
            return Err(mismatch(format!(
                "column {TOMBSTONE:?} must be boolean, got {}",
                c.data_type()
            )));
        }
    };
    let keys: UInt64Array = ids
        .iter()
        .map(|id| Some(EntityKey::from_id(id.unwrap_or_default()).0))
        .collect();
    let known_at: Vec<i64> = event
        .iter()
        .zip(&knowledge)
        .map(|(e, k)| *e.max(k))
        .collect();
    let ts = |v: Vec<i64>| -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
    };

    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(keys),
        ts(event),
        ts(knowledge),
        ts(known_at),
        Arc::new(tombstone),
    ];
    for f in meta.fields_at(meta.schema_version) {
        let c = column(&f.name)?;
        columns.push(if c.data_type() == &f.data_type {
            c.clone()
        } else if lossless(c.data_type(), &f.data_type) {
            cast(c, &f.data_type).map_err(storage)?
        } else {
            return Err(mismatch(format!(
                "feature {:?} has type {}, the group stores {}",
                f.name,
                c.data_type(),
                f.data_type
            )));
        });
    }
    RecordBatch::try_new(meta.segment_schema(meta.schema_version, false), columns).map_err(storage)
}

/// Split a canonical batch by bucket; sort each part by `(key, known_at)`,
/// keeping input order among equal keys.
fn partition_sorted(canon: &RecordBatch, buckets: u16) -> Result<Vec<(u16, RecordBatch)>> {
    let keys = canon.column(1).as_primitive::<UInt64Type>();
    let mut by_bucket: BTreeMap<u16, Vec<u32>> = BTreeMap::new();
    for (i, key) in keys.values().iter().enumerate() {
        by_bucket
            .entry(EntityKey(*key).bucket(buckets))
            .or_default()
            .push(i as u32);
    }
    by_bucket
        .into_iter()
        .map(|(bucket, idx)| {
            let part = take_record_batch(canon, &UInt32Array::from(idx)).map_err(storage)?;
            Ok((
                bucket,
                sort_rows(&part, |_, key, known_at| (key, known_at))?,
            ))
        })
        .collect()
}

/// Stable sort of a canonical batch by a key built from
/// `(write_version, entity key, known_at)`. Batches without a write version
/// column pass 0.
fn sort_rows<K: Ord>(batch: &RecordBatch, key: impl Fn(u64, u64, i64) -> K) -> Result<RecordBatch> {
    let keys = batch.column(1).as_primitive::<UInt64Type>().values();
    let known = batch
        .column(4)
        .as_primitive::<TimestampMicrosecondType>()
        .values();
    let wv = batch
        .column_by_name(col::WRITE_VERSION)
        .map(|c| c.as_primitive::<UInt64Type>().values().clone());
    let k = |i: usize| key(wv.as_ref().map_or(0, |w| w[i]), keys[i], known[i]);
    if (1..batch.num_rows()).all(|i| k(i - 1) <= k(i)) {
        return Ok(batch.clone());
    }
    let mut idx: Vec<u32> = (0..batch.num_rows() as u32).collect();
    idx.sort_by_key(|&i| k(i as usize)); // stable
    take_record_batch(batch, &UInt32Array::from(idx)).map_err(storage)
}

/// Columns a scan returns: managed columns, write version, features.
fn scan_schema(features: &[FeatureField]) -> SchemaRef {
    let mut fields = system_fields();
    fields.push(Field::new(col::WRITE_VERSION, DataType::UInt64, false));
    fields.extend(
        features
            .iter()
            .map(|f| Field::new(&f.name, f.data_type.clone(), true)),
    );
    Arc::new(Schema::new(fields))
}

/// Bring one decoded segment to the scan layout: add the write version
/// (from the segment if compacted) and nulls for features it predates.
fn align(
    batch: &RecordBatch,
    seg: &SegmentMeta,
    features: &[FeatureField],
    schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    let corrupt =
        |name: &str| StrataError::Storage(format!("segment {} lacks column {name:?}", seg.id));
    let mut columns: Vec<ArrayRef> = system_fields()
        .iter()
        .map(|f| {
            batch
                .column_by_name(f.name())
                .cloned()
                .ok_or_else(|| corrupt(f.name()))
        })
        .collect::<Result<_>>()?;
    columns.push(match batch.column_by_name(col::WRITE_VERSION) {
        Some(c) => c.clone(),
        None if seg.compacted => return Err(corrupt(col::WRITE_VERSION)),
        None => Arc::new(UInt64Array::from(vec![seg.version; n])),
    });
    for f in features {
        columns.push(match batch.column_by_name(&f.name) {
            Some(c) if c.data_type() == &f.data_type => c.clone(),
            Some(c) => {
                return Err(StrataError::Storage(format!(
                    "segment {} stores {:?} as {}, schema says {}",
                    seg.id,
                    f.name,
                    c.data_type(),
                    f.data_type
                )));
            }
            None if f.since > seg.schema_version => new_null_array(&f.data_type, n),
            None => return Err(corrupt(&f.name)),
        });
    }
    RecordBatch::try_new(schema.clone(), columns).map_err(storage)
}
