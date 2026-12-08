//! Strata's offline store.
//!
//! * [`store`]: [`OfflineStore`], the entry point: feature groups, writes,
//!   scans, compaction and vacuum on local disk, memory, S3, GCS or Azure.
//! * [`catalog`]: an append-only log of validated commits with checkpoints;
//!   every read pins a snapshot.
//! * [`segment`]: immutable, sorted Parquet files, one per group, schema
//!   version and entity bucket.
//! * [`schema`]: feature group definitions and additive schema evolution.
//! * [`compaction`]: plans merges of small segments; never drops a version.
//! * [`input`]: converts user columns (timestamps, entity ids) to canonical
//!   types.

pub mod catalog;
pub mod compaction;
pub mod input;
pub mod schema;
pub mod segment;
pub mod store;

pub use catalog::{Action, Catalog, Snapshot};
pub use schema::{FeatureField, GroupMeta};
pub use segment::SegmentMeta;
pub use store::{
    CompactionReport, OfflineStore, ScanFilter, VacuumOptions, VacuumReport, WriteOptions,
    WriteResult,
};

/// The Arrow version Strata's APIs use, re-exported so callers match it.
pub use arrow;
