//! Strata's offline store.
//!
//! * [`catalog`]: an append-only log of commits; every read pins a snapshot.
//! * [`segment`]: immutable, sorted Parquet files, one per group, schema
//!   version and bucket.
//! * [`compaction`]: merges small segments without dropping any version.
//!
//! Status: the catalog and compaction planner are implemented and tested on
//! a local directory. Parquet segment I/O and the `object_store` backend
//! (S3, GCS, Azure) are phase 2; see `docs/architecture.md`.

pub mod catalog;
pub mod compaction;
pub mod segment;

pub use catalog::{Action, LocalCatalog, Snapshot};
pub use segment::SegmentMeta;
