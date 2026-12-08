//! Strata: a time-travel feature store.
//!
//! This facade crate is what applications, the server and the Python
//! bindings depend on.
//!
//! * [`Strata`]: open a store, define feature groups, write feature values
//!   and read point-in-time correct training data with
//!   [`Strata::get_historical`].
//! * [`prelude`]: the in-memory join engine, for data you already hold.
//!
//! ```
//! use strata::prelude::*;
//!
//! let acme = EntityKey::from_id("ACME");
//! let records = [
//!     Record::new(acme, Timestamp::from_days(273), Timestamp::from_days(301), 0), // published
//!     Record::new(acme, Timestamp::from_days(273), Timestamp::from_days(335), 1), // restated
//! ];
//! let spine = [SpineRow::new(acme, Timestamp::from_days(319))];
//! let hits = asof_join(&spine, &records, &JoinOptions::point_in_time());
//! assert_eq!(hits, vec![Some(0)]); // the restatement was not known yet
//! ```

mod historical;

pub use historical::{HistoricalOptions, SNAPSHOT_METADATA_KEY};
pub use strata_core as core;
pub use strata_online as online;
pub use strata_query as query;
pub use strata_storage as storage;
pub use strata_storage::arrow;

use strata_core::Result;
use strata_storage::arrow::array::RecordBatch;
use strata_storage::{
    CompactionReport, GroupMeta, OfflineStore, Snapshot, VacuumOptions, VacuumReport, WriteOptions,
    WriteResult,
};

/// Everything most callers need.
pub mod prelude {
    pub use crate::{HistoricalOptions, Strata};
    pub use strata_core::{
        EntityKey, JoinOptions, ReadMode, Record, Result, SpineRow, StrataError, Timestamp,
    };
    pub use strata_query::{asof_join, asof_join_parallel};
    pub use strata_storage::{GroupMeta, VacuumOptions, WriteOptions};
}

/// A feature store: an offline store plus the join engine.
#[derive(Clone, Debug)]
pub struct Strata {
    offline: OfflineStore,
}

impl Strata {
    /// Open a store by URI: a local path, `file:///…`, `memory://`, or
    /// `s3://…` / `gs://…` / `az://…` with the matching cargo feature.
    pub fn open(uri: &str) -> Result<Self> {
        Ok(Strata {
            offline: OfflineStore::open(uri)?,
        })
    }

    /// An in-memory store, for tests.
    pub fn in_memory() -> Self {
        Strata {
            offline: OfflineStore::in_memory(),
        }
    }

    /// Wrap an existing offline store.
    pub fn from_offline(offline: OfflineStore) -> Self {
        Strata { offline }
    }

    /// The offline store, for scans, snapshots and maintenance.
    pub fn offline(&self) -> &OfflineStore {
        &self.offline
    }

    /// Create a feature group.
    pub async fn create_group(&self, meta: GroupMeta) -> Result<Snapshot> {
        self.offline.create_group(meta).await
    }

    /// Write feature values. See [`OfflineStore::write`] for the columns.
    pub async fn write(
        &self,
        group: &str,
        batch: &RecordBatch,
        opts: &WriteOptions,
    ) -> Result<WriteResult> {
        self.offline.write(group, batch, opts).await
    }

    /// Attach to each spine row the feature values known at its time.
    /// See [`HistoricalOptions`].
    pub async fn get_historical(
        &self,
        group: &str,
        spine: &RecordBatch,
        opts: &HistoricalOptions,
    ) -> Result<RecordBatch> {
        historical::get_historical(&self.offline, group, spine, opts).await
    }

    /// Merge small segments of a group.
    pub async fn compact(&self, group: &str, target_rows: u64) -> Result<CompactionReport> {
        self.offline.compact(group, target_rows).await
    }

    /// Delete files no retained snapshot can read.
    pub async fn vacuum(&self, opts: &VacuumOptions) -> Result<VacuumReport> {
        self.offline.vacuum(opts).await
    }
}
