//! The online store: the latest value of each feature per entity, for
//! low-latency serving.
//!
//! Values are written by point-in-time materialisation at "now", so the
//! online value is exactly what a training row at that instant would get.
//!
//! Status: the trait and the in-memory backend are implemented. The Redis
//! backend and the Arrow-based async interface are phase 4.

mod memory;

pub use memory::MemoryStore;

use strata_core::{EntityKey, Result, Timestamp};

/// The latest feature values for one entity in one feature group.
#[derive(Clone, Debug, PartialEq)]
pub struct OnlineRow {
    /// Event time of the values.
    pub event_time: Timestamp,
    /// When the values were learned.
    pub knowledge_time: Timestamp,
    /// One value per feature, in the group's feature order.
    pub values: Vec<f64>,
}

/// A store of latest values.
///
/// Phase 4 makes this async and Arrow-based; see `docs/architecture.md`.
pub trait OnlineStore: Send + Sync {
    /// Write a row, unless the store already holds a newer one for this
    /// entity (by `(event_time, knowledge_time)`). Out-of-order writes are safe.
    fn put_latest(&self, group: &str, entity: EntityKey, row: OnlineRow) -> Result<()>;

    /// Read rows for a batch of entities; `None` where nothing is stored.
    fn get(&self, group: &str, entities: &[EntityKey]) -> Result<Vec<Option<OnlineRow>>>;
}
