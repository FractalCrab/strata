use crate::{EntityKey, Timestamp};
use serde::{Deserialize, Serialize};

/// One bitemporal fact about an entity.
///
/// The feature values themselves live in an Arrow batch next to the records;
/// `row` points at them. Keeping records small (32 bytes) keeps the join's
/// working set in cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// Which entity this is about.
    pub entity: EntityKey,
    /// When the value was true in the world.
    pub event_time: Timestamp,
    /// When the system learned the value.
    pub knowledge_time: Timestamp,
    /// A deletion marker: reads that pick this record return no value.
    pub tombstone: bool,
    /// Index of this record's values in its value batch.
    pub row: u32,
}

impl Record {
    /// Build a live (non-tombstone) record.
    pub fn new(
        entity: EntityKey,
        event_time: Timestamp,
        knowledge_time: Timestamp,
        row: u32,
    ) -> Self {
        Record {
            entity,
            event_time,
            knowledge_time,
            tombstone: false,
            row,
        }
    }

    /// Effective knowledge time: `max(event_time, knowledge_time)`.
    ///
    /// A value cannot be usable before it happened, so this single number
    /// answers "was this record usable at time t?".
    #[inline]
    pub fn known_at(&self) -> Timestamp {
        self.event_time.max(self.knowledge_time)
    }
}

/// One row of a query: "features for `entity` as of `ts`".
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpineRow {
    /// Which entity to look up.
    pub entity: EntityKey,
    /// The moment the features are needed for (a prediction, a trade, a label).
    pub ts: Timestamp,
}

impl SpineRow {
    /// Build a spine row.
    pub fn new(entity: EntityKey, ts: Timestamp) -> Self {
        SpineRow { entity, ts }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_at_is_never_before_the_event() {
        let r = Record::new(EntityKey(1), Timestamp(10), Timestamp(5), 0);
        assert_eq!(r.known_at(), Timestamp(10));
        let r = Record::new(EntityKey(1), Timestamp(10), Timestamp(20), 0);
        assert_eq!(r.known_at(), Timestamp(20));
    }
}
