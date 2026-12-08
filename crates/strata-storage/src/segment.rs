//! Segment metadata and paths.
//!
//! A segment is one immutable Parquet file holding one feature group, one
//! schema version and one entity bucket, with rows sorted by
//! `(entity, known_at)`. The catalog stores this metadata so queries can
//! prune files by time range before opening them.

use serde::{Deserialize, Serialize};
use strata_core::Timestamp;

/// What the catalog knows about one segment file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    /// Unique, time-sortable id (a ULID in production).
    pub id: String,
    /// Feature group name, such as `user_spend`.
    pub group: String,
    /// Schema version the segment was written with.
    pub schema_version: u32,
    /// Entity bucket, `0..buckets`.
    pub bucket: u16,
    /// Number of rows.
    pub rows: u64,
    /// Smallest and largest `known_at` in the file.
    pub known_at_range: (Timestamp, Timestamp),
    /// Smallest and largest `event_time` in the file.
    pub event_time_range: (Timestamp, Timestamp),
}

impl SegmentMeta {
    /// Path of the file, relative to the store root.
    pub fn path(&self) -> String {
        format!(
            "groups/{}/schema_v{}/bucket={:03}/seg-{}.parquet",
            self.group, self.schema_version, self.bucket, self.id
        )
    }

    /// Can this segment hold any record known at or before `t`?
    /// Used to skip whole files in point-in-time reads.
    pub fn may_contain_known_by(&self, t: Timestamp) -> bool {
        self.known_at_range.0 <= t
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_layout() {
        let s = SegmentMeta {
            id: "01JF8Q3X".into(),
            group: "user_spend".into(),
            schema_version: 1,
            bucket: 7,
            rows: 10,
            known_at_range: (Timestamp(5), Timestamp(9)),
            event_time_range: (Timestamp(1), Timestamp(9)),
        };
        assert_eq!(
            s.path(),
            "groups/user_spend/schema_v1/bucket=007/seg-01JF8Q3X.parquet"
        );
        assert!(!s.may_contain_known_by(Timestamp(4)));
        assert!(s.may_contain_known_by(Timestamp(5)));
    }
}
