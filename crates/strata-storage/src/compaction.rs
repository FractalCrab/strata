//! Compaction planning.
//!
//! Incremental writes leave many small segments per bucket. Compaction
//! merges them (a k-way merge on `(entity, known_at)`) into larger ones and
//! commits one `Add` plus the matching `Remove`s. It never drops rows: every
//! version and tombstone survives, so history reads the same afterwards.

use crate::SegmentMeta;
use std::collections::BTreeMap;

/// Group small segments into merge jobs of roughly `target_rows` each.
///
/// Segments already at or above `target_rows` are left alone. Only segments
/// of the same group, schema version and bucket are ever merged together.
/// A job always has at least two inputs.
pub fn plan(segments: &[SegmentMeta], target_rows: u64) -> Vec<Vec<SegmentMeta>> {
    let mut by_key: BTreeMap<(&str, u32, u16), Vec<&SegmentMeta>> = BTreeMap::new();
    for s in segments.iter().filter(|s| s.rows < target_rows) {
        by_key
            .entry((s.group.as_str(), s.schema_version, s.bucket))
            .or_default()
            .push(s);
    }

    let mut jobs = Vec::new();
    for (_, mut small) in by_key {
        small.sort_by(|a, b| a.id.cmp(&b.id)); // oldest first
        let mut job: Vec<SegmentMeta> = Vec::new();
        let mut rows = 0;
        for s in small {
            job.push(s.clone());
            rows += s.rows;
            if rows >= target_rows {
                if job.len() > 1 {
                    jobs.push(std::mem::take(&mut job));
                } else {
                    job.clear();
                }
                rows = 0;
            }
        }
        if job.len() > 1 {
            jobs.push(job);
        }
    }
    jobs
}

#[cfg(test)]
mod tests {
    use super::*;
    use strata_core::Timestamp;

    fn seg(id: &str, bucket: u16, rows: u64) -> SegmentMeta {
        SegmentMeta {
            id: id.into(),
            group: "g".into(),
            schema_version: 1,
            bucket,
            rows,
            known_at_range: (Timestamp(0), Timestamp(1)),
            event_time_range: (Timestamp(0), Timestamp(1)),
            version: 1,
            compacted: false,
            write_ids: vec![],
            bytes: 0,
        }
    }

    #[test]
    fn merges_small_segments_per_bucket_only() {
        let segs = vec![
            seg("1", 0, 40),
            seg("2", 0, 40),
            seg("3", 0, 40),
            seg("4", 1, 40),  // alone in its bucket: nothing to merge with
            seg("5", 0, 500), // already big
        ];
        let jobs = plan(&segs, 100);
        let ids: Vec<Vec<&str>> = jobs
            .iter()
            .map(|j| j.iter().map(|s| s.id.as_str()).collect())
            .collect();
        assert_eq!(ids, vec![vec!["1", "2", "3"]]);
    }
}
