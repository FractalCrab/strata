//! The as-of join engine.
//!
//! Given a spine (entity, time) and a set of bitemporal [`Record`]s, return
//! for each spine row the record a model could have seen at that time.
//!
//! * [`asof_join`]: single-threaded sort-merge sweep, O(n log n + m log m).
//! * [`asof_join_parallel`]: the same result, split by entity bucket and run
//!   on the rayon pool.
//! * [`oracle::asof_join_bruteforce`]: an O(n × m) reference used by tests
//!   and benchmarks. Obviously correct, too slow for real use.
//!
//! All three return identical results, including tie-breaks: among records
//! with equal `(event_time, knowledge_time)`, the one that appears later in
//! the input wins (the later write).
//!
//! [`Record`]: strata_core::Record

mod parallel;
mod sweep;

pub mod oracle;

pub use parallel::asof_join_parallel;
pub use sweep::asof_join;

use strata_core::{JoinOptions, Record, SpineRow};

/// Ordering key that decides which eligible record wins:
/// latest event, then latest correction, then latest write.
#[inline]
pub(crate) fn rank(records: &[Record], i: usize) -> (i64, i64, usize) {
    let r = &records[i];
    (r.event_time.0, r.knowledge_time.0, i)
}

/// Apply tombstone and TTL rules to the winning record.
#[inline]
pub(crate) fn finalize(
    records: &[Record],
    best: Option<usize>,
    row: &SpineRow,
    opts: &JoinOptions,
) -> Option<usize> {
    let i = best?;
    let r = &records[i];
    if r.tombstone {
        return None;
    }
    if let Some(ttl) = opts.ttl_micros
        && row.ts.0.saturating_sub(r.event_time.0) > ttl
    {
        return None;
    }
    Some(i)
}

/// `a <= b`, or `a < b` when `strict`.
#[inline]
pub(crate) fn before(a: i64, b: i64, strict: bool) -> bool {
    if strict { a < b } else { a <= b }
}
