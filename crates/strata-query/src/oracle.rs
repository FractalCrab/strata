//! Brute-force reference implementation.
//!
//! O(n × m): for every spine row, scan every record. It is written to be
//! read, not to be fast, and is the ground truth the sweeps are tested against.

use crate::{before, finalize, rank};
use strata_core::{JoinOptions, ReadMode, Record, SpineRow};

/// Is record `r` eligible for spine row `row` under `opts`?
pub fn eligible(r: &Record, row: &SpineRow, opts: &JoinOptions) -> bool {
    if r.entity != row.entity {
        return false;
    }
    match opts.mode {
        ReadMode::PointInTime => before(r.known_at().0, row.ts.0, opts.strict),
        ReadMode::AsOfKnowledge(k) => {
            before(r.event_time.0, row.ts.0, opts.strict) && r.known_at() <= k
        }
        ReadMode::Latest => before(r.event_time.0, row.ts.0, opts.strict),
    }
}

/// Reference as-of join. Same contract as [`crate::asof_join`].
pub fn asof_join_bruteforce(
    spine: &[SpineRow],
    records: &[Record],
    opts: &JoinOptions,
) -> Vec<Option<usize>> {
    spine
        .iter()
        .map(|row| {
            let best = (0..records.len())
                .filter(|&i| eligible(&records[i], row, opts))
                .max_by_key(|&i| rank(records, i));
            finalize(records, best, row, opts)
        })
        .collect()
}
