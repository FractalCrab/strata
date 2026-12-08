use crate::{before, finalize, rank};
use strata_core::{JoinOptions, ReadMode, Record, SpineRow};

/// Point-in-time as-of join.
///
/// Returns, for each spine row in input order, the index into `records` of
/// the winning record, or `None` when no eligible record exists (or the
/// winner is a tombstone or older than the TTL).
///
/// Runs in O(n log n + m log m) for the sorts plus O(n + m) for the sweep,
/// where n = records and m = spine rows.
pub fn asof_join(spine: &[SpineRow], records: &[Record], opts: &JoinOptions) -> Vec<Option<usize>> {
    // Spine visited in (entity, ts) order; results scattered back at the end.
    let mut order: Vec<usize> = (0..spine.len()).collect();
    order.sort_unstable_by_key(|&i| (spine[i].entity, spine[i].ts, i));

    let mut out = vec![None; spine.len()];
    match opts.mode {
        ReadMode::PointInTime => sweep_known_at(spine, records, &order, opts, &mut out),
        ReadMode::AsOfKnowledge(cutoff) => {
            sweep_event_time(spine, records, &order, opts, Some(cutoff.0), &mut out)
        }
        ReadMode::Latest => sweep_event_time(spine, records, &order, opts, None, &mut out),
    }
    out
}

/// Sweep A (`PointInTime`).
///
/// Records sorted by `(entity, known_at)`. For each spine row, fold every
/// record with `known_at <= t` into a running best by `(event_time,
/// knowledge_time, index)`. Because `known_at >= event_time`, every folded
/// record already has `event_time <= t`, so a running maximum is correct,
/// and it only grows as t grows within an entity.
fn sweep_known_at(
    spine: &[SpineRow],
    records: &[Record],
    order: &[usize],
    opts: &JoinOptions,
    out: &mut [Option<usize>],
) {
    let mut recs: Vec<usize> = (0..records.len()).collect();
    recs.sort_unstable_by_key(|&i| (records[i].entity, records[i].known_at(), i));

    let mut j = 0;
    let mut best: Option<usize> = None;
    let mut current = None;

    for &s in order {
        let row = &spine[s];
        if current != Some(row.entity) {
            current = Some(row.entity);
            best = None;
            while j < recs.len() && records[recs[j]].entity < row.entity {
                j += 1;
            }
        }
        while j < recs.len() {
            let r = &records[recs[j]];
            if r.entity != row.entity || !before(r.known_at().0, row.ts.0, opts.strict) {
                break;
            }
            if best.is_none_or(|b| rank(records, recs[j]) > rank(records, b)) {
                best = Some(recs[j]);
            }
            j += 1;
        }
        out[s] = finalize(records, best, row, opts);
    }
}

/// Sweep B (`AsOfKnowledge` and `Latest`).
///
/// Records with `known_at > cutoff` are dropped first (in storage this is a
/// statistics pushdown that skips whole files). The rest are sorted by
/// `(entity, event_time, knowledge_time, index)`; the last record with
/// `event_time <= t` is the winner.
fn sweep_event_time(
    spine: &[SpineRow],
    records: &[Record],
    order: &[usize],
    opts: &JoinOptions,
    cutoff: Option<i64>,
    out: &mut [Option<usize>],
) {
    let mut recs: Vec<usize> = (0..records.len())
        .filter(|&i| cutoff.is_none_or(|k| records[i].known_at().0 <= k))
        .collect();
    recs.sort_unstable_by_key(|&i| (records[i].entity, rank(records, i)));

    let mut j = 0;
    let mut best: Option<usize> = None;
    let mut current = None;

    for &s in order {
        let row = &spine[s];
        if current != Some(row.entity) {
            current = Some(row.entity);
            best = None;
            while j < recs.len() && records[recs[j]].entity < row.entity {
                j += 1;
            }
        }
        while j < recs.len() {
            let r = &records[recs[j]];
            if r.entity != row.entity || !before(r.event_time.0, row.ts.0, opts.strict) {
                break;
            }
            best = Some(recs[j]);
            j += 1;
        }
        out[s] = finalize(records, best, row, opts);
    }
}
