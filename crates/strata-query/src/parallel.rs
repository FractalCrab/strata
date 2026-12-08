use crate::asof_join;
use rayon::prelude::*;
use strata_core::{JoinOptions, Record, SpineRow};

/// Parallel as-of join: partitions by entity bucket and joins each bucket
/// on the rayon pool. Returns exactly what [`asof_join`] returns.
///
/// An entity always lands in one bucket, so buckets never need to talk to
/// each other. Indices are pushed in increasing order, which keeps the
/// "later write wins" tie-break identical to the serial sweep.
pub fn asof_join_parallel(
    spine: &[SpineRow],
    records: &[Record],
    opts: &JoinOptions,
    buckets: u16,
) -> Vec<Option<usize>> {
    let buckets = buckets.max(1);
    let n = usize::from(buckets);

    let mut spine_idx: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, row) in spine.iter().enumerate() {
        spine_idx[usize::from(row.entity.bucket(buckets))].push(i);
    }
    let mut rec_idx: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, r) in records.iter().enumerate() {
        rec_idx[usize::from(r.entity.bucket(buckets))].push(i);
    }

    let parts: Vec<(Vec<usize>, Vec<Option<usize>>)> = spine_idx
        .into_par_iter()
        .zip(rec_idx.into_par_iter())
        .filter(|(s, _)| !s.is_empty())
        .map(|(s_idx, r_idx)| {
            let local_spine: Vec<SpineRow> = s_idx.iter().map(|&i| spine[i]).collect();
            let local_recs: Vec<Record> = r_idx.iter().map(|&i| records[i]).collect();
            let local = asof_join(&local_spine, &local_recs, opts);
            let global = local.into_iter().map(|w| w.map(|k| r_idx[k])).collect();
            (s_idx, global)
        })
        .collect();

    let mut out = vec![None; spine.len()];
    for (s_idx, res) in parts {
        for (i, w) in s_idx.into_iter().zip(res) {
            out[i] = w;
        }
    }
    out
}
