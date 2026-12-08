//! Python bindings: the `strata._core` extension module.
//!
//! Phase 1 passes columns as Python lists of ints. Phase 3 replaces this
//! with Arrow arrays through the C Data Interface (zero copy).

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use strata::prelude::*;

/// Hash a string entity id to the 64-bit key Strata stores.
#[pyfunction]
fn entity_key(id: &str) -> u64 {
    EntityKey::from_id(id).0
}

/// Point-in-time as-of join over plain columns.
///
/// Returns, for each spine row, the index of the winning record or None.
/// Timestamps are integers in microseconds since the Unix epoch (UTC).
/// Raises ValueError for `latest`, or `as_of_knowledge` with spine rows
/// before the cutoff, unless `allow_leakage=True`.
#[pyfunction]
#[pyo3(signature = (
    spine_entities, spine_ts, rec_entities, rec_event_time, rec_knowledge_time,
    rec_tombstone=None, mode="point_in_time", knowledge_cutoff=None,
    ttl_micros=None, strict=false, buckets=64, allow_leakage=false
))]
#[allow(clippy::too_many_arguments)]
fn asof_join(
    py: Python<'_>,
    spine_entities: Vec<u64>,
    spine_ts: Vec<i64>,
    rec_entities: Vec<u64>,
    rec_event_time: Vec<i64>,
    rec_knowledge_time: Vec<i64>,
    rec_tombstone: Option<Vec<bool>>,
    mode: &str,
    knowledge_cutoff: Option<i64>,
    ttl_micros: Option<i64>,
    strict: bool,
    buckets: u16,
    allow_leakage: bool,
) -> PyResult<Vec<Option<usize>>> {
    if spine_entities.len() != spine_ts.len() {
        return Err(PyValueError::new_err("spine columns differ in length"));
    }
    let n = rec_entities.len();
    if rec_event_time.len() != n
        || rec_knowledge_time.len() != n
        || rec_tombstone.as_ref().is_some_and(|t| t.len() != n)
    {
        return Err(PyValueError::new_err("record columns differ in length"));
    }
    let mode = match (mode, knowledge_cutoff) {
        ("point_in_time", None) => ReadMode::PointInTime,
        ("latest", None) => ReadMode::Latest,
        ("as_of_knowledge", Some(k)) => ReadMode::AsOfKnowledge(Timestamp(k)),
        ("as_of_knowledge", None) => {
            return Err(PyValueError::new_err(
                "mode 'as_of_knowledge' needs knowledge_cutoff",
            ));
        }
        (m, _) => {
            return Err(PyValueError::new_err(format!(
                "unknown mode {m:?} (or knowledge_cutoff given without 'as_of_knowledge')"
            )));
        }
    };

    let spine: Vec<SpineRow> = spine_entities
        .iter()
        .zip(&spine_ts)
        .map(|(&e, &t)| SpineRow::new(EntityKey(e), Timestamp(t)))
        .collect();
    let records: Vec<Record> = (0..n)
        .map(|i| Record {
            entity: EntityKey(rec_entities[i]),
            event_time: Timestamp(rec_event_time[i]),
            knowledge_time: Timestamp(rec_knowledge_time[i]),
            tombstone: rec_tombstone.as_ref().is_some_and(|t| t[i]),
            row: i as u32,
        })
        .collect();
    let opts = JoinOptions {
        mode,
        ttl_micros,
        strict,
        allow_leakage,
    };
    // The leakage guard and TTL check live in Rust so every entry point
    // enforces them the same way.
    opts.validate(&spine)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;

    // Release the GIL: the join is pure Rust and may take a while.
    Ok(py.detach(|| asof_join_parallel(&spine, &records, &opts, buckets)))
}

/// The `strata._core` module.
#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(entity_key, m)?)?;
    m.add_function(wrap_pyfunction!(crate::asof_join, m)?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
