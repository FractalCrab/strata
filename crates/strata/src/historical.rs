//! Point-in-time reads from the offline store.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use strata_core::{
    EntityKey, JoinOptions, ReadMode, Record, Result, SpineRow, StrataError, Timestamp,
};
use strata_query::asof_join_parallel;
use strata_storage::arrow::array::{Array, AsArray, RecordBatch, UInt32Array};
use strata_storage::arrow::compute::take;
use strata_storage::arrow::datatypes::{Field, Schema, TimestampMicrosecondType};
use strata_storage::input::{self, Rounding};
use strata_storage::schema::col;
use strata_storage::{OfflineStore, ScanFilter};

/// Schema metadata key on [`get_historical`] results: the catalog version
/// that was read, so a training set can be rebuilt exactly.
pub const SNAPSHOT_METADATA_KEY: &str = "strata.snapshot_version";

/// Buckets the in-memory join is split into for parallelism.
const JOIN_BUCKETS: u16 = 64;

/// Options for [`crate::Strata::get_historical`].
#[derive(Clone, Debug)]
pub struct HistoricalOptions {
    /// Read mode, TTL, strictness and the leakage opt-in.
    pub join: JoinOptions,
    /// Spine column with the time of each row. Default `ts`.
    pub ts_column: String,
    /// Spine column with the entity id. Default: the group's entity column.
    pub entity_column: Option<String>,
    /// Features to attach. Default: all features of the group.
    pub features: Option<Vec<String>>,
    /// Catalog version to read. Default: the latest.
    pub snapshot: Option<u64>,
}

impl Default for HistoricalOptions {
    fn default() -> Self {
        HistoricalOptions {
            join: JoinOptions::point_in_time(),
            ts_column: "ts".into(),
            entity_column: None,
            features: None,
            snapshot: None,
        }
    }
}

pub(crate) async fn get_historical(
    store: &OfflineStore,
    group: &str,
    spine: &RecordBatch,
    opts: &HistoricalOptions,
) -> Result<RecordBatch> {
    let snap = store.snapshot(opts.snapshot).await?;
    let meta = snap.group(group)?;
    let entity_col = opts.entity_column.as_deref().unwrap_or(&meta.entity);
    let column = |name: &str| {
        spine
            .column_by_name(name)
            .ok_or_else(|| StrataError::InvalidInput(format!("spine has no column {name:?}")))
    };
    let ids = input::entity_ids(column(entity_col)?, entity_col)?;
    let times = input::micros(column(&opts.ts_column)?, &opts.ts_column, Rounding::Floor)?;

    // Dense codes instead of hashes: two different ids can never share a
    // code, so a hash collision cannot merge two entities' histories.
    let mut codes: HashMap<&str, u64> = HashMap::new();
    let mut buckets = BTreeSet::new();
    let mut rows = Vec::with_capacity(times.len());
    for (id, &t) in ids.iter().zip(&times) {
        let id = id.expect("entity_ids rejects nulls");
        let next = codes.len() as u64;
        let code = *codes.entry(id).or_insert_with(|| {
            buckets.insert(EntityKey::from_id(id).bucket(meta.buckets));
            next
        });
        rows.push(SpineRow::new(EntityKey(code), Timestamp(t)));
    }
    opts.join.validate(&rows)?;

    let features: Vec<String> = match &opts.features {
        Some(f) => f.clone(),
        None => meta.features.iter().map(|f| f.name.clone()).collect(),
    };
    for name in &features {
        if spine.schema().column_with_name(name).is_some() {
            return Err(StrataError::InvalidInput(format!(
                "spine already has a column named {name:?}; rename it or select other features"
            )));
        }
    }

    // Prune segments that cannot hold an eligible record for any row.
    let max_t = times.iter().copied().max().map(Timestamp);
    let filter = ScanFilter {
        buckets: Some(buckets),
        max_known_at: match opts.join.mode {
            ReadMode::PointInTime => max_t,
            ReadMode::AsOfKnowledge(k) => Some(k),
            ReadMode::Latest => None,
        },
        max_event_time: max_t,
        features: Some(features.clone()),
    };
    let data = if rows.is_empty() {
        store
            .scan(
                &snap,
                group,
                &ScanFilter {
                    buckets: Some(BTreeSet::new()),
                    ..filter
                },
            )
            .await?
    } else {
        store.scan(&snap, group, &filter).await?
    };
    if data.num_rows() > u32::MAX as usize {
        return Err(StrataError::InvalidInput(
            "query reads more than 2^32 stored rows; narrow the spine".into(),
        ));
    }

    let entity = data
        .column_by_name(col::ENTITY)
        .expect("scan layout")
        .as_string::<i32>();
    let time = |name| {
        data.column_by_name(name)
            .expect("scan layout")
            .as_primitive::<TimestampMicrosecondType>()
            .values()
            .clone()
    };
    let (event, knowledge) = (time(col::EVENT_TIME), time(col::KNOWLEDGE_TIME));
    let tombstone = data
        .column_by_name(col::TOMBSTONE)
        .expect("scan layout")
        .as_boolean();
    // Scan order is write order, so the engine's "later index wins" tie-break
    // picks the later write.
    let records: Vec<Record> = (0..data.num_rows())
        .filter_map(|i| {
            codes.get(entity.value(i)).map(|&code| Record {
                entity: EntityKey(code),
                event_time: Timestamp(event[i]),
                knowledge_time: Timestamp(knowledge[i]),
                tombstone: tombstone.value(i),
                row: i as u32,
            })
        })
        .collect();

    let hits = asof_join_parallel(&rows, &records, &opts.join, JOIN_BUCKETS);
    let picks: UInt32Array = hits.iter().map(|h| h.map(|i| records[i].row)).collect();

    let mut fields: Vec<Arc<Field>> = spine.schema().fields().iter().cloned().collect();
    let mut columns = spine.columns().to_vec();
    for name in &features {
        let values = data
            .column_by_name(name)
            .expect("scan returns requested features");
        columns.push(take(values, &picks, None).map_err(|e| StrataError::Storage(e.to_string()))?);
        fields.push(Arc::new(Field::new(name, values.data_type().clone(), true)));
    }
    let mut metadata = spine.schema().metadata().clone();
    metadata.insert(SNAPSHOT_METADATA_KEY, snap.version.to_string());
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, metadata)),
        columns,
    )
    .map_err(|e| StrataError::Storage(e.to_string()))
}
