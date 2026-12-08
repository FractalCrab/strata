//! Segment metadata and Parquet encoding.
//!
//! A segment is one immutable Parquet file holding one feature group, one
//! schema version and one entity bucket, with rows sorted by
//! `(entity key, known_at)`. The catalog stores this metadata so queries
//! can prune files by bucket and time range before opening them.

use crate::schema::col;
use arrow::array::{Array, AsArray, RecordBatch, RecordBatchReader};
use arrow::compute::concat_batches;
use arrow::datatypes::TimestampMicrosecondType;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use strata_core::{Result, StrataError, Timestamp};

/// What the catalog knows about one segment file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    /// Unique, time-sortable id (a ULID).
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
    /// Catalog version that made the segment visible. Decides which of two
    /// otherwise identical records is the later write.
    #[serde(default)]
    pub version: u64,
    /// Rows carry their own write version (the segment came from compaction).
    #[serde(default)]
    pub compacted: bool,
    /// Idempotency keys of the writes whose rows this segment holds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub write_ids: Vec<String>,
    /// File size in bytes.
    #[serde(default)]
    pub bytes: u64,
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
    pub fn may_contain_known_by(&self, t: Timestamp) -> bool {
        self.known_at_range.0 <= t
    }

    /// Can this segment hold any record whose event happened at or before `t`?
    pub fn may_contain_event_by(&self, t: Timestamp) -> bool {
        self.event_time_range.0 <= t
    }
}

/// Encode a canonical, sorted segment batch as Parquet and describe it.
/// `version` is filled in at commit time.
pub(crate) fn encode(
    batch: &RecordBatch,
    id: String,
    group: &str,
    schema_version: u32,
    bucket: u16,
    compacted: bool,
    write_ids: Vec<String>,
) -> Result<(SegmentMeta, Bytes)> {
    let range = |name: &str| {
        let values = batch
            .column_by_name(name)
            .expect("canonical batch")
            .as_primitive::<TimestampMicrosecondType>();
        let min = values.values().iter().copied().min().unwrap_or(0);
        let max = values.values().iter().copied().max().unwrap_or(0);
        (Timestamp(min), Timestamp(max))
    };
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut buf = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).map_err(storage)?;
    writer.write(batch).map_err(storage)?;
    writer.close().map_err(storage)?;
    let meta = SegmentMeta {
        id,
        group: group.to_owned(),
        schema_version,
        bucket,
        rows: batch.num_rows() as u64,
        known_at_range: range(col::KNOWN_AT),
        event_time_range: range(col::EVENT_TIME),
        version: 0,
        compacted,
        write_ids,
        bytes: buf.len() as u64,
    };
    Ok((meta, Bytes::from(buf)))
}

/// Decode a segment file into one batch.
pub(crate) fn decode(bytes: Bytes) -> Result<RecordBatch> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(storage)?
        .with_batch_size(64 * 1024)
        .build()
        .map_err(storage)?;
    let schema = reader.schema();
    let batches = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(storage)?;
    let batch = concat_batches(&schema, &batches).map_err(storage)?;
    if batch
        .column_by_name(col::ENTITY)
        .is_none_or(|c| c.null_count() > 0)
    {
        return Err(StrataError::Storage("segment is missing entity ids".into()));
    }
    Ok(batch)
}

pub(crate) fn storage(e: impl std::fmt::Display) -> StrataError {
    StrataError::Storage(e.to_string())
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
            version: 3,
            compacted: false,
            write_ids: vec![],
            bytes: 0,
        };
        assert_eq!(
            s.path(),
            "groups/user_spend/schema_v1/bucket=007/seg-01JF8Q3X.parquet"
        );
        assert!(!s.may_contain_known_by(Timestamp(4)));
        assert!(s.may_contain_known_by(Timestamp(5)));
        assert!(!s.may_contain_event_by(Timestamp(0)));
    }

    #[test]
    fn metadata_from_before_versioning_still_parses() {
        let old = r#"{"id":"a","group":"g","schema_version":1,"bucket":0,"rows":1,
            "known_at_range":[0,1],"event_time_range":[0,1]}"#;
        let meta: SegmentMeta = serde_json::from_str(old).unwrap();
        assert_eq!(meta.version, 0);
        assert!(meta.write_ids.is_empty());
    }
}
