//! Feature groups and their schemas.
//!
//! A feature group is a set of features about one kind of entity, written
//! and read together (for example `user_spend` keyed by `user_id`). Its
//! schema can only grow: a new version may add nullable features but never
//! drop, rename or retype one, so every old segment can still be read with
//! the current schema (missing columns come back as nulls).

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::Arc;
use strata_core::{Result, StrataError};

/// Input column holding when a value was true.
pub const EVENT_TIME: &str = "event_time";
/// Input column holding when a value was learned.
pub const KNOWLEDGE_TIME: &str = "knowledge_time";
/// Optional input column marking deletions.
pub const TOMBSTONE: &str = "tombstone";

/// Columns of a stored segment that Strata manages. User features follow.
pub mod col {
    /// Original entity id, as a string.
    pub const ENTITY: &str = "__entity";
    /// `EntityKey::from_id(entity)`, used for bucketing.
    pub const KEY: &str = "__key";
    /// Event time, µs UTC.
    pub const EVENT_TIME: &str = "__event_time";
    /// Knowledge time, µs UTC.
    pub const KNOWLEDGE_TIME: &str = "__knowledge_time";
    /// `max(event_time, knowledge_time)`; segments are sorted by it.
    pub const KNOWN_AT: &str = "__known_at";
    /// Deletion marker.
    pub const TOMBSTONE: &str = "__tombstone";
    /// Catalog version of the write a row came from. Stored only in
    /// compacted segments; for fresh segments it is the segment's version.
    pub const WRITE_VERSION: &str = "__write_version";
}

/// Most buckets a group may have.
pub const MAX_BUCKETS: u16 = 1024;

/// One feature of a group.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FeatureField {
    /// Column name.
    pub name: String,
    /// Arrow type of the values.
    pub data_type: DataType,
    /// Schema version that added this feature.
    pub since: u32,
}

/// A feature group's definition, as stored in the catalog.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupMeta {
    /// Group name, such as `user_spend`.
    pub name: String,
    /// Name of the entity column in written data, such as `user_id`.
    pub entity: String,
    /// Number of entity-hash buckets. Fixed for the life of the group.
    pub buckets: u16,
    /// Current schema version, starting at 1.
    pub schema_version: u32,
    /// Features in column order. Features of schema version `v` are those
    /// with `since <= v`, so every version is a prefix of the next.
    pub features: Vec<FeatureField>,
}

impl GroupMeta {
    /// Define a new group at schema version 1.
    pub fn new(
        name: impl Into<String>,
        entity: impl Into<String>,
        buckets: u16,
        features: Vec<(String, DataType)>,
    ) -> Result<Self> {
        let name = name.into();
        let entity = entity.into();
        check_name("group name", &name)?;
        if name.contains('/') {
            return Err(invalid(format!("group name {name:?} must not contain '/'")));
        }
        check_name("entity column", &entity)?;
        if !(1..=MAX_BUCKETS).contains(&buckets) {
            return Err(invalid(format!(
                "buckets must be in 1..={MAX_BUCKETS}, got {buckets}"
            )));
        }
        let meta = GroupMeta {
            name,
            entity,
            buckets,
            schema_version: 1,
            features: features
                .into_iter()
                .map(|(name, data_type)| FeatureField {
                    name,
                    data_type,
                    since: 1,
                })
                .collect(),
        };
        meta.check_features()?;
        Ok(meta)
    }

    /// The next schema version, with `added` features appended.
    pub fn evolve(&self, added: Vec<(String, DataType)>) -> Result<Self> {
        if added.is_empty() {
            return Err(invalid("schema evolution adds no features".into()));
        }
        let mut next = self.clone();
        next.schema_version += 1;
        next.features
            .extend(added.into_iter().map(|(name, data_type)| FeatureField {
                name,
                data_type,
                since: next.schema_version,
            }));
        next.check_features()?;
        Ok(next)
    }

    /// Check that `next` is a valid successor of `self`: one version later,
    /// same identity, existing features unchanged, new ones only appended.
    pub fn check_evolution(&self, next: &GroupMeta) -> Result<()> {
        let mismatch = |what: String| {
            Err(StrataError::SchemaMismatch(format!(
                "group {:?}: {what}",
                self.name
            )))
        };
        if next.name != self.name || next.entity != self.entity || next.buckets != self.buckets {
            return mismatch("name, entity column and bucket count cannot change".into());
        }
        if next.schema_version != self.schema_version + 1 {
            return mismatch(format!(
                "schema version must go from {} to {}, got {}",
                self.schema_version,
                self.schema_version + 1,
                next.schema_version
            ));
        }
        if next.features.len() <= self.features.len()
            || next.features[..self.features.len()] != self.features[..]
        {
            return mismatch(
                "features can only be added; existing ones cannot be dropped, renamed or retyped"
                    .into(),
            );
        }
        if next.features[self.features.len()..]
            .iter()
            .any(|f| f.since != next.schema_version)
        {
            return mismatch("new features must have `since` = the new schema version".into());
        }
        next.check_features()
    }

    /// Features present at schema version `version`.
    pub fn fields_at(&self, version: u32) -> impl Iterator<Item = &FeatureField> {
        self.features.iter().filter(move |f| f.since <= version)
    }

    /// Look up a feature by name.
    pub fn feature(&self, name: &str) -> Option<&FeatureField> {
        self.features.iter().find(|f| f.name == name)
    }

    /// Arrow schema of a segment written at schema version `version`.
    pub fn segment_schema(&self, version: u32, compacted: bool) -> SchemaRef {
        let mut fields = system_fields();
        if compacted {
            fields.push(Field::new(col::WRITE_VERSION, DataType::UInt64, false));
        }
        fields.extend(
            self.fields_at(version)
                .map(|f| Field::new(&f.name, f.data_type.clone(), true)),
        );
        Arc::new(Schema::new(fields))
    }

    fn check_features(&self) -> Result<()> {
        let mut seen = BTreeSet::new();
        for f in &self.features {
            check_name("feature", &f.name)?;
            if [self.entity.as_str(), EVENT_TIME, KNOWLEDGE_TIME, TOMBSTONE]
                .contains(&f.name.as_str())
            {
                return Err(invalid(format!(
                    "feature name {:?} is reserved in group {:?}",
                    f.name, self.name
                )));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(invalid(format!("feature {:?} is defined twice", f.name)));
            }
            if !supported(&f.data_type) {
                return Err(invalid(format!(
                    "feature {:?} has unsupported type {}",
                    f.name, f.data_type
                )));
            }
        }
        Ok(())
    }
}

/// The managed columns every segment starts with.
pub(crate) fn system_fields() -> Vec<Field> {
    let ts = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    vec![
        Field::new(col::ENTITY, DataType::Utf8, false),
        Field::new(col::KEY, DataType::UInt64, false),
        Field::new(col::EVENT_TIME, ts.clone(), false),
        Field::new(col::KNOWLEDGE_TIME, ts.clone(), false),
        Field::new(col::KNOWN_AT, ts, false),
        Field::new(col::TOMBSTONE, DataType::Boolean, false),
    ]
}

/// Types a feature may have.
pub fn supported(dt: &DataType) -> bool {
    use DataType::*;
    matches!(
        dt,
        Boolean
            | Int8
            | Int16
            | Int32
            | Int64
            | UInt8
            | UInt16
            | UInt32
            | UInt64
            | Float32
            | Float64
            | Utf8
            | LargeUtf8
            | Binary
            | LargeBinary
            | Date32
            | Timestamp(_, _)
            | Decimal128(_, _)
    )
}

/// Can a column of type `from` be stored as `to` without losing information?
pub fn lossless(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    from == to
        || matches!(
            (from, to),
            (Null, _)
                | (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8)
                | (Binary | LargeBinary | BinaryView, Binary | LargeBinary)
                | (Int8, Int16 | Int32 | Int64 | Float32 | Float64)
                | (Int16, Int32 | Int64 | Float32 | Float64)
                | (Int32, Int64 | Float64)
                | (
                    UInt8,
                    UInt16 | UInt32 | UInt64 | Int16 | Int32 | Int64 | Float32 | Float64
                )
                | (UInt16, UInt32 | UInt64 | Int32 | Int64 | Float32 | Float64)
                | (UInt32, UInt64 | Int64 | Float64)
                | (Float16 | Float32, Float64)
        )
}

fn check_name(what: &str, name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(invalid(format!("{what} must not be empty")));
    }
    if name.starts_with("__") {
        return Err(invalid(format!(
            "{what} {name:?}: names starting with '__' are reserved"
        )));
    }
    Ok(())
}

fn invalid(msg: String) -> StrataError {
    StrataError::InvalidInput(msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spend() -> GroupMeta {
        GroupMeta::new(
            "user_spend",
            "user_id",
            8,
            vec![("avg_30d".into(), DataType::Float64)],
        )
        .unwrap()
    }

    #[test]
    fn evolution_is_additive_only() {
        let v1 = spend();
        let v2 = v1.evolve(vec![("n_tx".into(), DataType::Int64)]).unwrap();
        assert_eq!(v2.schema_version, 2);
        v1.check_evolution(&v2).unwrap();
        assert_eq!(v2.fields_at(1).count(), 1);
        assert_eq!(v2.fields_at(2).count(), 2);

        let mut retyped = v2.clone();
        retyped.features[0].data_type = DataType::Int64;
        assert!(v1.check_evolution(&retyped).is_err());

        let mut dropped = v2.clone();
        dropped.features.remove(0);
        assert!(v1.check_evolution(&dropped).is_err());

        let mut rebucketed = v2;
        rebucketed.buckets = 16;
        assert!(v1.check_evolution(&rebucketed).is_err());
    }

    #[test]
    fn reserved_duplicate_and_unsupported_names_are_rejected() {
        let f = |n: &str| vec![(n.to_string(), DataType::Float64)];
        assert!(GroupMeta::new("g", "user_id", 8, f("user_id")).is_err());
        assert!(GroupMeta::new("g", "user_id", 8, f("event_time")).is_err());
        assert!(GroupMeta::new("g", "user_id", 8, f("__x")).is_err());
        assert!(GroupMeta::new("g/h", "user_id", 8, f("x")).is_err());
        assert!(GroupMeta::new("g", "user_id", 0, f("x")).is_err());
        assert!(spend().evolve(f("avg_30d")).is_err());
        let list = DataType::List(Arc::new(Field::new("item", DataType::Int64, true)));
        assert!(GroupMeta::new("g", "user_id", 8, vec![("x".into(), list)]).is_err());
    }

    #[test]
    fn lossless_casts() {
        assert!(lossless(&DataType::Int32, &DataType::Int64));
        assert!(lossless(&DataType::Utf8View, &DataType::Utf8));
        assert!(!lossless(&DataType::Int64, &DataType::Int32));
        assert!(!lossless(&DataType::Int64, &DataType::Float64)); // > 2^53 loses precision
        assert!(!lossless(&DataType::Float64, &DataType::Int64));
    }
}
