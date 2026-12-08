//! Converting user columns to Strata's canonical types.
//!
//! Times become `i64` microseconds since the epoch, UTC. Arrow timestamps
//! already store UTC instants whatever their timezone label, so only the
//! unit changes. Naive timestamps (no timezone) are taken to be UTC.
//!
//! Sub-microsecond inputs are rounded in the safe direction: times that
//! decide when a value became visible are rounded up, spine times down, so
//! rounding can hide a value for a nanosecond but never reveal one early.

use arrow::array::{Array, ArrayRef, AsArray, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use strata_core::{Result, StrataError, Timestamp};

/// Which way to round a sub-microsecond time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rounding {
    /// Towards the past: for spine times.
    Floor,
    /// Towards the future: for event and knowledge times.
    Ceil,
}

/// Read a time column as µs since the epoch (UTC). Nulls are an error.
///
/// Accepts Arrow timestamps of any unit and timezone, `Date32`, `Date64`
/// and `Int64` (taken to be µs already).
pub fn micros(column: &ArrayRef, name: &str, rounding: Rounding) -> Result<Vec<i64>> {
    if column.null_count() > 0 {
        return Err(StrataError::InvalidInput(format!(
            "column {name:?} has {} null value(s); every row needs a time",
            column.null_count()
        )));
    }
    let overflow = || StrataError::InvalidInput(format!("column {name:?}: time out of range"));
    let scale = |values: &[i64], by: i64| -> Result<Vec<i64>> {
        values
            .iter()
            .map(|v| v.checked_mul(by).ok_or_else(overflow))
            .collect()
    };
    match column.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => scale(
            column.as_primitive::<TimestampSecondType>().values(),
            1_000_000,
        ),
        DataType::Timestamp(TimeUnit::Millisecond, _) => scale(
            column.as_primitive::<TimestampMillisecondType>().values(),
            1_000,
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(column
            .as_primitive::<TimestampMicrosecondType>()
            .values()
            .to_vec()),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(column
            .as_primitive::<TimestampNanosecondType>()
            .values()
            .iter()
            .map(|&ns| match rounding {
                Rounding::Floor => ns.div_euclid(1_000),
                Rounding::Ceil => ns.div_euclid(1_000) + i64::from(ns.rem_euclid(1_000) != 0),
            })
            .collect()),
        DataType::Date32 => Ok(column
            .as_primitive::<Date32Type>()
            .values()
            .iter()
            .map(|&d| i64::from(d) * Timestamp::MICROS_PER_DAY)
            .collect()),
        DataType::Date64 => scale(column.as_primitive::<Date64Type>().values(), 1_000),
        DataType::Int64 => Ok(column.as_primitive::<Int64Type>().values().to_vec()),
        other => Err(StrataError::InvalidInput(format!(
            "column {name:?} has type {other}; expected a timestamp, date or Int64 microseconds"
        ))),
    }
}

/// Read an entity column as strings. Integers are formatted in decimal;
/// other types and nulls are an error (a null entity would silently match
/// every other null).
pub fn entity_ids(column: &ArrayRef, name: &str) -> Result<StringArray> {
    if column.null_count() > 0 {
        return Err(StrataError::InvalidInput(format!(
            "entity column {name:?} has {} null value(s)",
            column.null_count()
        )));
    }
    use DataType::*;
    match column.data_type() {
        Utf8 | LargeUtf8 | Utf8View | Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32
        | UInt64 => {
            let strings = cast(column, &Utf8).map_err(|e| StrataError::Storage(e.to_string()))?;
            Ok(strings.as_string::<i32>().clone())
        }
        other => Err(StrataError::InvalidInput(format!(
            "entity column {name:?} has type {other}; use strings or integers"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, TimestampNanosecondArray};
    use std::sync::Arc;

    #[test]
    fn nanoseconds_round_in_the_safe_direction() {
        let col: ArrayRef = Arc::new(TimestampNanosecondArray::from(vec![1_500, -1_500, 2_000]));
        assert_eq!(micros(&col, "t", Rounding::Floor).unwrap(), vec![1, -2, 2]);
        assert_eq!(micros(&col, "t", Rounding::Ceil).unwrap(), vec![2, -1, 2]);
    }

    #[test]
    fn timezone_label_does_not_shift_the_instant() {
        let utc: ArrayRef = Arc::new(
            arrow::array::TimestampMicrosecondArray::from(vec![1_000]).with_timezone("UTC"),
        );
        let ny: ArrayRef = Arc::new(
            arrow::array::TimestampMicrosecondArray::from(vec![1_000])
                .with_timezone("America/New_York"),
        );
        assert_eq!(
            micros(&utc, "t", Rounding::Floor).unwrap(),
            micros(&ny, "t", Rounding::Floor).unwrap()
        );
    }

    #[test]
    fn nulls_and_bad_types_are_rejected() {
        let col: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        assert!(micros(&col, "t", Rounding::Floor).is_err());
        assert!(entity_ids(&col, "id").is_err());
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        assert!(entity_ids(&floats, "id").is_err());
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![42]));
        assert_eq!(entity_ids(&ints, "id").unwrap().value(0), "42");
    }
}
