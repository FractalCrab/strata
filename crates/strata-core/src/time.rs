use serde::{Deserialize, Serialize};
use std::fmt;

/// A point in time: microseconds since the Unix epoch, UTC.
///
/// Stored as a plain `i64` so the join engine's inner loop compares integers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Timestamp(pub i64);

impl Timestamp {
    /// The earliest representable time.
    pub const MIN: Timestamp = Timestamp(i64::MIN);
    /// The latest representable time.
    pub const MAX: Timestamp = Timestamp(i64::MAX);

    /// Microseconds per second.
    pub const MICROS_PER_SEC: i64 = 1_000_000;
    /// Microseconds per day.
    pub const MICROS_PER_DAY: i64 = 86_400 * Self::MICROS_PER_SEC;

    /// Build from whole seconds since the epoch.
    pub const fn from_secs(secs: i64) -> Self {
        Timestamp(secs * Self::MICROS_PER_SEC)
    }

    /// Build from whole days since the epoch (handy in tests and examples).
    pub const fn from_days(days: i64) -> Self {
        Timestamp(days * Self::MICROS_PER_DAY)
    }

    /// Microseconds since the epoch.
    pub const fn micros(self) -> i64 {
        self.0
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}µs", self.0)
    }
}
