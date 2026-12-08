use crate::Timestamp;
use serde::{Deserialize, Serialize};

/// Which records a historical read may see.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum ReadMode {
    /// Only records known by each spine row's own time. The default, and the
    /// only mode that is safe for training sets and backtests.
    #[default]
    PointInTime,
    /// Records whose event happened by the spine time and that were known by
    /// a fixed date `K`: "what did we believe on K?". Training-safe only for
    /// spine rows at or after `K`; earlier rows can see values published
    /// after their own time.
    AsOfKnowledge(Timestamp),
    /// Every correction ever made, regardless of when it was known.
    /// Useful for analysis, NOT safe for training: it leaks restatements.
    Latest,
}

impl ReadMode {
    /// Whether a spine row at time `t` read in this mode is free of leakage.
    pub fn is_training_safe_at(self, t: Timestamp) -> bool {
        match self {
            ReadMode::PointInTime => true,
            ReadMode::AsOfKnowledge(k) => t >= k,
            ReadMode::Latest => false,
        }
    }
}

/// Options for an as-of join.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct JoinOptions {
    /// Which records are eligible.
    pub mode: ReadMode,
    /// Drop a value older than this many microseconds at the spine time.
    pub ttl_micros: Option<i64>,
    /// Use `<` instead of `<=` against the spine time, for spines whose
    /// decision shares a timestamp with data that must not count.
    pub strict: bool,
}

impl JoinOptions {
    /// Point-in-time read with no TTL, inclusive bounds.
    pub fn point_in_time() -> Self {
        Self::default()
    }

    /// Set the read mode.
    pub fn with_mode(mut self, mode: ReadMode) -> Self {
        self.mode = mode;
        self
    }

    /// Set a time-to-live in microseconds.
    pub fn with_ttl_micros(mut self, ttl: i64) -> Self {
        self.ttl_micros = Some(ttl);
        self
    }

    /// Use strict (`<`) bounds against the spine time.
    pub fn strict(mut self) -> Self {
        self.strict = true;
        self
    }
}
