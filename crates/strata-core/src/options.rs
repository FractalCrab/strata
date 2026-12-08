use crate::{Result, SpineRow, StrataError, Timestamp};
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
    /// Run a mode that is unsafe for some spine rows anyway. Checked by
    /// [`JoinOptions::validate`]; the raw join functions do not check it.
    pub allow_leakage: bool,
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

    /// Allow a mode that is not training-safe for every spine row.
    pub fn allow_leakage(mut self) -> Self {
        self.allow_leakage = true;
        self
    }

    /// Check the options against a spine before joining.
    ///
    /// Refuses `Latest`, and `AsOfKnowledge(K)` when any spine row is earlier
    /// than `K`, unless `allow_leakage` is set; refuses a negative TTL.
    /// Every entry point that takes user input (the facade, the Python
    /// bindings, the server) calls this.
    pub fn validate(&self, spine: &[SpineRow]) -> Result<()> {
        if let Some(ttl) = self.ttl_micros
            && ttl < 0
        {
            return Err(StrataError::InvalidInput(format!(
                "ttl must not be negative, got {ttl}µs"
            )));
        }
        if self.allow_leakage {
            return Ok(());
        }
        match self.mode {
            ReadMode::PointInTime => Ok(()),
            ReadMode::Latest => Err(StrataError::LeakageRefused(
                "mode 'latest' is not training-safe; pass allow_leakage=True to use it anyway"
                    .into(),
            )),
            ReadMode::AsOfKnowledge(k) => {
                if spine.iter().any(|row| row.ts < k) {
                    Err(StrataError::LeakageRefused(
                        "mode 'as_of_knowledge' is not training-safe for spine rows earlier than \
                         the cutoff; pass allow_leakage=True to use it anyway"
                            .into(),
                    ))
                } else {
                    Ok(())
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EntityKey;

    fn rows(ts: &[i64]) -> Vec<SpineRow> {
        ts.iter()
            .map(|&t| SpineRow::new(EntityKey(1), Timestamp(t)))
            .collect()
    }

    #[test]
    fn point_in_time_is_always_allowed() {
        assert!(
            JoinOptions::point_in_time()
                .validate(&rows(&[0, 5]))
                .is_ok()
        );
    }

    #[test]
    fn latest_needs_opt_in() {
        let opts = JoinOptions::point_in_time().with_mode(ReadMode::Latest);
        assert!(matches!(
            opts.validate(&rows(&[1])),
            Err(StrataError::LeakageRefused(_))
        ));
        assert!(opts.allow_leakage().validate(&rows(&[1])).is_ok());
    }

    #[test]
    fn as_of_knowledge_is_refused_only_for_rows_before_the_cutoff() {
        let opts = JoinOptions::point_in_time().with_mode(ReadMode::AsOfKnowledge(Timestamp(10)));
        assert!(opts.validate(&rows(&[10, 20])).is_ok());
        assert!(opts.validate(&rows(&[9, 20])).is_err());
    }

    #[test]
    fn negative_ttl_is_rejected_even_with_opt_in() {
        let opts = JoinOptions::point_in_time()
            .with_ttl_micros(-1)
            .allow_leakage();
        assert!(matches!(
            opts.validate(&[]),
            Err(StrataError::InvalidInput(_))
        ));
    }
}
