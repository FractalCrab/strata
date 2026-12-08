use thiserror::Error;

/// Errors shared across Strata's library crates.
#[derive(Debug, Error)]
pub enum StrataError {
    /// Another writer committed the same catalog version first.
    #[error("commit conflict: version {version} already exists")]
    CommitConflict {
        /// The version this writer tried to create.
        version: u64,
    },
    /// Data does not match the feature group's schema.
    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),
    /// A requested feature group, snapshot or feature does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// Input that breaks an invariant, such as mismatched column lengths.
    #[error("invalid input: {0}")]
    InvalidInput(String),
    /// A read mode that can leak future information was requested for rows
    /// where it is unsafe, without `allow_leakage`.
    #[error("refused: {0}")]
    LeakageRefused(String),
    /// Object store, Parquet or Arrow failure.
    #[error("storage: {0}")]
    Storage(String),
    /// Filesystem or network failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Shorthand for `Result<T, StrataError>`.
pub type Result<T> = std::result::Result<T, StrataError>;
