//! Strata: a time-travel feature store.
//!
//! This facade crate is what applications, the server and the Python
//! bindings depend on. It re-exports the public types and will grow the
//! `Strata::open / write / get_historical / materialize_online` API as the
//! storage layer lands (phase 2).
//!
//! ```
//! use strata::prelude::*;
//!
//! let acme = EntityKey::from_id("ACME");
//! let records = [
//!     Record::new(acme, Timestamp::from_days(273), Timestamp::from_days(301), 0), // published
//!     Record::new(acme, Timestamp::from_days(273), Timestamp::from_days(335), 1), // restated
//! ];
//! let spine = [SpineRow::new(acme, Timestamp::from_days(319))];
//! let hits = asof_join(&spine, &records, &JoinOptions::point_in_time());
//! assert_eq!(hits, vec![Some(0)]); // the restatement was not known yet
//! ```

pub use strata_core as core;
pub use strata_online as online;
pub use strata_query as query;
pub use strata_storage as storage;

/// Everything most callers need.
pub mod prelude {
    pub use strata_core::{
        EntityKey, JoinOptions, ReadMode, Record, Result, SpineRow, StrataError, Timestamp,
    };
    pub use strata_query::{asof_join, asof_join_parallel};
}
