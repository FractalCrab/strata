//! Core types shared by every Strata crate.
//!
//! This crate does no I/O. It defines what a bitemporal fact is
//! ([`Record`]), what a query asks for ([`SpineRow`], [`JoinOptions`]),
//! and the error type used across the workspace.

mod entity;
mod error;
mod options;
mod record;
mod time;

pub use entity::EntityKey;
pub use error::{Result, StrataError};
pub use options::{JoinOptions, ReadMode};
pub use record::{Record, SpineRow};
pub use time::Timestamp;
