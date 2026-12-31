//! Keeping a Database on S3, or on a store that speaks its protocol.
//!
//! Everything lies under one prefix that belongs to one Database:
//!
//! - `pipedb.json`, the Root Object. It says which process owns the Database and, when all state
//!   is on S3, holds that state. Every write to it is conditional on what was read before.
//! - `tables/`, the column files of Parts, which are never overwritten.
//! - `_system/`, older pieces of the System Tables, which the Root Object lists.

pub(crate) mod bucket;
pub(crate) mod files;
pub(crate) mod hybrid;
mod options;
pub(crate) mod owner;
mod root;
#[cfg(test)]
pub(crate) mod tests;

pub use options::{S3Options, Storage};
