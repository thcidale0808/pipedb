//! A small column-oriented database that speaks the Postgres protocol.

pub mod core;
pub mod error;
pub mod ingest;
pub mod merge;
pub mod pg;
pub mod sql;
pub mod stream;
pub mod types;

#[cfg(test)]
mod readme_tests;
