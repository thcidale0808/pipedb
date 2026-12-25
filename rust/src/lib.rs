//! Rust port of pipedb. The Python package in `src/pipedb` is the reference.

pub mod core;
pub mod error;
pub mod pg;
pub mod sql;
pub mod types;

#[cfg(test)]
mod readme_tests;
