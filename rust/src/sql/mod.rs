//! Owned by task 2, which adds its private modules here. The functions below are used by task 3.

pub(crate) mod ast;
mod binding;
pub mod engine;
mod executor;
mod explain;
pub(crate) mod lexer;
pub(crate) mod parser;
mod plan;
mod planner;
pub(crate) mod pytext;
#[cfg(test)]
mod testing;

use crate::error::Result;

/// The character offset and text of each statement, as `lexer.split_statements`.
pub fn split_statements(_sql: &str) -> Vec<(usize, &str)> {
    todo!("task 2")
}

/// True for SQL with only spaces, comments and semicolons.
pub fn is_empty(_sql: &str) -> Result<bool> {
    todo!("task 2")
}

/// What the server needs to know about a statement it has already run.
pub enum StatementInfo {
    /// `SET client_encoding`, with its first value.
    SetClientEncoding(String),
    /// `DEALLOCATE`; `None` means ALL.
    Deallocate(Option<String>),
    Other,
}

pub fn statement_info(_sql: &str) -> Result<StatementInfo> {
    todo!("task 2")
}
