//! Owned by task 1. Mirrors `pipedb/core/types.py`.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int,
    Float,
    Str,
    Bool,
}

/// `Null` only comes from the virtual catalog tables.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
}

pub type Row = Vec<Value>;
