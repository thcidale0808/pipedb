//! Shared by tasks 2 and 3; complete.

use crate::types::ColumnType;

pub const BOOL_OID: u32 = 16;
pub const INT8_OID: u32 = 20;
pub const TEXT_OID: u32 = 25;
pub const FLOAT8_OID: u32 = 701;

pub fn type_oid(column_type: ColumnType) -> u32 {
    match column_type {
        ColumnType::Int => INT8_OID,
        ColumnType::Float => FLOAT8_OID,
        ColumnType::Str => TEXT_OID,
        ColumnType::Bool => BOOL_OID,
    }
}

pub fn type_size(column_type: ColumnType) -> i16 {
    match column_type {
        ColumnType::Int | ColumnType::Float => 8,
        ColumnType::Str => -1,
        ColumnType::Bool => 1,
    }
}
