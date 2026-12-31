use pipedb::types::ColumnType;

use crate::data::Table;

/// The SQL that SQLite and DuckDB share.
pub struct Ddl;

impl Ddl {
    pub fn columns(table: &Table) -> String {
        let columns: Vec<_> = table
            .columns
            .iter()
            .map(|(name, kind)| {
                let kind = match kind {
                    ColumnType::Int => "BIGINT",
                    ColumnType::Float => "DOUBLE PRECISION",
                    ColumnType::Str => "TEXT",
                    ColumnType::Bool => "BOOLEAN",
                };
                format!("{name} {kind} NOT NULL")
            })
            .collect();
        columns.join(", ")
    }

    pub fn insert(table: &Table) -> String {
        let marks = vec!["?"; table.columns.len()].join(", ");
        format!("INSERT INTO {} VALUES ({marks})", table.name)
    }
}
