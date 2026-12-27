//! Building the Part that replaces some of a Table's Parts.

use std::path::Path;

use crate::core::database::{PartEntry, PartStats, TableDef};
use crate::core::hooks::Hooks;
use crate::core::part::Part;
use crate::error::{Error, Result};
use crate::types::Row;

/// Writes one Part that holds the rows of several Parts of one Table.
pub struct PartMerge<'a> {
    pub data_dir: &'a Path,
    pub table: &'a TableDef,
    pub hooks: &'a Hooks,
}

impl PartMerge<'_> {
    /// Every row of `parts`, in the order the Parts are given. Fails if a Part does not hold
    /// the Table's columns and as many rows as the Part Registry says.
    pub fn read(&self, parts: &[PartEntry]) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        for entry in parts {
            let read = self.part(&entry.path)?.read()?;
            if read.len() as u64 != entry.row_count {
                let message = format!("Row count does not match the Part in {}", entry.path);
                return Err(Error::corruption(message));
            }
            rows.extend(read);
        }
        Ok(rows)
    }

    /// Write `rows` as a new Part at `path`, sorted by the Sort Key, and return its stats.
    /// Rows with equal Sort Keys keep the order they are given in.
    pub fn write(&self, path: &str, rows: Vec<Row>) -> Result<PartStats> {
        let (first, last) = self
            .part(path)?
            .write(&self.table.sort_key, rows)?
            .ok_or_else(|| Error::validation("A merge needs at least one row"))?;
        Ok(PartStats {
            min: self.table.key_of(&first),
            max: self.table.key_of(&last),
        })
    }

    fn part(&self, path: &str) -> Result<Part> {
        let part = Part::new(self.data_dir.join(path), &self.table.schema())?;
        Ok(part.with_hooks(self.hooks.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnType, Value};

    fn table() -> TableDef {
        TableDef {
            name: "t".into(),
            columns: vec![
                ("label".into(), ColumnType::Str),
                ("id".into(), ColumnType::Int),
                ("score".into(), ColumnType::Float),
                ("ok".into(), ColumnType::Bool),
            ],
            sort_key: vec!["id".into(), "label".into()],
            op_id: 1,
        }
    }

    fn row(part: i64, index: i64) -> Row {
        // Keys repeat within a Part and across Parts, and some whole rows do too.
        let id = (index * 7 + part) % 5;
        vec![
            Value::Str(["a", "b"][(index % 2) as usize].into()),
            Value::Int(id),
            Value::Float((index % 3) as f64),
            Value::Bool(part % 2 == 0),
        ]
    }

    fn entry(path: &str, row_count: usize, stats: PartStats) -> PartEntry {
        PartEntry {
            part_id: "000000000001".into(),
            path: path.into(),
            row_count: row_count as u64,
            stats: Some(stats),
        }
    }

    #[test]
    fn a_merged_part_matches_a_reference_sort() {
        let dir = tempfile::tempdir().unwrap();
        let (table, hooks) = (table(), Hooks::default());
        let merge = PartMerge {
            data_dir: dir.path(),
            table: &table,
            hooks: &hooks,
        };

        let mut inputs = Vec::new();
        let mut reference = Vec::new();
        for part in 0..4 {
            let rows: Vec<Row> = (0..20 + part).map(|index| row(part, index)).collect();
            reference.extend(rows.clone());
            let path = format!("p{part}");
            let count = rows.len();
            let stats = merge.write(&path, rows).unwrap();
            inputs.push(entry(&path, count, stats));
        }
        // What one stable sort of every row, in the order inserted, gives.
        reference.sort_by(|a, b| Value::compare_rows(&table.key_of(a), &table.key_of(b)));

        let rows = merge.read(&inputs).unwrap();
        let stats = merge.write("merged", rows).unwrap();
        let merged = merge.part("merged").unwrap().read().unwrap();

        assert_eq!(merged, reference);
        assert_eq!(stats.min, table.key_of(&reference[0]));
        assert_eq!(stats.max, table.key_of(reference.last().unwrap()));
    }

    #[test]
    fn a_part_with_another_row_count_is_not_merged() {
        let dir = tempfile::tempdir().unwrap();
        let (table, hooks) = (table(), Hooks::default());
        let merge = PartMerge {
            data_dir: dir.path(),
            table: &table,
            hooks: &hooks,
        };
        let stats = merge.write("p", vec![row(0, 0)]).unwrap();
        let error = merge.read(&[entry("p", 2, stats)]).unwrap_err();
        assert_eq!(error.code, crate::error::Code::DataCorrupt);
    }
}
