//! An in-memory `Catalog` for tests.

use std::sync::Mutex;

use crate::core::database::{Catalog, PartEntry, PartStats, TableDef};
use crate::error::{Code, Error, Result};
use crate::sql::pytext;
use crate::types::{ColumnType, Row};

pub(crate) struct MemoryPart {
    pub entry: PartEntry,
    /// Every column of the Table, in Sort Key order.
    pub rows: Vec<Row>,
}

#[derive(Default)]
pub(crate) struct MemoryCatalog {
    pub tables: Mutex<Vec<(TableDef, Vec<MemoryPart>)>>,
}

impl MemoryCatalog {
    pub(crate) fn add_table(
        &self,
        name: &str,
        columns: &[(&str, ColumnType)],
        sort_key: &[&str],
    ) -> u64 {
        let mut tables = self.tables.lock().unwrap();
        let op_id = 1 + tables.iter().map(|t| 1 + t.1.len() as u64).sum::<u64>();
        let table = TableDef {
            name: name.into(),
            columns: columns
                .iter()
                .map(|(name, t)| ((*name).into(), *t))
                .collect(),
            sort_key: sort_key.iter().map(|name| (*name).into()).collect(),
            op_id,
        };
        tables.push((table, Vec::new()));
        op_id
    }

    /// Add one Part with `rows`, whose values are in Table order.
    pub(crate) fn add_part(&self, table: &str, mut rows: Vec<Row>) {
        let mut tables = self.tables.lock().unwrap();
        let total: usize = tables.iter().map(|t| t.1.len()).sum();
        let (def, parts) = tables.iter_mut().find(|t| t.0.name == table).unwrap();
        let key: Vec<usize> = def
            .sort_key
            .iter()
            .map(|name| def.columns.iter().position(|c| c.0 == *name).unwrap())
            .collect();
        let values = |row: &Row| key.iter().map(|&i| row[i].clone()).collect::<Row>();
        rows.sort_by(|a, b| compare_rows(&values(a), &values(b)));
        let part_id = format!("{:012}", total + 1);
        let entry = PartEntry {
            path: format!("tables/{table}/parts/{part_id}"),
            part_id,
            row_count: rows.len() as u64,
            stats: Some(PartStats {
                min: values(rows.first().unwrap()),
                max: values(rows.last().unwrap()),
            }),
        };
        parts.push(MemoryPart { entry, rows });
    }
}

pub(crate) fn compare_rows(a: &Row, b: &Row) -> std::cmp::Ordering {
    use crate::sql::ast::Datum;
    let order = |(a, b)| Datum::from(a).compare(Datum::from(b)).unwrap();
    a.iter()
        .zip(b)
        .map(order)
        .find(|order| order.is_ne())
        .unwrap_or(std::cmp::Ordering::Equal)
}

impl Catalog for MemoryCatalog {
    fn committed_tables(&self) -> Result<Vec<TableDef>> {
        Ok(self
            .tables
            .lock()
            .unwrap()
            .iter()
            .map(|t| t.0.clone())
            .collect())
    }

    fn table(&self, name: &str) -> Result<TableDef> {
        let tables = self.committed_tables()?;
        tables
            .into_iter()
            .find(|table| table.name == name)
            .ok_or_else(|| {
                let message = format!("Table {} does not exist", pytext::repr_str(name));
                Error::new(Code::TableNotFound, message)
            })
    }

    fn active_parts(&self, table: &str) -> Result<Vec<PartEntry>> {
        let tables = self.tables.lock().unwrap();
        let found = tables.iter().find(|t| t.0.name == table);
        Ok(found.map_or_else(Vec::new, |t| {
            t.1.iter().map(|part| part.entry.clone()).collect()
        }))
    }
}
