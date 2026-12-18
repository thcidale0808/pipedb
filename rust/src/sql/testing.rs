//! An in-memory `Catalog` and Database for tests.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use crate::core::database::{Catalog, PartEntry, PartStats, TableDef};
use crate::core::scan::OnRead;
use crate::error::{Code, Error, Result};
use crate::pg::catalog::Session;
use crate::sql::ast::Literal;
use crate::sql::engine::{Backend, Engine, QueryResult, Rows, check_value};
use crate::sql::executor::{Guard, PartReader};
use crate::sql::pytext;
use crate::types::{ColumnType, Row, Value};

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

/// An in-memory Database: the Catalog, lazy Part reads and closing.
#[derive(Default)]
pub(crate) struct MemoryDb {
    pub catalog: Arc<MemoryCatalog>,
    pub closed: Arc<AtomicBool>,
    /// The ID of each Part read, in order.
    pub reads: Arc<Mutex<Vec<String>>>,
}

impl MemoryDb {
    pub(crate) fn close(&self) {
        self.closed.store(true, Relaxed);
    }

    pub(crate) fn run(&self, sql: &str) -> Result<QueryResult> {
        self.run_with(sql, &[])
    }

    pub(crate) fn run_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        Engine(self).execute(sql, params, &Session::default())
    }
}

impl Backend for MemoryDb {
    type Reader = MemoryReader;

    fn guard(&self) -> Guard {
        let closed = self.closed.clone();
        Arc::new(move || {
            if closed.load(Relaxed) {
                return Err(Error::new(Code::Locked, "Database is closed: memory"));
            }
            Ok(())
        })
    }

    fn with_catalog<R>(&self, f: impl FnOnce(&dyn Catalog) -> Result<R>) -> Result<R> {
        self.guard()()?;
        f(&*self.catalog)
    }

    fn reader(&self) -> MemoryReader {
        MemoryReader {
            catalog: self.catalog.clone(),
            reads: self.reads.clone(),
        }
    }

    fn create_table(
        &self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
    ) -> Result<u64> {
        if self.catalog.table(name).is_ok() {
            let message = format!("Table {} already exists", pytext::repr_str(name));
            return Err(Error::new(Code::TableExists, message));
        }
        let invalid = |what: &str, name: &str| {
            let message = format!("{what} {}", pytext::repr_str(name));
            Err(Error::new(Code::SchemaInvalid, message))
        };
        let mut seen = std::collections::HashSet::new();
        for (column, _) in columns {
            if !seen.insert(column) {
                return invalid("Duplicate column", column);
            }
        }
        let mut keys = std::collections::HashSet::new();
        for key in sort_key {
            if !seen.contains(key) {
                return invalid("Unknown Sort Key column", key);
            }
            if !keys.insert(key) {
                return invalid("Duplicate Sort Key column", key);
            }
        }
        let column_type = |name: &str| match name {
            "int" => ColumnType::Int,
            "float" => ColumnType::Float,
            "bool" => ColumnType::Bool,
            _ => ColumnType::Str,
        };
        let columns: Vec<_> = columns
            .iter()
            .map(|(name, t)| (name.as_str(), column_type(t)))
            .collect();
        let sort_key: Vec<_> = sort_key.iter().map(String::as_str).collect();
        Ok(self.catalog.add_table(name, &columns, &sort_key))
    }

    fn insert(&self, table: &str, columns: &[String], rows: &[Vec<Value>]) -> Result<u64> {
        let def = self.catalog.table(table)?;
        let position = |name: &String| columns.iter().position(|column| column == name);
        let order: Option<Vec<usize>> =
            def.columns.iter().map(|(name, _)| position(name)).collect();
        let Some(order) = order.filter(|order| order.len() == columns.len()) else {
            let message = "Insert columns must match the Table columns without duplicates";
            return Err(Error::new(Code::SchemaInvalid, message));
        };
        for row in rows {
            for (&from, (_, column_type)) in order.iter().zip(&def.columns) {
                if let Some(value) = Option::<Literal>::from(&row[from]) {
                    check_value(&value, *column_type)?;
                }
            }
        }
        let rows = rows.iter().map(|row| {
            let value = |(&from, (_, column_type)): (&usize, &(String, ColumnType))| match (
                &row[from],
                column_type,
            ) {
                (Value::Int(value), ColumnType::Float) => Value::Float(*value as f64),
                (value, _) => value.clone(),
            };
            order.iter().zip(&def.columns).map(value).collect()
        });
        self.catalog.add_part(table, rows.collect());
        Ok(0)
    }
}

pub(crate) struct MemoryReader {
    catalog: Arc<MemoryCatalog>,
    reads: Arc<Mutex<Vec<String>>>,
}

impl PartReader for MemoryReader {
    /// Merges as `SnapshotScan` does: a Part stays unread until its smallest key is due. Each
    /// Part read reports 8 bytes per row.
    fn read(
        &self,
        table: &TableDef,
        parts: Vec<PartEntry>,
        columns: &[String],
        mut on_read: Option<OnRead>,
    ) -> Result<Rows> {
        let position = |name: &String| table.columns.iter().position(|c| c.0 == *name).unwrap();
        let key: Vec<usize> = table.sort_key.iter().map(position).collect();
        let output: Vec<usize> = columns.iter().map(position).collect();
        let (catalog, reads) = (self.catalog.clone(), self.reads.clone());
        let values = move |row: &Row, at: &[usize]| at.iter().map(|&i| row[i].clone()).collect();
        // Each Part with its place in the Snapshot, which orders rows with equal keys.
        let mut unread: Vec<(usize, PartEntry)> = parts.into_iter().enumerate().collect();
        let smallest = |part: &PartEntry| part.stats.as_ref().map(|stats| stats.min.clone());
        unread.sort_by(|a, b| match (smallest(&a.1), smallest(&b.1)) {
            (Some(a), Some(b)) => compare_rows(&a, &b),
            (a, b) => a.is_some().cmp(&b.is_some()),
        });
        let mut heads: Vec<(Row, usize, std::collections::VecDeque<Row>)> = Vec::new();
        Ok(Box::new(std::iter::from_fn(move || {
            loop {
                let next = (0..heads.len()).min_by(|&a, &b| {
                    compare_rows(&heads[a].0, &heads[b].0).then(heads[a].1.cmp(&heads[b].1))
                });
                let due =
                    unread
                        .first()
                        .is_some_and(|(index, part)| match (next, smallest(part)) {
                            (Some(at), Some(min)) => compare_rows(&min, &heads[at].0)
                                .then(index.cmp(&heads[at].1))
                                .is_lt(),
                            _ => true,
                        });
                if due {
                    let (index, part) = unread.remove(0);
                    let tables = catalog.tables.lock().unwrap();
                    let all = tables.iter().flat_map(|t| &t.1);
                    let found = all.into_iter().find(|p| p.entry.part_id == part.part_id);
                    let rows: std::collections::VecDeque<Row> = found.unwrap().rows.clone().into();
                    reads.lock().unwrap().push(part.part_id.clone());
                    if let Some(on_read) = &mut on_read {
                        on_read(8 * part.row_count);
                    }
                    heads.push((values(&rows[0], &key), index, rows));
                    continue;
                }
                let at = next?;
                let row = heads[at].2.pop_front().unwrap();
                match heads[at].2.front() {
                    Some(following) => heads[at].0 = values(following, &key),
                    None => {
                        heads.swap_remove(at);
                    }
                }
                return Some(Ok(values(&row, &output)));
            }
        })))
    }
}
