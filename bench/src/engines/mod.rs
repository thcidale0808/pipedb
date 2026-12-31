//! What the benchmark asks of a database, and the three that answer.

use std::error::Error;
use std::path::Path;

use pipedb::types::Row;

use crate::data::Table;

#[cfg(any(feature = "sqlite", feature = "duckdb"))]
mod ddl;
#[cfg(feature = "duckdb")]
mod duckdb;
mod pipedb_engine;
#[cfg(feature = "sqlite")]
mod sqlite;

pub type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub enum Answer {
    Rows(Vec<Row>),
    /// The engine knows that it cannot run the query. Any other failure is an error.
    Unsupported(String),
}

/// An open database in a directory of its own.
pub trait Engine {
    fn version(&self) -> Result<String>;

    /// How commits reach the disk and what else affects timings, read back from the engine where
    /// it can tell.
    fn settings(&self) -> Result<String>;

    fn create(&mut self, table: &Table) -> Result<()>;

    /// Insert rows the fastest way the engine has, as one durable commit.
    fn insert(&mut self, table: &Table, rows: &[Row]) -> Result<()>;

    /// Insert one row as a durable commit of its own.
    fn insert_one(&mut self, table: &Table, row: &Row) -> Result<()> {
        self.insert(table, std::slice::from_ref(row))
    }

    /// Move what is in a write-ahead log to where it stays, so that disk sizes are comparable.
    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }

    fn query(&mut self, sql: &str) -> Result<Answer>;
}

type Open = Box<dyn Fn(&Path) -> Result<Box<dyn Engine>>>;

pub struct Candidate {
    pub name: &'static str,
    /// Opens a database in an empty directory, or says why the engine is missing.
    pub open: std::result::Result<Open, String>,
}

impl Candidate {
    pub fn all() -> Vec<Self> {
        vec![
            Self::new("pipedb", |dir| {
                Ok(Box::new(pipedb_engine::Pipedb::open(dir)?))
            }),
            #[cfg(feature = "sqlite")]
            Self::new("SQLite", |dir| Ok(Box::new(sqlite::Sqlite::open(dir)?))),
            #[cfg(not(feature = "sqlite"))]
            Self::not_built("SQLite", "sqlite"),
            #[cfg(feature = "duckdb")]
            Self::new("DuckDB", |dir| Ok(Box::new(duckdb::DuckDb::open(dir)?))),
            #[cfg(not(feature = "duckdb"))]
            Self::not_built("DuckDB", "duckdb"),
        ]
    }

    pub fn new(
        name: &'static str,
        open: impl Fn(&Path) -> Result<Box<dyn Engine>> + 'static,
    ) -> Self {
        Self {
            name,
            open: Ok(Box::new(open)),
        }
    }

    #[cfg(any(test, not(all(feature = "sqlite", feature = "duckdb"))))]
    pub fn not_built(name: &'static str, feature: &str) -> Self {
        Self {
            name,
            open: Err(format!("built without the `{feature}` feature")),
        }
    }
}
