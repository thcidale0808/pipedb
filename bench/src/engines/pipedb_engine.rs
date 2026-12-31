use std::path::Path;

use pipedb::core::database::Database;
use pipedb::error::Code;
use pipedb::pg::catalog::Session;
use pipedb::types::Row;

use super::{Answer, Engine, Result};
use crate::data::Table;

pub struct Pipedb(Database);

impl Pipedb {
    pub fn open(dir: &Path) -> Result<Self> {
        Ok(Self(Database::open(dir)?))
    }

    fn rows(&self, sql: &str) -> pipedb::error::Result<Vec<Row>> {
        self.0.execute(sql, &[], &Session::default())?.collect()
    }
}

impl Engine for Pipedb {
    /// From the manifest, as `SELECT version()` gives the Postgres version that pipedb speaks.
    fn version(&self) -> Result<String> {
        include_str!("../../../Cargo.toml")
            .lines()
            .find_map(|line| line.strip_prefix("version = "))
            .map(|version| version.trim_matches('"').to_owned())
            .ok_or_else(|| "pipedb's Cargo.toml has no version".into())
    }

    fn settings(&self) -> Result<String> {
        Ok(
            "fsync(2) of every file before an insert returns (fixed); Sort Key (ts, id); \
            no merges, which only `pipedb serve` runs"
                .into(),
        )
    }

    fn create(&mut self, table: &Table) -> Result<()> {
        let columns: Vec<_> = table
            .columns
            .iter()
            .map(|(name, kind)| (name.to_string(), kind.name().to_owned()))
            .collect();
        self.0
            .create_table(table.name, &columns, &Table::KEY.map(String::from))?;
        Ok(())
    }

    fn insert(&mut self, table: &Table, rows: &[Row]) -> Result<()> {
        let columns: Vec<_> = table
            .columns
            .iter()
            .map(|(name, _)| name.to_string())
            .collect();
        self.0.insert_from_statement(table.name, &columns, rows)?;
        Ok(())
    }

    fn query(&mut self, sql: &str) -> Result<Answer> {
        match self.rows(sql) {
            Ok(rows) => Ok(Answer::Rows(rows)),
            Err(error) if error.code == Code::SqlUnsupported => {
                Ok(Answer::Unsupported(error.message))
            }
            Err(error) => Err(error.into()),
        }
    }
}
