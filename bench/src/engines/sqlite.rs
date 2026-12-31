use std::path::Path;

use pipedb::types::{Row, Value};
use rusqlite::types::{Assign, Null, ValueRef};
use rusqlite::{Connection, ToSql, params_from_iter};

use super::ddl::Ddl;
use super::{Answer, Engine, Result};
use crate::data::Table;

pub struct Sqlite(Connection);

struct Param<'a>(&'a Value);

impl ToSql for Param<'_> {
    fn to_sql(&self, target: Assign<'_>) -> rusqlite::Result<()> {
        match self.0 {
            Value::Null => Null.to_sql(target),
            Value::Int(number) => number.to_sql(target),
            Value::Float(number) => number.to_sql(target),
            Value::Str(text) => text.to_sql(target),
            Value::Bool(flag) => flag.to_sql(target),
        }
    }
}

impl Sqlite {
    pub fn open(dir: &Path) -> Result<Self> {
        let connection = Connection::open(dir.join("bench.sqlite"))?;
        // FULL syncs the log on every commit. WAL's more common NORMAL can lose the last commits.
        connection.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
        Ok(Self(connection))
    }

    fn pragma(&self, name: &str) -> Result<String> {
        Ok(self.0.pragma_query_value(None, name, |row| {
            Ok(match row.get_ref(0)? {
                ValueRef::Integer(number) => number.to_string(),
                other => other.as_str()?.to_owned(),
            })
        })?)
    }
}

impl Engine for Sqlite {
    fn version(&self) -> Result<String> {
        Ok(rusqlite::version().to_owned())
    }

    fn settings(&self) -> Result<String> {
        Ok(format!(
            "journal_mode={}, synchronous={} (2 is FULL), fullfsync={}, cache_size={}; \
             PRIMARY KEY (ts, id) WITHOUT ROWID",
            self.pragma("journal_mode")?,
            self.pragma("synchronous")?,
            self.pragma("fullfsync")?,
            self.pragma("cache_size")?,
        ))
    }

    fn create(&mut self, table: &Table) -> Result<()> {
        self.0.execute_batch(&format!(
            "CREATE TABLE {} ({}, PRIMARY KEY ({})) WITHOUT ROWID",
            table.name,
            Ddl::columns(table),
            Table::KEY.join(", "),
        ))?;
        Ok(())
    }

    fn insert(&mut self, table: &Table, rows: &[Row]) -> Result<()> {
        let transaction = self.0.transaction()?;
        {
            let mut statement = transaction.prepare_cached(&Ddl::insert(table))?;
            for row in rows {
                statement.execute(params_from_iter(row.iter().map(Param)))?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        let busy: i64 = self
            .0
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy != 0 {
            return Err("the checkpoint could not finish".into());
        }
        Ok(())
    }

    fn query(&mut self, sql: &str) -> Result<Answer> {
        let mut statement = self.0.prepare(sql)?;
        // SQLite stores a boolean as a number, so only the declared type tells them apart.
        let booleans: Vec<bool> = statement
            .columns()
            .map(|column| column.decl_type() == Some("BOOLEAN"))
            .collect();
        let mut rows = statement.query([])?;
        let mut answer = Vec::new();
        while let Some(row) = rows.next()? {
            let values = booleans.iter().enumerate().map(|(index, boolean)| {
                Ok(match row.get_ref(index)? {
                    ValueRef::Integer(number @ (0 | 1)) if *boolean => Value::Bool(number == 1),
                    ValueRef::Integer(number) => Value::Int(number),
                    ValueRef::Real(number) => Value::Float(number),
                    ValueRef::Null => Value::Null,
                    text => Value::Str(text.as_str()?.to_owned()),
                })
            });
            answer.push(values.collect::<Result<Row>>()?);
        }
        Ok(Answer::Rows(answer))
    }
}
