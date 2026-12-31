use std::path::Path;

use duckdb::types::{ToSqlOutput, ValueRef};
use duckdb::{Connection, ToSql, appender_params_from_iter, params_from_iter};
use pipedb::types::{Row, Value};

use super::ddl::Ddl;
use super::{Answer, Engine, Result};
use crate::data::Table;

pub struct DuckDb(Connection);

struct Param<'a>(&'a Value);

impl ToSql for Param<'_> {
    fn to_sql(&self) -> duckdb::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(match self.0 {
            Value::Null => ValueRef::Null,
            Value::Int(number) => ValueRef::BigInt(*number),
            Value::Float(number) => ValueRef::Double(*number),
            Value::Str(text) => ValueRef::Text(text.as_bytes()),
            Value::Bool(flag) => ValueRef::Boolean(*flag),
        }))
    }
}

impl DuckDb {
    pub fn open(dir: &Path) -> Result<Self> {
        let connection = Connection::open(dir.join("bench.duckdb"))?;
        Ok(Self(connection))
    }

    fn text(&self, sql: &str) -> Result<String> {
        Ok(self.0.query_row(sql, [], |row| row.get(0))?)
    }

    fn setting(&self, name: &str) -> Result<String> {
        self.text(&format!("SELECT current_setting('{name}')::VARCHAR"))
    }
}

impl Engine for DuckDb {
    fn version(&self) -> Result<String> {
        self.text("SELECT version()")
    }

    fn settings(&self) -> Result<String> {
        Ok(format!(
            "write-ahead log, fsync_mode={}, threads={}, memory_limit={}; no index, as none is \
             needed to read rows in the order they came",
            self.setting("fsync_mode")?,
            self.setting("threads")?,
            self.setting("memory_limit")?,
        ))
    }

    fn create(&mut self, table: &Table) -> Result<()> {
        self.0.execute_batch(&format!(
            "CREATE TABLE {} ({})",
            table.name,
            Ddl::columns(table)
        ))?;
        Ok(())
    }

    fn insert(&mut self, table: &Table, rows: &[Row]) -> Result<()> {
        // In a transaction, because an appender on its own commits whenever its buffer is full.
        let transaction = self.0.transaction()?;
        {
            let mut appender = transaction.appender(table.name)?;
            for row in rows {
                appender.append_row(appender_params_from_iter(row.iter().map(Param)))?;
            }
            appender.flush()?;
        }
        transaction.commit()?;
        Ok(())
    }

    fn insert_one(&mut self, table: &Table, row: &Row) -> Result<()> {
        self.0
            .prepare_cached(&Ddl::insert(table))?
            .execute(params_from_iter(row.iter().map(Param)))?;
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        Ok(self.0.execute_batch("CHECKPOINT")?)
    }

    fn query(&mut self, sql: &str) -> Result<Answer> {
        let mut statement = self.0.prepare(sql)?;
        let mut rows = statement.query([])?;
        let mut answer = Vec::new();
        while let Some(row) = rows.next()? {
            let values = (0..row.as_ref().column_count()).map(|index| {
                Ok(match row.get_ref(index)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Boolean(flag) => Value::Bool(flag),
                    ValueRef::BigInt(number) => Value::Int(number),
                    // The type of `sum` over integers.
                    ValueRef::HugeInt(number) => Value::Int(number.try_into()?),
                    ValueRef::Double(number) => Value::Float(number),
                    text => Value::Str(text.as_str()?.to_owned()),
                })
            });
            answer.push(values.collect::<Result<Row>>()?);
        }
        Ok(Answer::Rows(answer))
    }
}
