//! Answers for the queries DBeaver and psql send that the SQL engine cannot run.
//!
//! The server calls these instead of the Database. DBeaver joins Postgres catalog tables to fill
//! its navigator, and psql does so for commands such as `\d`. pipedb has no joins, so each of
//! those queries that matters has a `Rule`: a pattern that recognises its text, and the rows to
//! answer with, built from the virtual tables.
//!
//! A catalog query that has no Rule, and that the engine cannot run, returns no rows. DBeaver then
//! shows that kind of object as empty, where an error would stop it from loading the Table at all.

mod answers;
mod grid;
mod pattern;
mod rules;
mod text;
mod unknown;

use std::io::Write;

use crate::core::database::Database;
use crate::error::{Code, Error, Result};
use crate::pg::catalog::Session;
use crate::sql::engine::{Columns, Description, QueryResult, Rows};
use crate::types::{ColumnType, Value};

use answers::{Captures, ClientCatalog};
use grid::GridQuery;
use rules::Rule;
use unknown::UnknownQuery;

/// The name of the Rule that answers `sql`, if there is one.
pub fn find_rule(sql: &str) -> Option<&'static str> {
    Rule::find(sql).map(|(rule, _)| rule.name)
}

/// Run `sql` like `Database::execute`, but also answer the queries described above.
pub fn execute(
    db: &Database,
    sql: &str,
    params: &[Value],
    session: &Session,
) -> Result<QueryResult> {
    if let Some((rule, captures)) = Rule::find(sql) {
        return answer(db, rule, &captures, params, session);
    }
    let grid = GridQuery::rewrite(sql)?;
    let result = match db.execute(&grid.sql, params, session) {
        Ok(result) => result,
        Err(error) if unanswered(&error) => {
            let unknown = UnknownQuery::new(db, sql)?;
            if !unknown.reads_catalog()? {
                return Err(error);
            }
            let columns = unknown.describe()?.columns;
            // A closed stderr must not fail the query.
            let _ = writeln!(
                std::io::stderr(),
                "No answer for a catalog query, returning no rows ({error}): {sql}"
            );
            return Ok(buffered(columns, Vec::new()));
        }
        Err(error) => return Err(error),
    };
    if grid.offset == 0 {
        return Ok(result);
    }
    let columns = result.columns.clone();
    let offset = u64::try_from(grid.offset).unwrap_or(u64::MAX);
    Ok(QueryResult::new(None, columns, skip(result, offset)))
}

/// Describe `sql` like `Database::describe`, for the same statements as `execute`.
pub fn describe(db: &Database, sql: &str) -> Result<Description> {
    if let Some((rule, _)) = Rule::find(sql) {
        return Ok(Description {
            param_types: rule.params.to_vec(),
            columns: rule.columns(db)?,
        });
    }
    let grid = GridQuery::rewrite(sql)?;
    match db.describe(&grid.sql) {
        Err(error) if unanswered(&error) => {
            let unknown = UnknownQuery::new(db, sql)?;
            if !unknown.reads_catalog()? {
                return Err(error);
            }
            unknown.describe()
        }
        described => described,
    }
}

/// Whether the engine rejected a query's syntax, its table or its columns.
fn unanswered(error: &Error) -> bool {
    matches!(
        error.code,
        Code::SqlSyntax | Code::SqlUnsupported | Code::TableNotFound | Code::SchemaInvalid
    )
}

fn buffered(columns: Columns, rows: Vec<Vec<Value>>) -> QueryResult {
    QueryResult::new(None, columns, Box::new(rows.into_iter().map(Ok)))
}

/// Leave out the first `offset` rows, but not a failure among them.
fn skip(mut result: QueryResult, mut offset: u64) -> Rows {
    Box::new(std::iter::from_fn(move || {
        while offset > 0 {
            match result.next()? {
                Ok(_) => offset -= 1,
                Err(error) => return Some(Err(error)),
            }
        }
        result.next()
    }))
}

fn answer(
    db: &Database,
    rule: &Rule,
    captures: &Captures,
    params: &[Value],
    session: &Session,
) -> Result<QueryResult> {
    if params.len() != rule.params.len() {
        let message = format!(
            "Statement takes {} parameters, got {}",
            rule.params.len(),
            params.len()
        );
        return Err(Error::new(Code::ParamCount, message));
    }
    for (value, expected) in params.iter().zip(rule.params) {
        validate(value, *expected)?;
    }
    let columns = rule.columns(db)?;
    let catalog = ClientCatalog { db, session };
    let rows = rule.answer.rows(&catalog, params, captures)?;
    let rows = rows
        .iter()
        .map(|row| {
            columns
                .iter()
                .map(|(name, _)| row.get(name).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    Ok(buffered(columns, rows))
}

/// A Rule's parameters are all integers or strings.
fn validate(value: &Value, expected: ColumnType) -> Result<()> {
    let found = match value {
        Value::Int(_) if expected == ColumnType::Int => return Ok(()),
        Value::Str(_) if expected == ColumnType::Str => return Ok(()),
        Value::Null => "NoneType",
        Value::Int(_) => "int",
        Value::Float(_) => "float",
        Value::Str(_) => "str",
        Value::Bool(_) => "bool",
    };
    let expected = match expected {
        ColumnType::Int => "int",
        ColumnType::Float => "float",
        ColumnType::Str => "str",
        ColumnType::Bool => "bool",
    };
    let message = format!("Expected {expected}, got {found}");
    Err(Error::new(Code::ValueInvalid, message))
}

#[cfg(test)]
mod tests;
