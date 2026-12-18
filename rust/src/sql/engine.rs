//! Runs SQL statements against a Database, and describes them for the wire server.

use std::path::Path;
use std::sync::Arc;

use crate::core::database::{Catalog, Database};
use crate::error::{Code, Error, Result};
use crate::pg::catalog::{Session, Settings, VirtualTable};
use crate::sql::ast::{Expr, Literal, Select, Statement};
use crate::sql::binding::{Binder, ParamTypes};
use crate::sql::executor::{DiskParts, Executor, Guard, Guarded, PartReader};
use crate::sql::explain::{self, Explainer};
use crate::sql::parser::Parser;
use crate::sql::planner::{Planner, type_name};
use crate::types::{ColumnType, Row, Value};

pub type Columns = Vec<(String, ColumnType)>;
pub type Rows = Box<dyn Iterator<Item = Result<Row>> + Send>;

/// The result of one statement. After a failed row, every later read fails the same way.
pub struct QueryResult {
    pub columns: Columns,
    tag: Option<String>,
    rows: Rows,
    count: usize,
    error: Option<Error>,
}

impl QueryResult {
    /// A `None` tag becomes `SELECT n` once the last row has been read.
    pub fn new(tag: Option<String>, columns: Columns, rows: Rows) -> Self {
        Self {
            columns,
            tag,
            rows,
            count: 0,
            error: None,
        }
    }

    pub fn tag(&self) -> Option<&str> {
        self.tag.as_deref()
    }
}

impl Iterator for QueryResult {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = &self.error {
            return Some(Err(error.clone()));
        }
        match self.rows.next() {
            Some(Ok(row)) => {
                self.count += 1;
                Some(Ok(row))
            }
            Some(Err(error)) => {
                self.error = Some(error.clone());
                Some(Err(error))
            }
            None => {
                let count = self.count;
                self.tag.get_or_insert_with(|| format!("SELECT {count}"));
                None
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Description {
    pub param_types: Vec<ColumnType>,
    pub columns: Columns,
}

impl Database {
    /// Run one SQL statement and return its result; a SELECT reads its rows lazily.
    pub fn execute(&self, sql: &str, params: &[Value], session: &Session) -> Result<QueryResult> {
        Engine(self).execute(sql, params, session)
    }

    /// The parameter types and output columns of one SQL statement.
    pub fn describe(&self, sql: &str) -> Result<Description> {
        Engine(self).describe(sql)
    }
}

/// What the engine needs from a Database. Tests supply their own.
pub(crate) trait Backend {
    type Reader: PartReader;

    fn guard(&self) -> Guard;
    /// Run `f` under the operation lock, failing if the Database is closed.
    fn with_catalog<R>(&self, f: impl FnOnce(&dyn Catalog) -> Result<R>) -> Result<R>;
    fn reader(&self) -> Self::Reader;
    fn create_table(
        &self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
    ) -> Result<u64>;
    fn insert(&self, table: &str, columns: &[String], rows: &[Vec<Value>]) -> Result<u64>;
}

impl Backend for Database {
    type Reader = DiskParts;

    fn guard(&self) -> Guard {
        let guard = self.open_guard();
        Arc::new(move || guard.check())
    }

    fn with_catalog<R>(&self, f: impl FnOnce(&dyn Catalog) -> Result<R>) -> Result<R> {
        Database::with_catalog(self, f)
    }

    fn reader(&self) -> DiskParts {
        DiskParts(Path::to_path_buf(self.data_dir()))
    }

    fn create_table(
        &self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
    ) -> Result<u64> {
        Database::create_table(self, name, columns, sort_key)
    }

    fn insert(&self, table: &str, columns: &[String], rows: &[Vec<Value>]) -> Result<u64> {
        self.insert_from_statement(table, columns, rows)
    }
}

/// Runs SQL statements against a Database, as `Database.execute` and `describe` in Python.
pub(crate) struct Engine<'a, B: Backend>(pub &'a B);

impl<B: Backend> Engine<'_, B> {
    pub(crate) fn execute(
        &self,
        sql: &str,
        params: &[Value],
        session: &Session,
    ) -> Result<QueryResult> {
        let guard = self.0.guard();
        guard()?;
        let mut parser = Parser::new(sql)?;
        let start = parser.position();
        // Binding needs only the statement, not the Catalog. Doing it before planning lets the
        // planner check the type of a parameter exactly as it checks a constant.
        let statement = parser.parse_statement()?;
        let statement = Binder::new(params, session).bind(statement)?;
        match statement {
            Statement::Select(select) => {
                let tree = self
                    .0
                    .with_catalog(|c| Planner::plan(&select, c, session))?;
                // Check for a closed Database on every scanned row, so that a Sort or Filter
                // stops reading, and on every result row, because a Sort yields rows read
                // earlier.
                let reader = self.0.reader();
                let rows = Executor::new(&reader, guard.clone()).run(&tree)?;
                Ok(QueryResult::new(
                    None,
                    tree.row_columns(),
                    Guarded::rows(rows, guard),
                ))
            }
            Statement::Explain { query, analyze } => {
                let explainer = self
                    .0
                    .with_catalog(|c| Explainer::new(&query, c, session))?;
                let lines = if analyze {
                    explainer.analyze(&self.0.reader(), guard.clone())?
                } else {
                    explainer.explain()
                };
                let rows = lines
                    .into_iter()
                    .map(|line| vec![Value::Str(line)])
                    .collect();
                let columns = vec![(explain::COLUMN.0.into(), explain::COLUMN.1)];
                Ok(finished("EXPLAIN", columns, rows, guard))
            }
            Statement::SelectFunctions(names) => {
                let row = names
                    .iter()
                    .map(|name| Value::Str(session.call(name)))
                    .collect();
                let columns = names
                    .into_iter()
                    .map(|name| (name, ColumnType::Str))
                    .collect();
                let rows = Box::new(std::iter::once(Ok(row)));
                Ok(QueryResult::new(None, columns, Guarded::rows(rows, guard)))
            }
            Statement::CreateTable {
                table,
                columns,
                sort_key,
                schema,
            } => {
                VirtualTable::reject_write("CREATE TABLE", schema.as_deref(), &table, start)?;
                self.0.create_table(&table, &columns, &sort_key)?;
                Ok(done("CREATE TABLE", guard))
            }
            Statement::Insert {
                table,
                columns,
                rows,
                schema,
            } => {
                VirtualTable::reject_write("INSERT", schema.as_deref(), &table, start)?;
                let rows = self.values(&table, &columns, &rows)?;
                self.0.insert(&table, &columns, &rows)?;
                // Postgres's tag is `INSERT oid rows`, and its oid is always 0 since 12.
                Ok(done(&format!("INSERT 0 {}", rows.len()), guard))
            }
            Statement::Show(name) => {
                let Some((spelling, value)) = Settings::find(&name, session) else {
                    let message = format!("SHOW {name} is not supported");
                    return Err(crate::sql::lexer::unsupported_error(message, start));
                };
                let columns = vec![(spelling.into(), ColumnType::Str)];
                Ok(finished(
                    "SHOW",
                    columns,
                    vec![vec![Value::Str(value)]],
                    guard,
                ))
            }
            Statement::Set { .. } | Statement::SetTransaction { .. } => Ok(done("SET", guard)),
            Statement::Begin(_) => Ok(done("BEGIN", guard)),
            Statement::Commit => Ok(done("COMMIT", guard)),
            Statement::Rollback => Ok(done("ROLLBACK", guard)),
            // Prepared statements belong to a Server connection, which drops them itself.
            Statement::Deallocate(None) => Ok(done("DEALLOCATE ALL", guard)),
            Statement::Deallocate(Some(_)) => Ok(done("DEALLOCATE", guard)),
        }
    }

    pub(crate) fn describe(&self, sql: &str) -> Result<Description> {
        self.0.guard()()?;
        let mut parser = Parser::new(sql)?;
        let start = parser.position();
        let statement = parser.parse_statement()?;
        match &statement {
            Statement::Select(select) => self.describe_select(select, &statement),
            Statement::Explain { query, .. } => {
                let described = self.describe_select(query, &statement)?;
                let columns = vec![(explain::COLUMN.0.into(), explain::COLUMN.1)];
                Ok(Description {
                    param_types: described.param_types,
                    columns,
                })
            }
            Statement::Insert { table, schema, .. } => {
                VirtualTable::reject_write("INSERT", schema.as_deref(), table, start)?;
                let table = self.0.with_catalog(|catalog| catalog.table(table))?;
                let param_types = ParamTypes::new(&table.columns).infer(&statement);
                Ok(Description {
                    param_types,
                    columns: Vec::new(),
                })
            }
            Statement::CreateTable { table, schema, .. } => {
                VirtualTable::reject_write("CREATE TABLE", schema.as_deref(), table, start)?;
                Ok(Description::default())
            }
            // These take no parameters, read no Part and change nothing, so just run them.
            _ => {
                let columns = self.execute(sql, &[], &Session::default())?.columns;
                Ok(Description {
                    param_types: Vec::new(),
                    columns,
                })
            }
        }
    }

    fn describe_select(&self, select: &Select, statement: &Statement) -> Result<Description> {
        let session = Session::default();
        let tree = self
            .0
            .with_catalog(|c| Planner::plan(select, c, &session))?;
        // The leaf reads every column that the statement uses.
        let leaf = tree.operators().last().unwrap_or(&tree);
        let param_types = ParamTypes::new(&leaf.row_columns()).infer(statement);
        Ok(Description {
            param_types,
            columns: tree.row_columns(),
        })
    }

    /// The bound values of an INSERT. An int beyond int64 has no `Value`, so for a statement
    /// with one, the values are checked here in the order the insert would check them.
    fn values(
        &self,
        table: &str,
        columns: &[String],
        rows: &[Vec<Expr>],
    ) -> Result<Vec<Vec<Value>>> {
        let mut values: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        let mut big = false;
        for row in rows {
            let value = |expr: &Expr| match expr {
                Expr::Literal(Literal::Int(value)) => Ok(Value::Int(*value)),
                Expr::Literal(Literal::Float(value)) => Ok(Value::Float(*value)),
                Expr::Literal(Literal::Str(value)) => Ok(Value::Str(value.clone())),
                Expr::Literal(Literal::Bool(value)) => Ok(Value::Bool(*value)),
                Expr::Literal(Literal::BigInt(text)) => {
                    big = true;
                    // Correctly rounded, as `float(int)`; infinite when it is too large.
                    Ok(Value::Float(text.parse().unwrap_or(f64::INFINITY)))
                }
                _ => Err(Error::new(Code::Internal, "an INSERT value was not bound")),
            };
            values.push(row.iter().map(value).collect::<Result<_>>()?);
        }
        if big {
            self.check_values(table, columns, rows)?;
        }
        Ok(values)
    }

    fn check_values(&self, table: &str, columns: &[String], rows: &[Vec<Expr>]) -> Result<()> {
        let table = self.0.with_catalog(|catalog| catalog.table(table))?;
        let position = |name: &String| columns.iter().position(|column| column == name);
        let ordered: Option<Vec<_>> = table
            .columns
            .iter()
            .map(|(name, column_type)| Some((position(name)?, *column_type)))
            .collect();
        let Some(ordered) = ordered.filter(|ordered| ordered.len() == columns.len()) else {
            let message = "Insert columns must match the Table columns without duplicates";
            return Err(Error::new(Code::SchemaInvalid, message));
        };
        for row in rows {
            for &(index, column_type) in &ordered {
                if let Expr::Literal(value) = &row[index] {
                    check_value(value, column_type)?;
                }
            }
        }
        Ok(())
    }
}

/// Fail as `core.types.validate` would for a value from SQL text or a parameter.
pub(crate) fn check_value(value: &Literal, column_type: ColumnType) -> Result<()> {
    let invalid = |message: String| Err(Error::new(Code::ValueInvalid, message));
    let finite = |number: f64, message: &str| {
        if number.is_finite() {
            Ok(())
        } else {
            invalid(message.into())
        }
    };
    match (column_type, value) {
        (ColumnType::Int, Literal::Int(_))
        | (ColumnType::Str, Literal::Str(_))
        | (ColumnType::Bool, Literal::Bool(_))
        | (ColumnType::Float, Literal::Int(_)) => Ok(()),
        (ColumnType::Int, Literal::BigInt(_)) => {
            invalid("Integer is outside the int64 range".into())
        }
        (ColumnType::Float, Literal::BigInt(text)) => {
            let number = text.parse().unwrap_or(f64::INFINITY);
            finite(number, "Number is outside the float64 range")
        }
        (ColumnType::Float, Literal::Float(number)) => finite(*number, "Float must be finite"),
        _ => {
            let got = type_name(value.column_type());
            invalid(format!("Expected {}, got {got}", type_name(column_type)))
        }
    }
}

/// A result with its rows already computed.
fn finished(tag: &str, columns: Columns, rows: Vec<Row>, guard: Guard) -> QueryResult {
    let rows = Box::new(rows.into_iter().map(Ok));
    QueryResult::new(Some(tag.into()), columns, Guarded::rows(rows, guard))
}

/// The result of a statement that returns no rows.
fn done(tag: &str, guard: Guard) -> QueryResult {
    finished(tag, Vec::new(), Vec::new(), guard)
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
