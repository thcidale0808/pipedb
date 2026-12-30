//! Runs SQL statements against a Database, and describes them for the wire server.

use std::path::Path;
use std::sync::Arc;

use crate::core::database::{Catalog, Database};
use crate::core::stream::StreamDef;
use crate::error::{Code, Error, Result};
use crate::pg::catalog::{Session, Settings, VirtualTable};
use crate::sql::ast::{Expr, Literal, Select, Statement, StreamSource};
use crate::sql::binding::{Binder, ParamTypes, beyond_int64};
use crate::sql::executor::{DiskParts, Executor, Guard, Guarded, PartReader};
use crate::sql::explain::{self, Explainer};
use crate::sql::parser::Parser;
use crate::sql::planner::Planner;
use crate::types::{ColumnType, Input, Row, Value};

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
    /// Save a Stream. One that is already saved is an error, unless `may_exist`.
    fn create_stream(&self, stream: &StreamDef, may_exist: bool) -> Result<()>;
    /// Insert rows, each an `Input::List`, as one Part.
    fn insert(&self, table: &str, columns: &[String], rows: &[Input]) -> Result<u64>;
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
        DiskParts(Path::to_path_buf(self.data_dir()), self.hooks())
    }

    fn create_table(
        &self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
    ) -> Result<u64> {
        Database::create_table(self, name, columns, sort_key)
    }

    fn create_stream(&self, stream: &StreamDef, may_exist: bool) -> Result<()> {
        if may_exist {
            self.ensure_stream(stream)
        } else {
            Database::create_stream(self, stream)
        }
    }

    fn insert(&self, table: &str, columns: &[String], rows: &[Input]) -> Result<u64> {
        self.insert_inputs(table, columns, rows)
    }
}

/// Runs and describes SQL statements against a Database.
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
                Ok(done("CREATE TABLE"))
            }
            Statement::CreateStream {
                name,
                table,
                schema,
                source,
            } => {
                Self::reject_virtual_stream(schema.as_deref(), &table, &source, start)?;
                let (stream, may_exist) = match source {
                    StreamSource::Broker {
                        name: source,
                        engine,
                        options,
                    } => {
                        let stream =
                            StreamDef::from_statement(&name, &table, &source, &engine, &options)?;
                        (stream, false)
                    }
                    StreamSource::Table {
                        name: source,
                        if_not_exists,
                        ..
                    } => (StreamDef::from_table(&name, &table, &source), if_not_exists),
                };
                self.0.create_stream(&stream, may_exist)?;
                Ok(done("CREATE STREAM"))
            }
            Statement::Insert {
                table,
                columns,
                rows,
                schema,
            } => {
                VirtualTable::reject_write("INSERT", schema.as_deref(), &table, start)?;
                // Without the Table, the INSERT itself reports what is wrong.
                let types = self
                    .0
                    .with_catalog(|catalog| catalog.table(&table))
                    .map(|def| Self::column_types(&def.columns, &columns))
                    .unwrap_or_default();
                let rows = Self::inputs(rows, &types)?;
                self.0.insert(&table, &columns, &rows)?;
                // Postgres's tag is `INSERT oid rows`, and its oid is always 0 since 12.
                Ok(done(&format!("INSERT 0 {}", rows.len())))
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
            Statement::Set { .. } | Statement::SetTransaction { .. } => Ok(done("SET")),
            Statement::Begin(_) => Ok(done("BEGIN")),
            Statement::Commit => Ok(done("COMMIT")),
            Statement::Rollback => Ok(done("ROLLBACK")),
            // Prepared statements belong to a Server connection, which drops them itself.
            Statement::Deallocate(None) => Ok(done("DEALLOCATE ALL")),
            Statement::Deallocate(Some(_)) => Ok(done("DEALLOCATE")),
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
            Statement::CreateStream {
                table,
                schema,
                source,
                ..
            } => {
                Self::reject_virtual_stream(schema.as_deref(), table, source, start)?;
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

    /// Fail if a Stream would fill or read a virtual table.
    fn reject_virtual_stream(
        schema: Option<&str>,
        table: &str,
        source: &StreamSource,
        start: usize,
    ) -> Result<()> {
        VirtualTable::reject_write("CREATE STREAM", schema, table, start)?;
        match source {
            StreamSource::Table { name, schema, .. } => {
                VirtualTable::reject_write("CREATE STREAM", schema.as_deref(), name, start)
            }
            StreamSource::Broker { .. } => Ok(()),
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

    /// The type of each column that an INSERT names, or of all of them if it names none.
    fn column_types(table: &[(String, ColumnType)], named: &[String]) -> Vec<Option<ColumnType>> {
        let find = |name: &str| table.iter().find(|(column, _)| column == name).map(|c| c.1);
        if named.is_empty() {
            return table.iter().map(|(_, ty)| Some(*ty)).collect();
        }
        named.iter().map(|name| find(name)).collect()
    }

    /// The bound values of an INSERT, which may be ints beyond int64.
    fn inputs(rows: Vec<Vec<Expr>>, types: &[Option<ColumnType>]) -> Result<Vec<Input>> {
        let input = |(index, expr): (usize, Expr)| match expr {
            // Python makes a whole float an int where the column needs one.
            Expr::Literal(Literal::Float(value))
                if types.get(index) == Some(&Some(ColumnType::Int)) =>
            {
                Ok(beyond_int64(value).map_or(Input::Float(value), Input::BigInt))
            }
            Expr::Literal(Literal::Int(value)) => Ok(Input::Int(value)),
            Expr::Literal(Literal::BigInt(digits)) => Ok(Input::BigInt(digits)),
            Expr::Literal(Literal::Float(value)) => Ok(Input::Float(value)),
            Expr::Literal(Literal::Str(value)) => Ok(Input::Str(value)),
            Expr::Literal(Literal::Bool(value)) => Ok(Input::Bool(value)),
            _ => Err(Error::new(Code::Internal, "an INSERT value was not bound")),
        };
        let row = |row: Vec<Expr>| {
            Ok(Input::List(
                row.into_iter()
                    .enumerate()
                    .map(input)
                    .collect::<Result<_>>()?,
            ))
        };
        rows.into_iter().map(row).collect()
    }
}

/// A result with its rows already computed.
fn finished(tag: &str, columns: Columns, rows: Vec<Row>, guard: Guard) -> QueryResult {
    let rows = Box::new(rows.into_iter().map(Ok));
    QueryResult::new(Some(tag.into()), columns, Guarded::rows(rows, guard))
}

/// The result of a statement that returns no rows. It stays readable after the Database closes,
/// as the statement has already run.
fn done(tag: &str) -> QueryResult {
    QueryResult::new(Some(tag.into()), Vec::new(), Box::new(std::iter::empty()))
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "merge_workload_tests.rs"]
mod merge_workload;
