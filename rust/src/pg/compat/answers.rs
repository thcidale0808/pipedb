//! The rows of each Rule, built from the virtual tables and settings.

use std::collections::HashMap;
use std::sync::LazyLock;

use fancy_regex::Regex;

use crate::core::database::Database;
use crate::error::{Code, Error, Result};
use crate::pg::catalog::{Session, Settings};
use crate::pg::compat::pattern::Pattern;
use crate::pg::compat::text::repr;
use crate::types::Value;

/// One row by column name. A column that a row leaves out is NULL.
pub type Record = HashMap<String, Value>;
/// What the placeholders of a Rule matched.
pub type Captures = HashMap<&'static str, String>;

const OWNER_OID: i64 = 10;
const USER_SCHEMA: &str = "public";
/// The settings in the order Python's `Settings.VALUES` has them.
const SETTINGS: [&str; 20] = [
    "application_name",
    "client_encoding",
    "DateStyle",
    "default_transaction_isolation",
    "default_transaction_read_only",
    "extra_float_digits",
    "integer_datetimes",
    "IntervalStyle",
    "is_superuser",
    "max_identifier_length",
    "search_path",
    "server_encoding",
    "server_version",
    "server_version_num",
    "session_authorization",
    "standard_conforming_strings",
    "statement_timeout",
    "TimeZone",
    "transaction_isolation",
    "transaction_read_only",
];

/// How a Rule gets its rows.
#[derive(Debug, Clone, Copy)]
pub enum Answer {
    /// One query the engine can run, with the Rule's parameters.
    Query(&'static str),
    /// Every database, whatever the parameter.
    Databases,
    Settings,
    Keywords,
    Roles,
    /// The columns of the Tables that match a condition.
    ColumnsOf(&'static str),
    PsqlDatabases,
    PsqlSchemas,
    PsqlRoles,
    PsqlRelations,
    PsqlFind,
    PsqlTable,
    PsqlColumns,
}

/// The virtual tables and settings as one client connection sees them.
pub struct ClientCatalog<'a> {
    pub db: &'a Database,
    pub session: &'a Session,
}

fn record<const N: usize>(values: [(&str, Value); N]) -> Record {
    values
        .into_iter()
        .map(|(name, value)| (name.into(), value))
        .collect()
}

fn text(value: impl Into<String>) -> Value {
    Value::Str(value.into())
}

/// The string in a column, or `""`.
fn string<'a>(row: &'a Record, name: &str) -> &'a str {
    match row.get(name) {
        Some(Value::Str(value)) => value,
        _ => "",
    }
}

impl Answer {
    pub fn rows(
        self,
        catalog: &ClientCatalog,
        params: &[Value],
        captures: &Captures,
    ) -> Result<Vec<Record>> {
        let capture = |name| captures.get(name).map(String::as_str);
        match self {
            Answer::Query(sql) => catalog.read(sql, params),
            Answer::Databases => catalog.read("SELECT * FROM pg_database", &[]),
            Answer::Settings => catalog.settings(params.first()),
            Answer::Keywords => Ok(vec![record([("string_agg", text(""))])]),
            Answer::Roles => Ok(catalog.roles()),
            Answer::ColumnsOf(condition) => catalog.columns_of(condition, params),
            Answer::PsqlDatabases => catalog.psql_databases(capture("name")),
            Answer::PsqlSchemas => {
                catalog.psql_schemas(capture("user_only").is_some(), capture("name"))
            }
            Answer::PsqlRoles => catalog.psql_roles(capture("name")),
            Answer::PsqlRelations => {
                let kinds = capture("kinds").unwrap_or_default();
                catalog.psql_relations(kinds, capture("name"), capture("schema"))
            }
            Answer::PsqlFind => catalog.psql_find(capture("name"), capture("schema")),
            Answer::PsqlTable => catalog.psql_table(oid(capture("oid"))),
            Answer::PsqlColumns => catalog.psql_columns(oid(capture("oid"))),
        }
    }
}

/// A rule's pattern only captures up to ten digits.
fn oid(capture: Option<&str>) -> Value {
    Value::Int(capture.and_then(|oid| oid.parse().ok()).unwrap_or_default())
}

impl ClientCatalog<'_> {
    /// The rows of one query that the engine can run.
    fn read(&self, sql: &str, params: &[Value]) -> Result<Vec<Record>> {
        let result = self.db.execute(sql, params, self.session)?;
        let names: Vec<String> = result
            .columns
            .iter()
            .map(|(name, _)| name.clone())
            .collect();
        result
            .map(|row| Ok(names.iter().cloned().zip(row?).collect()))
            .collect()
    }

    /// The setting called `name`, or all of them.
    fn settings(&self, name: Option<&Value>) -> Result<Vec<Record>> {
        let names = match name {
            Some(Value::Str(name)) => vec![name.as_str()],
            _ => SETTINGS.to_vec(),
        };
        Ok(names
            .into_iter()
            .filter_map(|name| Settings::find(name, self.session))
            .map(|(name, value)| record([("name", text(name)), ("setting", text(value))]))
            .collect())
    }

    fn roles(&self) -> Vec<Record> {
        vec![record([
            ("oid", Value::Int(OWNER_OID)),
            ("rolname", text(&self.session.user)),
            ("rolsuper", Value::Bool(true)),
            ("rolinherit", Value::Bool(true)),
            ("rolcreaterole", Value::Bool(true)),
            ("rolcreatedb", Value::Bool(true)),
            ("rolcanlogin", Value::Bool(true)),
            ("rolreplication", Value::Bool(false)),
            ("rolbypassrls", Value::Bool(true)),
            ("rolconnlimit", Value::Int(-1)),
        ])]
    }

    /// The columns of the matching Tables, with the name of their Table.
    fn columns_of(&self, condition: &str, params: &[Value]) -> Result<Vec<Record>> {
        let sql = format!("SELECT oid, relname FROM pg_class WHERE {condition}");
        let tables = self.read(&sql, params)?;
        let columns = self.read("SELECT * FROM pg_attribute ORDER BY attnum", &[])?;
        Ok(columns
            .into_iter()
            .filter_map(|mut column| {
                let table = tables
                    .iter()
                    .find(|table| table.get("oid") == column.get("attrelid"))?;
                column.insert("relname".into(), table.get("relname")?.clone());
                Some(column)
            })
            .collect())
    }

    // psql turns a pattern into a regular expression, always written as `^(...)$`.

    fn psql_databases(&self, name: Option<&str>) -> Result<Vec<Record>> {
        let mut rows = Vec::new();
        for database in self.read("SELECT * FROM pg_database", &[])? {
            if matches(name, string(&database, "datname"))? {
                rows.push(record([
                    ("Name", text(string(&database, "datname"))),
                    ("Owner", text(&self.session.user)),
                    ("Encoding", text("UTF8")),
                    ("Locale Provider", text("libc")),
                    ("Collate", text(string(&database, "datcollate"))),
                    ("Ctype", text(string(&database, "datctype"))),
                ]));
            }
        }
        Ok(rows)
    }

    fn psql_schemas(&self, user_only: bool, name: Option<&str>) -> Result<Vec<Record>> {
        let mut rows = Vec::new();
        let sql = "SELECT nspname FROM pg_namespace ORDER BY nspname";
        for schema in self.read(sql, &[])? {
            let found = string(&schema, "nspname");
            if (!user_only || found == USER_SCHEMA) && matches(name, found)? {
                rows.push(record([
                    ("Name", text(found)),
                    ("Owner", text(&self.session.user)),
                ]));
            }
        }
        Ok(rows)
    }

    fn psql_roles(&self, name: Option<&str>) -> Result<Vec<Record>> {
        let mut rows = Vec::new();
        for role in self.roles() {
            if matches(name, string(&role, "rolname"))? {
                rows.push(role);
            }
        }
        Ok(rows)
    }

    /// The Tables for a list of relations, if `kinds` includes ordinary tables.
    fn psql_relations(
        &self,
        kinds: &str,
        name: Option<&str>,
        schema: Option<&str>,
    ) -> Result<Vec<Record>> {
        if !kinds.contains("'r'") {
            return Ok(Vec::new());
        }
        let tables = self.psql_find(name, schema)?;
        Ok(tables
            .iter()
            .map(|table| {
                record([
                    ("Schema", text(string(table, "nspname"))),
                    ("Name", text(string(table, "relname"))),
                    ("Type", text("table")),
                    ("Owner", text(&self.session.user)),
                    ("Persistence", text("permanent")),
                ])
            })
            .collect())
    }

    fn psql_find(&self, name: Option<&str>, schema: Option<&str>) -> Result<Vec<Record>> {
        let mut rows = Vec::new();
        if !matches(schema, USER_SCHEMA)? {
            return Ok(rows);
        }
        let sql = "SELECT oid, relname FROM pg_class ORDER BY relname";
        for mut table in self.read(sql, &[])? {
            if matches(name, string(&table, "relname"))? {
                table.insert("nspname".into(), text(USER_SCHEMA));
                rows.push(table);
            }
        }
        Ok(rows)
    }

    fn psql_table(&self, oid: Value) -> Result<Vec<Record>> {
        let tables = self.read("SELECT * FROM pg_class WHERE oid = $1", &[oid])?;
        Ok(tables
            .into_iter()
            .map(|table| {
                let mut row = record([
                    ("relforcerowsecurity", Value::Bool(false)),
                    ("relhasoids", Value::Bool(false)),
                    ("?column?", text("")),
                    ("reloftype", text("")),
                    ("relreplident", text("d")),
                ]);
                row.extend(table);
                row
            })
            .collect())
    }

    fn psql_columns(&self, oid: Value) -> Result<Vec<Record>> {
        let sql = "SELECT column_name, data_type FROM information_schema.columns \
                   WHERE table_name = $1";
        let mut rows = Vec::new();
        let params = [oid];
        for table in self.read("SELECT relname FROM pg_class WHERE oid = $1", &params)? {
            let types = self.read(sql, &[text(string(&table, "relname"))])?;
            let columns = "SELECT * FROM pg_attribute WHERE attrelid = $1 ORDER BY attnum";
            for mut column in self.read(columns, &params)? {
                let data_type = types
                    .iter()
                    .find(|found| found.get("column_name") == column.get("attname"))
                    .and_then(|found| found.get("data_type"))
                    .cloned()
                    .unwrap_or(Value::Null);
                // As in Postgres: plain for a type of fixed size, and extended for text.
                let fixed = matches!(column.get("attlen"), Some(Value::Int(1..)));
                column.extend(record([
                    ("format_type", data_type),
                    ("attcollation", Value::Null),
                    ("attstorage", text(if fixed { "p" } else { "x" })),
                    ("attcompression", text("")),
                ]));
                rows.push(column);
            }
        }
        Ok(rows)
    }
}

/// Match `value` against the SQL string that holds a pattern, if there is one.
pub fn matches(literal: Option<&str>, value: &str) -> Result<bool> {
    // Python reads a bracket expression such as [[:alpha:]] as something else.
    static BRACKET: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\[[:.=]").expect("valid"));
    let Some(literal) = literal else {
        return Ok(true);
    };
    let start = literal.find('\'').map_or(0, |quote| quote + 1);
    let mut regex = literal[start..literal.len() - 1].replace("''", "'");
    if literal.starts_with('e') {
        regex = regex.replace(r"\\", r"\");
    }
    let regex = regex.strip_prefix("^(").unwrap_or(&regex);
    let regex = regex.strip_suffix(")$").unwrap_or(regex);
    let invalid = |problem: String| {
        Error::new(
            Code::ValueInvalid,
            format!("Pattern {} {problem}", repr(regex)),
        )
    };
    if BRACKET.is_match(regex).unwrap_or(false) {
        return Err(invalid(
            "has a character class that is not supported".into(),
        ));
    }
    Pattern::new(regex, value.chars().count())
        .and_then(|pattern| pattern.matches(value))
        .map_err(|error| invalid(format!("is not valid: {error}")))
}
