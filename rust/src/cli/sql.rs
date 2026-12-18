//! `pipedb sql DATA_DIR`: run the statements that arrive on stdin, one JSON object per line, and
//! write one JSON result per line. The parity tests drive the engine with it.
//!
//! A request is `{"sql": ...}` with optional `"params"`, `"describe"`, `"database"` and `"user"`.

use std::io::{BufRead, Write};
use std::path::Path;

use pipedb::core::database::Database;
use pipedb::error::{Code, Error, Result};
use pipedb::pg::catalog::Session;
use pipedb::types::{ColumnType, Row, Value};
use serde_json::{Value as Json, json};

pub fn run(args: &[String]) -> Result<()> {
    let [data_dir] = args else {
        return Err(Error::new(Code::Internal, "usage: pipedb sql DATA_DIR"));
    };
    let db = Database::open(Path::new(data_dir))?;
    let mut out = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        let request = Request::parse(&line?)?;
        let response = request.answer(&db).unwrap_or_else(|error| {
            json!({"error": {
                "code": error.code.as_str(),
                "message": error.message,
                "position": error.position,
            }})
        });
        writeln!(out, "{response}")?;
        out.flush()?;
    }
    db.close();
    Ok(())
}

struct Request {
    sql: String,
    params: Vec<Value>,
    describe: bool,
    session: Session,
}

impl Request {
    fn parse(line: &str) -> Result<Self> {
        let invalid = |what: &str| Error::new(Code::Internal, format!("invalid request: {what}"));
        let request: Json = serde_json::from_str(line).map_err(|e| invalid(&e.to_string()))?;
        let sql = request["sql"]
            .as_str()
            .ok_or_else(|| invalid("no sql"))?
            .to_string();
        let param = |value: &Json| match value {
            Json::Null => Ok(Value::Null),
            Json::Bool(value) => Ok(Value::Bool(*value)),
            Json::String(value) => Ok(Value::Str(value.clone())),
            Json::Number(number) if number.is_f64() => number
                .as_f64()
                .map(Value::Float)
                .ok_or_else(|| invalid("number")),
            Json::Number(number) => number
                .as_i64()
                .map(Value::Int)
                .ok_or_else(|| invalid("int beyond int64")),
            _ => Err(invalid("parameter")),
        };
        let params = request["params"]
            .as_array()
            .into_iter()
            .flatten()
            .map(param);
        let mut session = Session::default();
        if let Some(database) = request["database"].as_str() {
            session.database = database.into();
        }
        if let Some(user) = request["user"].as_str() {
            session.user = user.into();
        }
        Ok(Self {
            sql,
            params: params.collect::<Result<_>>()?,
            describe: request["describe"].as_bool().unwrap_or(false),
            session,
        })
    }

    fn answer(&self, db: &Database) -> Result<Json> {
        if self.describe {
            let description = db.describe(&self.sql)?;
            let types: Vec<_> = description
                .param_types
                .iter()
                .map(|t| type_name(*t))
                .collect();
            return Ok(json!({"param_types": types, "columns": columns(&description.columns)}));
        }
        let mut result = db.execute(&self.sql, &self.params, &self.session)?;
        let rows = result
            .by_ref()
            .map(|row| row.map(values))
            .collect::<Result<Vec<_>>>()?;
        Ok(json!({"columns": columns(&result.columns), "rows": rows, "tag": result.tag()}))
    }
}

fn type_name(column_type: ColumnType) -> &'static str {
    match column_type {
        ColumnType::Int => "int",
        ColumnType::Float => "float",
        ColumnType::Str => "str",
        ColumnType::Bool => "bool",
    }
}

fn columns(columns: &[(String, ColumnType)]) -> Vec<(&str, &str)> {
    columns
        .iter()
        .map(|(name, t)| (name.as_str(), type_name(*t)))
        .collect()
}

fn values(row: Row) -> Vec<Json> {
    let value = |value| match value {
        Value::Null => Json::Null,
        Value::Int(value) => value.into(),
        Value::Float(value) => value.into(),
        Value::Str(value) => value.into(),
        Value::Bool(value) => value.into(),
    };
    row.into_iter().map(value).collect()
}
