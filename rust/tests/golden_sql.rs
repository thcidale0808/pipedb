//! Replays `tests/fixtures/sql.json`, which records what the Python version answers: statements,
//! each described and then run, against one Database that they fill as they go.

use std::fs;
use std::path::Path;

use fancy_regex::Regex;
use pipedb::core::database::Database;
use pipedb::error::{Error, Result};
use pipedb::pg::catalog::Session;
use pipedb::types::{ColumnType, Row, Value};
use serde_json::{Value as Json, json};

fn params(request: &Json) -> Vec<Value> {
    let value = |value: &Json| match value {
        Json::Null => Value::Null,
        Json::Bool(value) => Value::Bool(*value),
        Json::String(value) => Value::Str(value.clone()),
        Json::Number(number) if number.is_f64() => Value::Float(number.as_f64().unwrap()),
        Json::Number(number) => Value::Int(number.as_i64().unwrap()),
        _ => panic!("parameter {value}"),
    };
    let params = request["params"].as_array().expect("a list of parameters");
    params.iter().map(value).collect()
}

fn columns(columns: &[(String, ColumnType)]) -> Json {
    columns
        .iter()
        .map(|(name, t)| json!([name, t.name()]))
        .collect()
}

fn values(row: Row) -> Json {
    row.iter().map(Value::to_json).collect()
}

fn answer(db: &Database, request: &Json) -> Result<Json> {
    let sql = request["sql"].as_str().expect("a statement");
    if request["describe"] == true {
        let description = db.describe(sql)?;
        let types: Vec<_> = description.param_types.iter().map(|t| t.name()).collect();
        return Ok(json!({"param_types": types, "columns": columns(&description.columns)}));
    }
    let mut result = db.execute(sql, &params(request), &Session::default())?;
    let rows = result
        .by_ref()
        .map(|row| row.map(values))
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"columns": columns(&result.columns), "rows": rows, "tag": result.tag()}))
}

fn error(error: Error) -> Json {
    json!({"error": {
        "code": error.code.as_str(),
        "message": error.message,
        "position": error.position,
    }})
}

/// The times and compressed sizes of `EXPLAIN ANALYZE` differ from run to run, so the fixture
/// masks them.
fn masked(answer: Json) -> Json {
    let text = answer.to_string();
    let time = Regex::new(r"(time=|Time: )\d+\.\d{3} ms").unwrap();
    let text = time.replace_all(&text, "${1}_ ms");
    let bytes = Regex::new(r"bytes_read=\d+").unwrap();
    serde_json::from_str(&bytes.replace_all(&text, "bytes_read=_")).unwrap()
}

/// Floats by value, as Python and Rust spell some differently, such as `1e+16`. An integer still
/// differs from a float, and `-0.0` from `0.0`.
fn normalized(value: &Json) -> Json {
    match value {
        Json::Number(number) if number.is_f64() => {
            json!({"float": format!("{:?}", number.as_f64().unwrap())})
        }
        Json::Array(list) => list.iter().map(normalized).collect(),
        Json::Object(map) => map
            .iter()
            .map(|(key, item)| (key.clone(), normalized(item)))
            .collect(),
        _ => value.clone(),
    }
}

#[test]
fn statements_answer_as_python_recorded() {
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sql.json");
    let fixture = fs::read_to_string(fixture).expect("the fixture");
    let entries: Vec<Json> = serde_json::from_str(&fixture).expect("a JSON list");
    assert!(!entries.is_empty());

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    for entry in &entries {
        let actual = masked(answer(&db, entry).unwrap_or_else(error));
        assert_eq!(
            normalized(&actual),
            normalized(&entry["answer"]),
            "{} {} describe={}\nactual: {actual}",
            entry["sql"],
            entry["params"],
            entry["describe"],
        );
    }
}
