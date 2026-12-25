//! Replays `tests/fixtures/sql.json`, which records what the Python version answers: statements,
//! each described and then run, against one Database that they fill as they go.

mod fixture;

use fancy_regex::Regex;
use pipedb::core::database::Database;
use pipedb::error::{Error, Result};
use pipedb::pg::catalog::Session;
use pipedb::types::{ColumnType, Row, Value};
use serde_json::{Value as Json, json};

use fixture::{assert_same, list, load};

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

#[test]
fn statements_answer_as_python_recorded() {
    let recorded = load("sql");
    assert!(!list(&recorded).is_empty());

    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    for entry in list(&recorded) {
        let actual = masked(answer(&db, entry).unwrap_or_else(error));
        let context = format!(
            "{} {} describe={}",
            entry["sql"], entry["params"], entry["describe"]
        );
        assert_same(&actual, &entry["answer"], &context);
    }
}
