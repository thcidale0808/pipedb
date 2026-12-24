//! What the Server asks of a real Database, for cases of `tests/test_pg_server.py` that
//! `pg_server.rs` cannot show with its scripted engine.

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use pipedb::core::database::Database;
use pipedb::pg::catalog::Session;
use pipedb::pg::compat;
use pipedb::pg::server::Log;
use pipedb::sql::engine::QueryResult;
use pipedb::types::{Row, Value};

fn loaded(db: &Database) {
    create(db, "t", &[("a", "int"), ("b", "str")], &["a"]);
    insert(db, "t", &["a", "b"], &[vec![int(1), text("x")]]);
}

/// A log and the lines written to it.
fn log() -> (Log, Arc<Mutex<Vec<String>>>) {
    let lines: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = lines.clone();
    let log = Log::new(false, move |line| {
        sink.lock().unwrap().push(line.to_owned())
    });
    (log, lines)
}

fn collect(result: QueryResult) -> Vec<Row> {
    result.map(Result::unwrap).collect()
}

#[test]
fn an_unknown_catalog_query_returns_no_rows_and_is_logged() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    loaded(&db);
    let (log, lines) = log();
    let session = Session::default();

    let sql = "SELECT 'a'::regclass FROM pg_catalog.pg_index";
    let mut result = compat::execute(&db, sql, &[], &session, &log).unwrap();
    assert_eq!(result.columns.len(), 1);
    assert!(result.next().is_none());
    assert_eq!(result.tag(), Some("SELECT 0"));
    assert_eq!(compat::describe(&db, sql).unwrap().columns, result.columns);

    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("No answer for a catalog query, returning no rows"));
    assert!(lines[0].ends_with(sql));
}

#[test]
fn a_query_that_reads_no_catalog_still_fails() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    loaded(&db);
    let (log, lines) = log();

    let sql = "SELECT 'a'::regclass FROM t";
    assert!(compat::execute(&db, sql, &[], &Session::default(), &log).is_err());
    assert!(lines.lock().unwrap().is_empty());
}

#[test]
fn explain_analyze_takes_parameters_and_reads_only_when_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    loaded(&db);
    faults.disarm();
    let sql = "EXPLAIN ANALYZE SELECT a FROM t WHERE b = $1 LIMIT $2";

    let description = compat::describe(&db, sql).unwrap();
    assert_eq!(description.param_types.len(), 2);
    assert_eq!(description.columns[0].0, "QUERY PLAN");
    assert!(faults.seen("read_column").is_empty());

    let params = [text("x"), Value::Int(9)];
    let (log, _) = log();
    let result = compat::execute(&db, sql, &params, &Session::default(), &log).unwrap();
    let plan = collect(result);
    let Value::Str(root) = &plan[0][0] else {
        panic!("not a plan line: {plan:?}");
    };
    assert!(root.contains("(actual rows=1 "), "{root}");
    assert!(!faults.seen("read_column").is_empty());
}
