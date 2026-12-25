//! `CREATE STREAM`, without a Kafka broker.

mod common;

use common::*;
use pipedb::core::database::Database;
use pipedb::error::{Code, Result};
use pipedb::pg::catalog::Session;

const OPTIONS: &str = "ENGINE KAFKA (brokers = '127.0.0.1:9092', group_id = 'g1')";

fn run(db: &Database, sql: &str) -> Result<String> {
    let mut result = db.execute(sql, &[], &Session::default())?;
    for row in &mut result {
        row?;
    }
    Ok(result.tag().unwrap().to_owned())
}

fn events(dir: &std::path::Path) -> Database {
    let db = open(dir);
    create(&db, "events", &[("id", "int")], &["id"]);
    db
}

fn saved(dir: &std::path::Path) -> bool {
    dir.join("_system/streams.jsonl").exists()
}

#[test]
fn create_stream_names_a_table_a_source_and_an_engine() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let sql = format!("create stream Incoming into public.events from 'clicks.v1' {OPTIONS};");
    assert_eq!(run(&db, &sql).unwrap(), "CREATE STREAM");
    assert!(saved(dir.path()));
}

#[test]
fn refused_streams_are_not_saved() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let brokers = "ENGINE KAFKA (brokers = 'x:1')";
    for (sql, code) in [
        (
            format!("CREATE STREAM s INTO missing FROM 't' {brokers}"),
            Code::TableNotFound,
        ),
        (
            format!("CREATE STREAM s INTO pg_type FROM 't' {brokers}"),
            Code::SqlUnsupported,
        ),
        (
            format!("CREATE STREAM s INTO other.events FROM 't' {brokers}"),
            Code::SqlUnsupported,
        ),
        (
            format!("CREATE STREAM s INTO events FROM 'a b' {brokers}"),
            Code::SchemaInvalid,
        ),
        (
            format!("CREATE STREAM \"s s\" INTO events FROM 't' {brokers}"),
            Code::SchemaInvalid,
        ),
        (
            "CREATE STREAM s INTO events FROM 't' ENGINE KAFKA (group_id = 'x')".into(),
            Code::SchemaInvalid,
        ),
        (
            "CREATE STREAM s INTO events FROM 't' ENGINE FILE (path = 'x')".into(),
            Code::SqlUnsupported,
        ),
        (
            "CREATE STREAM s INTO events FROM 't' ENGINE KAFKA".into(),
            Code::SqlSyntax,
        ),
        (
            "CREATE STREAM s INTO events FROM 't' ENGINE KAFKA ()".into(),
            Code::SqlSyntax,
        ),
        (
            "CREATE STREAM s INTO events FROM t ENGINE KAFKA (brokers = 'x:1')".into(),
            Code::SqlSyntax,
        ),
        (
            "CREATE STREAM s INTO events FROM 't' ENGINE KAFKA (brokers = 1)".into(),
            Code::SqlSyntax,
        ),
        (
            "CREATE STREAM s INTO events FROM 't' ENGINE KAFKA (brokers = $1)".into(),
            Code::SqlSyntax,
        ),
        (
            "CREATE STREAM s INTO events ENGINE KAFKA (brokers = 'x:1')".into(),
            Code::SqlSyntax,
        ),
    ] {
        assert_eq!(run(&db, &sql).unwrap_err().code, code, "{sql}");
    }
    assert!(!saved(dir.path()));
}

/// A client's driver describes a statement before it runs it.
#[test]
fn describing_create_stream_saves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let sql = format!("CREATE STREAM incoming INTO events FROM 't' {OPTIONS}");
    let described = db.describe(&sql).unwrap();
    assert!(described.columns.is_empty() && described.param_types.is_empty());
    assert!(!saved(dir.path()));
}
