//! `CREATE STREAM` and the saved definitions, without a Kafka broker.

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use pipedb::core::database::Database;
use pipedb::core::stream::{KafkaOptions, RabbitMqOptions, StreamDef, StreamEngine};
use pipedb::error::{Code, Result};
use pipedb::pg::catalog::Session;

const OPTIONS: &str = "ENGINE KAFKA (brokers = '127.0.0.1:9092', group_id = 'g1')";

const RABBITMQ: &str = "ENGINE RABBITMQ (brokers = '127.0.0.1:5552', consumer_name = 'g1')";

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

fn incoming() -> StreamDef {
    StreamDef {
        name: "incoming".into(),
        table: "events".into(),
        source: "clicks.v1".into(),
        engine: StreamEngine::Kafka(KafkaOptions {
            brokers: "127.0.0.1:9092".into(),
            group_id: "g1".into(),
        }),
    }
}

fn rabbit() -> StreamDef {
    StreamDef {
        name: "rabbit".into(),
        engine: StreamEngine::RabbitMq(RabbitMqOptions {
            brokers: "127.0.0.1:5552".into(),
            consumer_name: "g1".into(),
        }),
        ..incoming()
    }
}

#[test]
fn a_stream_is_saved_and_restored_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    assert!(db.streams().unwrap().is_empty());
    let sql = format!("create stream Incoming into public.events from 'clicks.v1' {OPTIONS};");
    assert_eq!(run(&db, &sql).unwrap(), "CREATE STREAM");
    // A Kafka group and a RabbitMQ consumer of the same name have nothing to do with each other.
    let sql = format!("create stream Rabbit into events from 'clicks.v1' {RABBITMQ}");
    assert_eq!(run(&db, &sql).unwrap(), "CREATE STREAM");
    assert_eq!(db.streams().unwrap(), [incoming(), rabbit()]);
    drop(db);
    for _ in 0..2 {
        assert_eq!(open(dir.path()).streams().unwrap(), [incoming(), rabbit()]);
    }
}

#[test]
fn a_watcher_hears_of_each_stream_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let create = |name: &str, group: &str| {
        let options = OPTIONS.replace("g1", group);
        run(
            &db,
            &format!("CREATE STREAM {name} INTO events FROM 't' {options}"),
        )
        .unwrap();
    };
    create("before", "g1");
    let heard = Arc::new(Mutex::new(Vec::new()));
    let names = heard.clone();
    db.watch_streams(move |stream| names.lock().unwrap().push(stream.name))
        .unwrap();
    create("after", "g2");
    assert_eq!(*heard.lock().unwrap(), ["before", "after"]);
}

#[test]
fn a_database_without_streams_opens_without_their_file() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    drop(db);
    let db = open(dir.path());
    assert!(db.streams().unwrap().is_empty());
    assert!(!dir.path().join("_system/streams.jsonl").exists());
}

#[test]
fn refused_streams_are_not_saved() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    run(
        &db,
        &format!("CREATE STREAM incoming INTO events FROM 'clicks.v1' {OPTIONS}"),
    )
    .unwrap();
    let brokers = "ENGINE KAFKA (brokers = 'x:1')";
    for (sql, code) in [
        (
            format!("CREATE STREAM incoming INTO events FROM 't' {brokers}"),
            Code::StreamExists,
        ),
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
        // The group of another Stream.
        (
            format!("CREATE STREAM s INTO events FROM 't' {OPTIONS}"),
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
    assert_eq!(db.streams().unwrap(), [incoming()]);
}

#[test]
fn refused_rabbitmq_streams_are_not_saved() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let create = |name: &str| format!("CREATE STREAM {name} INTO events FROM 'clicks.v1'");
    run(&db, &format!("{} {RABBITMQ}", create("rabbit"))).unwrap();
    for (sql, code) in [
        (
            format!("{} {RABBITMQ}", create("rabbit")),
            Code::StreamExists,
        ),
        // It is refused for every engine, so it never passes for a Stream that was created.
        (
            format!("{} {RABBITMQ}", create("IF NOT EXISTS rabbit")),
            Code::SqlUnsupported,
        ),
        // The consumer of another Stream.
        (format!("{} {RABBITMQ}", create("s")), Code::SchemaInvalid),
        (
            format!("{} ENGINE RABBITMQ (consumer_name = 'x')", create("s")),
            Code::SchemaInvalid,
        ),
        (
            format!(
                "{} ENGINE RABBITMQ (brokers = 'x:1', group_id = 'x')",
                create("s")
            ),
            Code::SchemaInvalid,
        ),
        (format!("{} ENGINE RABBITMQ", create("s")), Code::SqlSyntax),
        (
            format!("{} ENGINE \"rabbitmq\" (brokers = 'x:1')", create("s")),
            Code::SqlSyntax,
        ),
    ] {
        assert_eq!(run(&db, &sql).unwrap_err().code, code, "{sql}");
    }
    let secret = format!(
        "{} ENGINE RABBITMQ (brokers = 'rabbitmq-stream://guest:hunter2@x:5552')",
        create("s")
    );
    let error = run(&db, &secret).unwrap_err();
    assert_eq!(error.code, Code::SchemaInvalid);
    assert!(!error.message.contains("hunter2"), "{}", error.message);
    assert_eq!(db.streams().unwrap(), [rabbit()]);
}

#[test]
fn a_definition_made_in_code_is_checked_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let pattern = StreamDef {
        source: "^clicks".into(),
        ..incoming()
    };
    assert_eq!(
        db.create_stream(&pattern).unwrap_err().code,
        Code::SchemaInvalid
    );
    assert!(db.streams().unwrap().is_empty());
}

/// A client's driver describes a statement before it runs it.
#[test]
fn describing_create_stream_saves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let heard = Arc::new(Mutex::new(Vec::new()));
    let names = heard.clone();
    db.watch_streams(move |stream| names.lock().unwrap().push(stream.name))
        .unwrap();
    for options in [OPTIONS, RABBITMQ] {
        let sql = format!("CREATE STREAM incoming INTO events FROM 't' {options}");
        let described = db.describe(&sql).unwrap();
        assert!(described.columns.is_empty() && described.param_types.is_empty());
    }
    assert!(db.streams().unwrap().is_empty());
    assert!(heard.lock().unwrap().is_empty());
}
