//! `CREATE STREAM` and the saved definitions, without a Kafka broker.

mod common;

use std::sync::{Arc, Mutex};

use common::*;
use pipedb::core::database::Database;
use pipedb::core::stream::{
    KafkaOptions, RabbitMqOptions, SqsOptions, StreamDef, StreamEngine, TableOptions,
};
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
        // It is refused for every broker, so it never passes for a Stream that was created.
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

const QUEUE: &str = "https://sqs.eu-west-1.amazonaws.com/123456789012/clicks.fifo";

#[test]
fn an_sqs_stream_is_saved_without_credentials_and_restored() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let sql = format!("CREATE STREAM Queued INTO events FROM '{QUEUE}' ENGINE SQS");
    assert_eq!(run(&db, &sql).unwrap(), "CREATE STREAM");
    let local = "http://localhost:9324/000000000000/clicks";
    let sql =
        format!("CREATE STREAM local INTO events FROM '{local}' ENGINE sqs (region = 'eu-west-1')");
    run(&db, &sql).unwrap();
    let queued = |name: &str, source: &str| StreamDef {
        name: name.into(),
        source: source.into(),
        engine: StreamEngine::Sqs(SqsOptions {
            region: "eu-west-1".into(),
        }),
        ..incoming()
    };
    let expected = [queued("queued", QUEUE), queued("local", local)];
    assert_eq!(db.streams().unwrap(), expected);
    drop(db);
    assert_eq!(open(dir.path()).streams().unwrap(), expected);
    let saved = std::fs::read_to_string(dir.path().join("_system/streams.jsonl")).unwrap();
    let first = format!(
        r#"{{"stream":"queued","table":"events","source":"{QUEUE}","engine":"sqs","options":{{"region":"eu-west-1"}}}}"#
    );
    assert_eq!(saved.lines().next().unwrap(), first);
}

#[test]
fn refused_sqs_streams_are_not_saved() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let sql = |name: &str, table: &str, url: &str, options: &str| {
        format!("CREATE STREAM {name} INTO {table} FROM '{url}' ENGINE SQS {options}")
    };
    run(&db, &sql("queued", "events", QUEUE, "")).unwrap();
    let other = QUEUE.replace("clicks", "other");
    let secret = QUEUE.replace("sqs.", "user:hunter2@sqs.");
    let legacy = QUEUE.replace("sqs.eu-west-1.", "eu-west-1.queue.");
    let local = "http://localhost:9324/123456789012/clicks.fifo";
    let cases = [
        (sql("queued", "events", &other, ""), Code::StreamExists),
        // The queue of another Stream.
        (sql("s", "events", QUEUE, ""), Code::SchemaInvalid),
        (sql("s", "events", &legacy, ""), Code::SchemaInvalid),
        (
            sql("s", "events", local, "(region = 'eu-west-1')"),
            Code::SchemaInvalid,
        ),
        (sql("s", "missing", &other, ""), Code::TableNotFound),
        (sql("s", "pg_type", &other, ""), Code::SqlUnsupported),
        (
            sql("IF NOT EXISTS s", "events", &other, ""),
            Code::SqlUnsupported,
        ),
        (sql("s", "events", "clicks", ""), Code::SchemaInvalid),
        (sql("s", "events", &secret, ""), Code::SchemaInvalid),
        (sql("s", "events", &other, "()"), Code::SqlSyntax),
        (
            sql("s", "events", &other, "(region = 'us-east-1')"),
            Code::SchemaInvalid,
        ),
        (
            sql("s", "events", &other, "(secret_access_key = 'hunter2')"),
            Code::SchemaInvalid,
        ),
    ];
    for (number, (sql, code)) in cases.into_iter().enumerate() {
        let error = run(&db, &sql).unwrap_err();
        assert_eq!(error.code, code, "case {number}");
        assert!(!error.message.contains("hunter2"), "{}", error.message);
    }
    assert_eq!(db.streams().unwrap().len(), 1);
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

/// Tables `a` to `d` with the same columns, but not the same Sort Key.
fn alike(dir: &std::path::Path) -> Database {
    let db = open(dir);
    for (name, sort_key) in [("a", "id"), ("b", "id"), ("c", "name"), ("d", "id")] {
        create(&db, name, &[("id", "int"), ("name", "str")], &[sort_key]);
    }
    db
}

#[test]
fn a_stream_from_a_table_is_saved_with_where_it_starts() {
    let dir = tempfile::tempdir().unwrap();
    let db = alike(dir.path());
    let start = insert(&db, "a", &["id", "name"], &[vec![int(1), text("x")]]);
    let sql = "create stream if not exists Copy into b from public.a;";
    assert_eq!(run(&db, sql).unwrap(), "CREATE STREAM");
    let expected = StreamDef {
        engine: StreamEngine::Table(TableOptions { start }),
        ..StreamDef::from_table("copy", "b", "a")
    };
    assert_eq!(db.streams().unwrap(), std::slice::from_ref(&expected));

    // Asking for it again changes nothing, before and after a restart.
    insert(&db, "a", &["id", "name"], &[vec![int(2), text("x")]]);
    run(&db, sql).unwrap();
    drop(db);
    let db = open(dir.path());
    run(&db, sql).unwrap();
    assert_eq!(db.streams().unwrap(), [expected]);

    for (sql, code) in [
        ("CREATE STREAM copy INTO b FROM a", Code::StreamExists),
        // The name is taken by another definition.
        (
            "CREATE STREAM IF NOT EXISTS copy INTO c FROM a",
            Code::StreamExists,
        ),
        (
            "CREATE STREAM IF NOT EXISTS copy INTO b FROM d",
            Code::StreamExists,
        ),
    ] {
        assert_eq!(run(&db, sql).unwrap_err().code, code, "{sql}");
    }
}

#[test]
fn refused_streams_from_a_table_are_not_saved() {
    let dir = tempfile::tempdir().unwrap();
    let db = alike(dir.path());
    let other = |name: &str, columns: &[(&str, &str)]| create(&db, name, columns, &["id"]);
    other("fewer", &[("id", "int")]);
    other("typed", &[("id", "int"), ("name", "int")]);
    other("named", &[("id", "int"), ("label", "str")]);
    other("swapped", &[("name", "str"), ("id", "int")]);
    let mismatch = "must have the same columns and types, in the same order";
    for (sql, code, message) in [
        ("INTO b FROM b", Code::SchemaInvalid, "into itself"),
        ("INTO b FROM missing", Code::TableNotFound, "'missing'"),
        ("INTO missing FROM a", Code::TableNotFound, "'missing'"),
        ("INTO fewer FROM a", Code::SchemaInvalid, mismatch),
        ("INTO typed FROM a", Code::SchemaInvalid, mismatch),
        ("INTO named FROM a", Code::SchemaInvalid, mismatch),
        ("INTO swapped FROM a", Code::SchemaInvalid, mismatch),
        ("INTO b FROM pg_type", Code::SqlUnsupported, "virtual table"),
        ("INTO pg_type FROM a", Code::SqlUnsupported, "virtual table"),
        (
            "INTO b FROM other.a",
            Code::SqlUnsupported,
            "schema 'other'",
        ),
        ("INTO b FROM a WHERE id = 1", Code::SqlSyntax, "WHERE"),
        ("INTO b FROM $1", Code::SqlSyntax, "a Table"),
    ] {
        let sql = format!("CREATE STREAM s {sql}");
        let error = run(&db, &sql).unwrap_err();
        assert_eq!(error.code, code, "{sql}: {error}");
        assert!(error.message.contains(message), "{sql}: {error}");
    }
    assert!(db.streams().unwrap().is_empty());
}

#[test]
fn streams_between_tables_never_make_a_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let db = alike(dir.path());
    let create = |name: &str, table: &str, source: &str| {
        run(
            &db,
            &format!("CREATE STREAM {name} INTO {table} FROM {source}"),
        )
    };
    create("ab", "b", "a").unwrap();
    // A broker's topic with the name of a Table is not that Table.
    run(
        &db,
        &format!("CREATE STREAM topic INTO a FROM 'b' {OPTIONS}"),
    )
    .unwrap();
    create("bc", "c", "b").unwrap();
    // Two ways to the same Table are no cycle.
    create("ac", "c", "a").unwrap();
    create("cd", "d", "c").unwrap();
    for (table, source) in [("a", "b"), ("a", "c"), ("a", "d"), ("b", "d")] {
        let error = create("back", table, source).unwrap_err();
        assert_eq!(error.code, Code::SchemaInvalid);
        assert!(error.message.contains("would make a cycle"), "{error}");
    }
    assert_eq!(db.streams().unwrap().len(), 5);
}

#[test]
fn describing_a_stream_from_a_table_saves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = alike(dir.path());
    let described = db.describe("CREATE STREAM s INTO b FROM a").unwrap();
    assert!(described.columns.is_empty() && described.param_types.is_empty());
    db.describe("CREATE STREAM s INTO b FROM pg_type")
        .unwrap_err();
    assert!(db.streams().unwrap().is_empty());
}
