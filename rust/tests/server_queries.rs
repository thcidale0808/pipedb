//! What the Server asks of a real Database, for cases that `pg_server.rs` cannot show with its
//! scripted engine.

mod common;

use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use pipedb::core::database::Database;
use pipedb::pg::catalog::Session;
use pipedb::pg::compat;
use pipedb::pg::messages::{
    BackendMessage as B, Bind, FrontendMessage as F, Parse, StartupPhaseMessage,
};
use pipedb::pg::server::{Limits, Log, Server};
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
fn a_user_table_with_a_catalog_like_name_keeps_its_errors() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "pg_mine", &[("ts", "int")], &["ts"]);
    create(&db, "pg_index", &[("ts", "int")], &["ts"]);
    let (log, lines) = log();
    for sql in [
        "SELECT nope FROM pg_mine",
        "SELECT * FROM PG_MINE WHERE ts IN (1)",
        "SELECT nope FROM public.pg_index",
        "SELECT m.* FROM pg_mine m WHERE m.nope = 1",
    ] {
        let result = compat::execute(&db, sql, &[], &Session::default(), &log);
        assert!(result.is_err(), "{sql}");
        assert!(compat::describe(&db, sql).is_err(), "{sql}");
    }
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

/// Just enough of a Postgres client to drive the Server.
struct Client {
    socket: TcpStream,
    buffer: Vec<u8>,
}

impl Client {
    fn connect(port: u16) -> Self {
        let socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut client = Self {
            socket,
            buffer: Vec::new(),
        };
        let startup = StartupPhaseMessage::Startup {
            parameters: vec![("user".into(), "ada".into())],
            minor_version: 0,
        };
        client.socket.write_all(&startup.encode().unwrap()).unwrap();
        client.until_ready();
        client
    }

    fn send(&mut self, messages: &[F]) {
        let bytes: Vec<u8> = messages.iter().flat_map(|m| m.encode().unwrap()).collect();
        self.socket.write_all(&bytes).unwrap();
    }

    /// The next message, or `None` once the Server closes the connection.
    fn receive(&mut self) -> Option<B> {
        loop {
            if let Some((message, used)) = B::decode(&self.buffer).unwrap() {
                self.buffer.drain(..used);
                return Some(message);
            }
            let mut chunk = [0; 4096];
            let size = self.socket.read(&mut chunk).unwrap();
            if size == 0 {
                return None;
            }
            self.buffer.extend_from_slice(&chunk[..size]);
        }
    }

    fn until_ready(&mut self) -> Vec<B> {
        let mut messages = Vec::new();
        loop {
            match self.receive().expect("connection closed") {
                B::ReadyForQuery(_) => return messages,
                message => messages.push(message),
            }
        }
    }
}

fn parse(sql: &str) -> F {
    F::Parse(Parse {
        statement: String::new(),
        query: sql.into(),
        param_types: Vec::new(),
    })
}

fn execute_one_row() -> F {
    F::Execute {
        portal: String::new(),
        max_rows: 1,
    }
}

#[test]
fn closing_the_database_ends_a_connection_with_a_suspended_portal() {
    let next_steps = [
        parse("COMMIT"),
        F::Execute {
            portal: String::new(),
            max_rows: 0,
        },
    ];
    for step in next_steps {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(open(dir.path()));
        create(&db, "t", &[("a", "int")], &["a"]);
        insert(&db, "t", &["a"], &[vec![int(1)], vec![int(2)]]);
        let mut server = Server::bind(db.clone(), 0, Limits::default(), log().0).unwrap();
        let port = server.address().port();
        let shutdown = server.shutdown_handle();
        let thread = std::thread::spawn(move || {
            server.serve_forever();
            server.close();
        });

        let mut client = Client::connect(port);
        client.send(&[F::Query {
            sql: "BEGIN".into(),
        }]);
        client.until_ready();
        client.send(&[
            parse("SELECT a FROM t"),
            F::Bind(Bind::default()),
            execute_one_row(),
            F::Sync,
        ]);
        let replies = client.until_ready();
        assert_eq!(replies.last(), Some(&B::PortalSuspended), "{replies:?}");

        db.close();
        client.send(&[step.clone(), F::Sync]);
        let Some(B::ErrorResponse(error)) = client.receive() else {
            panic!("expected an error after {step:?}");
        };
        assert_eq!(
            (error.sqlstate(), error.field('S')),
            (Some("57P01"), Some("FATAL"))
        );
        assert_eq!(client.receive(), None);

        shutdown.shutdown();
        thread.join().unwrap();
    }
}
