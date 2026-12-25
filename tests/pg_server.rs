//! The wire protocol over real sockets, with a scripted engine in place of the Database. Cases
//! that need the engine are in `server_queries.rs`.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use pipedb::error::{Code, Error, Result};
use pipedb::pg::catalog::Session;
use pipedb::pg::messages::{
    BackendMessage as B, Bind, ErrorResponse, FrontendMessage as F, MAX_LARGE_MESSAGE_LENGTH,
    Parse, StartupPhaseMessage, Status, Target,
};
use pipedb::pg::server::{
    BinaryFormat, DecodeError, Engine, Limits, Log, Server, ShutdownHandle, TextFormat,
};
use pipedb::sql::StatementInfo;
use pipedb::sql::engine::{Description, QueryResult, Rows};
use pipedb::types::{ColumnType, Row, Value};

/// A flag one thread waits for and another raises.
#[derive(Default)]
struct Gate(Mutex<bool>, Condvar);

impl Gate {
    fn open(&self) {
        *self.0.lock().unwrap() = true;
        self.1.notify_all();
    }

    fn wait(&self) {
        let open = self.0.lock().unwrap();
        let (open, _) = self
            .1
            .wait_timeout_while(open, Duration::from_secs(10), |open| !*open)
            .unwrap();
        assert!(*open, "the gate never opened");
    }
}

/// Answers statements by their first word.
#[derive(Default)]
struct Script {
    ran: Mutex<Vec<String>>,
    entered: Gate,
    release: Gate,
}

impl Script {
    fn words(sql: &str) -> Vec<&str> {
        sql.trim_matches(|c: char| c.is_whitespace() || c == ';')
            .split(' ')
            .collect()
    }

    fn result(tag: Option<&str>, columns: &[(&str, ColumnType)], rows: Rows) -> QueryResult {
        let columns = columns.iter().map(|(n, t)| (n.to_string(), *t)).collect();
        QueryResult::new(tag.map(str::to_owned), columns, rows)
    }

    fn tagged(tag: &str) -> QueryResult {
        Self::result(Some(tag), &[], Box::new(std::iter::empty()))
    }

    fn rows(columns: &[(&str, ColumnType)], rows: Vec<Row>) -> QueryResult {
        Self::result(None, columns, Box::new(rows.into_iter().map(Ok)))
    }

    fn column_type(word: &str) -> ColumnType {
        match word {
            "int" => ColumnType::Int,
            "float" => ColumnType::Float,
            "bool" => ColumnType::Bool,
            _ => ColumnType::Str,
        }
    }

    fn syntax(position: usize) -> Error {
        let mut error = Error::new(Code::SqlSyntax, format!("bad at position {position}"));
        error.position = Some(position);
        error
    }
}

impl Engine for Script {
    fn execute(
        &self,
        sql: &str,
        params: &[Value],
        session: &Session,
        _log: &Log,
    ) -> Result<QueryResult> {
        self.ran.lock().unwrap().push(sql.trim().to_owned());
        let words = Self::words(sql);
        let int = [("a", ColumnType::Int)];
        let text = [("a", ColumnType::Str)];
        Ok(match words[0] {
            "BEGIN" | "COMMIT" | "ROLLBACK" | "SET" => Self::tagged(words[0]),
            "INSERT" => Self::tagged("INSERT 0 1"),
            "DEALLOCATE" if words[1] == "ALL" => Self::tagged("DEALLOCATE ALL"),
            "DEALLOCATE" => Self::tagged("DEALLOCATE"),
            "SELECT" => Self::rows(&int, (0..5).map(|a| vec![Value::Int(a)]).collect()),
            "NONE" => Self::rows(&int, vec![]),
            "PARAMS" => {
                let rows = params
                    .iter()
                    .map(|p| vec![Value::Str(format!("{p:?}"))])
                    .collect();
                Self::rows(&text, rows)
            }
            "VALUES" => Self::rows(
                &[
                    ("i", ColumnType::Int),
                    ("f", ColumnType::Float),
                    ("s", ColumnType::Str),
                    ("b", ColumnType::Bool),
                    ("n", ColumnType::Str),
                ],
                vec![vec![
                    Value::Int(-7),
                    Value::Float(2.0),
                    Value::Str("é".into()),
                    Value::Bool(true),
                    Value::Null,
                ]],
            ),
            "WHO" => Self::rows(
                &text,
                vec![
                    vec![Value::Str(session.database.clone())],
                    vec![Value::Str(session.user.clone())],
                ],
            ),
            "BIG" => {
                let count: usize = words[1].parse().unwrap();
                Self::rows(&text, vec![vec![Value::Str("x".repeat(1000))]; count])
            }
            "BROKEN" => {
                let corrupt = Error::new(Code::DataCorrupt, "column file is corrupt");
                let rows = vec![Ok(vec![Value::Int(1)]), Err(corrupt)];
                Self::result(None, &int, Box::new(rows.into_iter()))
            }
            "SLOW" => {
                self.entered.open();
                self.release.wait();
                Self::tagged("INSERT 0 2")
            }
            "PANIC" => panic!("secret detail"),
            "IO" => return Err(Error::new(Code::Internal, "secret detail")),
            "LOCKED" => return Err(Error::new(Code::Locked, "Database is closed: d")),
            "SYNTAX" => return Err(Self::syntax(words[1].parse().unwrap())),
            "MISSING" => return Err(Error::new(Code::TableNotFound, "Table not found: t")),
            other => return Err(Error::new(Code::Internal, format!("unscripted: {other}"))),
        })
    }

    /// `PARAMS` is followed by the types of its parameters.
    fn describe(&self, sql: &str) -> Result<Description> {
        let words = Self::words(sql);
        let column = |name: &str, t| vec![(name.to_owned(), t)];
        Ok(match words[0] {
            "PARAMS" => Description {
                param_types: words[1..].iter().map(|w| Self::column_type(w)).collect(),
                columns: column("a", ColumnType::Str),
            },
            "SELECT" | "NONE" | "BROKEN" => Description {
                param_types: vec![],
                columns: column("a", ColumnType::Int),
            },
            "VALUES" => {
                let log = Log::new(false, |_| {});
                let columns = self.execute(sql, &[], &Session::default(), &log)?.columns;
                Description {
                    param_types: vec![],
                    columns,
                }
            }
            "MISSING" => return Err(Error::new(Code::TableNotFound, "Table not found: t")),
            "SYNTAX" => return Err(Self::syntax(words[1].parse().unwrap())),
            _ => Description::default(),
        })
    }

    fn split_statements<'a>(&self, sql: &'a str) -> Vec<(usize, &'a str)> {
        let mut offset = 0;
        sql.split_inclusive(';')
            .map(|statement| {
                let start = offset;
                offset += statement.chars().count();
                (start, statement)
            })
            .collect()
    }

    fn is_empty(&self, sql: &str) -> Result<bool> {
        Ok(Self::words(sql) == [""])
    }

    fn statement_info(&self, sql: &str) -> Result<StatementInfo> {
        let words = Self::words(sql);
        Ok(match words[0] {
            "SET" => StatementInfo::SetClientEncoding(words[1].into()),
            "DEALLOCATE" if words[1] == "ALL" => StatementInfo::Deallocate(None),
            "DEALLOCATE" => StatementInfo::Deallocate(Some(words[1].into())),
            _ => StatementInfo::Other,
        })
    }

    fn setting(&self, name: &str, _session: &Session) -> Option<(&'static str, String)> {
        Some(("", format!("value of {name}")))
    }
}

struct Running {
    script: Arc<Script>,
    port: u16,
    handle: ShutdownHandle,
    logs: Arc<Mutex<Vec<String>>>,
    thread: Option<JoinHandle<Server>>,
}

impl Running {
    fn new(limits: Limits) -> Self {
        let script = Arc::new(Script::default());
        let logs: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = logs.clone();
        let log = Log::new(true, move |line| sink.lock().unwrap().push(line.to_owned()));
        let server = Server::bind(script.clone(), 0, limits, log).unwrap();
        assert!(server.address().ip().is_loopback());
        let (port, handle) = (server.address().port(), server.shutdown_handle());
        let thread = std::thread::spawn(move || {
            server.serve_forever();
            server
        });
        Self {
            script,
            port,
            handle,
            logs,
            thread: Some(thread),
        }
    }

    /// Stop accepting, then close every connection.
    fn stop(&mut self) -> usize {
        let Some(thread) = self.thread.take() else {
            return 0;
        };
        self.handle.shutdown();
        let mut server = thread.join().unwrap();
        server.close();
        server.open_connections()
    }

    fn connect(&self) -> Client {
        let socket = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Client {
            socket,
            buffer: Vec::new(),
            status: Status::Idle,
        }
    }

    fn client(&self) -> Client {
        let mut client = self.connect();
        client.start(&[("user", "ada"), ("database", "db")]);
        client
    }

    fn logged(&self) -> Vec<String> {
        self.logs.lock().unwrap().clone()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.script.release.open();
        self.stop();
    }
}

struct Client {
    socket: TcpStream,
    buffer: Vec<u8>,
    status: Status,
}

impl Client {
    fn write(&mut self, bytes: &[u8]) {
        self.socket.write_all(bytes).unwrap();
    }

    fn send(&mut self, messages: &[F]) {
        let bytes: Vec<u8> = messages.iter().flat_map(|m| m.encode().unwrap()).collect();
        self.write(&bytes);
    }

    fn startup(&mut self, message: StartupPhaseMessage) {
        self.write(&message.encode().unwrap());
    }

    /// The next message, or `None` once the server closes the connection.
    fn receive(&mut self) -> Option<B> {
        loop {
            if let Some((message, consumed)) = B::decode(&self.buffer).unwrap() {
                self.buffer.drain(..consumed);
                return Some(message);
            }
            let mut chunk = [0; 65536];
            let size = self.socket.read(&mut chunk).unwrap();
            if size == 0 {
                assert!(self.buffer.is_empty());
                return None;
            }
            self.buffer.extend_from_slice(&chunk[..size]);
        }
    }

    /// The messages before the next ReadyForQuery.
    fn until_ready(&mut self) -> Vec<B> {
        let mut messages = Vec::new();
        loop {
            match self.receive() {
                Some(B::ReadyForQuery(status)) => {
                    self.status = status;
                    return messages;
                }
                Some(message) => messages.push(message),
                None => panic!("connection closed after {messages:?}"),
            }
        }
    }

    fn start(&mut self, parameters: &[(&str, &str)]) -> Vec<B> {
        self.startup(startup(parameters, 0));
        self.until_ready()
    }

    fn query(&mut self, sql: &str) -> Vec<B> {
        self.send(&[F::Query { sql: sql.into() }]);
        self.until_ready()
    }

    fn batch(&mut self, messages: &[F]) -> Vec<B> {
        self.send(messages);
        self.send(&[F::Sync]);
        self.until_ready()
    }

    fn run(&mut self, sql: &str, params: &[&str], types: &[u32]) -> Vec<B> {
        let params = params.iter().map(|p| Some(p.as_bytes().to_vec())).collect();
        self.batch(&[
            parse("", sql, types),
            F::Bind(Bind {
                params,
                ..Bind::default()
            }),
            execute("", 0),
        ])
    }

    fn assert_fatal(&mut self, sqlstate: &str) -> ErrorResponse {
        let Some(B::ErrorResponse(error)) = self.receive() else {
            panic!("expected an error")
        };
        assert_eq!(
            (error.sqlstate(), error.field('S')),
            (Some(sqlstate), Some("FATAL"))
        );
        assert_eq!(self.receive(), None);
        error
    }
}

fn startup(parameters: &[(&str, &str)], minor_version: u16) -> StartupPhaseMessage {
    let parameters = parameters
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect();
    StartupPhaseMessage::Startup {
        parameters,
        minor_version,
    }
}

fn parse(statement: &str, query: &str, param_types: &[u32]) -> F {
    F::Parse(Parse {
        statement: statement.into(),
        query: query.into(),
        param_types: param_types.to_vec(),
    })
}

fn bind(portal: &str, statement: &str, params: &[&[u8]]) -> F {
    F::Bind(Bind {
        portal: portal.into(),
        statement: statement.into(),
        params: params.iter().map(|p| Some(p.to_vec())).collect(),
        ..Bind::default()
    })
}

fn execute(portal: &str, max_rows: i32) -> F {
    F::Execute {
        portal: portal.into(),
        max_rows,
    }
}

fn describe(kind: Target, name: &str) -> F {
    F::Describe {
        kind,
        name: name.into(),
    }
}

fn close(kind: Target, name: &str) -> F {
    F::Close {
        kind,
        name: name.into(),
    }
}

fn complete(tag: &str) -> B {
    B::CommandComplete(tag.into())
}

fn row(values: &[&str]) -> B {
    B::DataRow(values.iter().map(|v| Some(v.as_bytes().to_vec())).collect())
}

fn errors(messages: &[B]) -> Vec<(&str, &str)> {
    messages
        .iter()
        .filter_map(|m| match m {
            B::ErrorResponse(e) => Some((e.sqlstate().unwrap(), e.message().unwrap())),
            _ => None,
        })
        .collect()
}

fn only_error(messages: Vec<B>) -> ErrorResponse {
    match <[B; 1]>::try_from(messages) {
        Ok([B::ErrorResponse(error)]) => error,
        other => panic!("expected one error, got {other:?}"),
    }
}

fn sqlstate(messages: Vec<B>) -> String {
    only_error(messages).sqlstate().unwrap().to_owned()
}

fn numbers(messages: &[B]) -> Vec<i64> {
    messages
        .iter()
        .filter_map(|m| match m {
            B::DataRow(values) => Some(
                std::str::from_utf8(values[0].as_ref()?)
                    .ok()?
                    .parse()
                    .unwrap(),
            ),
            _ => None,
        })
        .collect()
}

fn wait_until(condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn server() -> Running {
    Running::new(Limits::default())
}

#[test]
fn startup_trusts_any_user_and_reports_parameters() {
    let server = server();
    let mut client = server.connect();
    let messages = client.start(&[("user", "ada")]);

    assert_eq!(messages[0], B::AuthenticationOk);
    let names: Vec<&str> = messages[1..]
        .iter()
        .map(|m| match m {
            B::ParameterStatus { name, value } => {
                assert_eq!(value, &format!("value of {name}"));
                name.as_str()
            }
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        names,
        [
            "server_version",
            "server_encoding",
            "client_encoding",
            "DateStyle",
            "TimeZone",
            "integer_datetimes",
            "standard_conforming_strings",
        ]
    );
    assert_eq!(client.status, Status::Idle);
}

#[test]
fn the_database_name_defaults_to_the_user() {
    let server = server();
    for (parameters, names) in [
        (
            &[("user", "ann"), ("database", "mydb")][..],
            ["mydb", "ann"],
        ),
        (&[("user", "ann"), ("database", "")], ["ann", "ann"]),
        (&[], ["pipedb", "pipedb"]),
    ] {
        let mut client = server.connect();
        client.start(parameters);
        assert_eq!(client.query("WHO")[1..3], names.map(|name| row(&[name])));
    }
}

#[test]
fn encryption_requests_are_refused_then_startup_continues() {
    let server = server();
    let mut client = server.connect();
    for request in [
        StartupPhaseMessage::GssEncRequest,
        StartupPhaseMessage::SslRequest,
    ] {
        client.startup(request);
        let mut reply = [0];
        client.socket.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"N");
    }
    assert_eq!(client.start(&[("user", "ada")])[0], B::AuthenticationOk);
}

#[test]
fn newer_protocol_version_is_negotiated_down() {
    let server = server();
    let mut client = server.connect();
    client.startup(startup(&[("user", "ada"), ("_pq_.extra", "1")], 2));
    let messages = client.until_ready();

    let negotiate = B::NegotiateProtocolVersion {
        version: 196608,
        unrecognized_options: vec!["_pq_.extra".into()],
    };
    assert_eq!(messages[..2], [negotiate, B::AuthenticationOk]);
}

#[test]
fn unsupported_major_version_is_fatal() {
    let server = server();
    let mut client = server.connect();
    client.write(&[0, 0, 0, 8, 0, 2, 0, 0]);
    let error = client.assert_fatal("08P01");
    assert_eq!(error.message(), Some("Unsupported protocol version 2.0"));
}

#[test]
fn cancel_request_closes_the_connection() {
    let server = server();
    let mut client = server.connect();
    client.startup(StartupPhaseMessage::CancelRequest {
        process_id: 1,
        secret_key: 2,
    });
    assert_eq!(client.receive(), None);
}

#[test]
fn rows_are_sent_in_the_text_and_binary_formats() {
    let server = server();
    let mut client = server.client();
    let text = client.query("VALUES");
    let B::RowDescription(fields) = &text[0] else {
        panic!("expected a description")
    };
    let oids: Vec<_> = fields
        .iter()
        .map(|f| (f.type_oid, f.type_size, f.format))
        .collect();
    assert_eq!(
        oids,
        [
            (20, 8, 0),
            (701, 8, 0),
            (25, -1, 0),
            (16, 1, 0),
            (25, -1, 0)
        ]
    );
    let values = |values: [&[u8]; 4]| {
        B::DataRow(
            values
                .iter()
                .map(|v| Some(v.to_vec()))
                .chain([None])
                .collect(),
        )
    };
    assert_eq!(
        text[1..],
        [
            values([b"-7", b"2", "é".as_bytes(), b"t"]),
            complete("SELECT 1")
        ]
    );

    for (formats, expected) in [
        (
            vec![1],
            values([
                &(-7_i64).to_be_bytes(),
                &2.0_f64.to_be_bytes(),
                "é".as_bytes(),
                b"\x01",
            ]),
        ),
        (
            vec![1, 0, 0, 0, 0],
            values([&(-7_i64).to_be_bytes(), b"2", "é".as_bytes(), b"t"]),
        ),
    ] {
        let bind = F::Bind(Bind {
            result_formats: formats,
            ..Bind::default()
        });
        let replies = client.batch(&[parse("", "VALUES", &[]), bind, execute("", 0)]);
        assert_eq!(replies[2..], [expected, complete("SELECT 1")]);
    }
}

#[test]
fn described_portals_report_their_result_formats() {
    let server = server();
    let mut client = server.client();
    let bind = F::Bind(Bind {
        result_formats: vec![1],
        ..Bind::default()
    });
    let replies = client.batch(&[
        parse("s", "SELECT", &[]),
        describe(Target::Statement, "s"),
        bind_to("s", bind),
        describe(Target::Portal, ""),
    ]);
    let format = |m: &B| match m {
        B::RowDescription(fields) => fields[0].format,
        other => panic!("unexpected {other:?}"),
    };
    assert_eq!(replies[1], B::ParameterDescription(vec![]));
    assert_eq!((format(&replies[2]), format(&replies[4])), (0, 1));
}

/// The same Bind, for another statement.
fn bind_to(statement: &str, message: F) -> F {
    let F::Bind(bind) = message else {
        panic!("expected a Bind")
    };
    F::Bind(Bind {
        statement: statement.into(),
        ..bind
    })
}

#[test]
fn empty_queries() {
    let server = server();
    let mut client = server.client();
    for sql in ["", " ", ";", " ;; "] {
        assert_eq!(client.query(sql), [B::EmptyQueryResponse]);
    }
    assert_eq!(
        client.run(" ; ", &[], &[]),
        [B::ParseComplete, B::BindComplete, B::EmptyQueryResponse]
    );
}

#[test]
fn an_error_skips_the_remaining_statements_and_points_into_the_query() {
    let server = server();
    let mut client = server.client();
    let replies = client.query("INSERT; SYNTAX 3;INSERT");

    assert_eq!(replies[0], complete("INSERT 0 1"));
    let B::ErrorResponse(error) = &replies[1] else {
        panic!("expected an error")
    };
    assert_eq!(replies.len(), 2);
    // "INSERT;" is 7 characters, the statement starts there, and P counts from 1.
    assert_eq!(
        (error.message(), error.field('P')),
        (Some("bad"), Some("11"))
    );
    assert_eq!(server.script.ran.lock().unwrap().len(), 2);
}

#[test]
fn every_code_has_a_sqlstate() {
    use pipedb::pg::server::sqlstate;

    for (code, state) in [
        (Code::Internal, "XX000"),
        (Code::Locked, "57P01"),
        (Code::TableExists, "42P07"),
        (Code::TableNotFound, "42P01"),
        (Code::SchemaInvalid, "42000"),
        (Code::ValueInvalid, "22000"),
        (Code::DataCorrupt, "XX001"),
        (Code::PartWriteFailed, "58030"),
        (Code::ParamCount, "42P02"),
        (Code::SqlSyntax, "42601"),
        (Code::SqlUnsupported, "0A000"),
    ] {
        assert_eq!(sqlstate(code), state);
    }
}

#[test]
fn an_error_while_reading_rows_follows_the_rows_already_sent() {
    let server = server();
    let mut client = server.client();
    for replies in [client.query("BROKEN"), client.run("BROKEN", &[], &[])] {
        assert_eq!(replies[replies.len() - 2], row(&["1"]));
        assert_eq!(errors(&replies), [("XX001", "column file is corrupt")]);
    }
    assert_eq!(client.query("COMMIT"), [complete("COMMIT")]);
}

#[test]
fn unexpected_errors_and_panics_are_logged_and_hidden() {
    let server = server();
    let mut client = server.client();
    let hidden = [("XX000", "Internal error; see the server log")];
    for sql in ["IO", "PANIC"] {
        assert_eq!(errors(&client.query(sql)), hidden);
        assert!(
            server
                .logged()
                .contains(&format!("Query failed: {sql}\nsecret detail"))
        );
        assert_eq!(client.query("COMMIT"), [complete("COMMIT")]);
    }
    // The log has the SQL of the request's own statement.
    client.batch(&[parse("one", "IO", &[]), parse("two", "SELECT", &[])]);
    assert_eq!(
        errors(&client.batch(&[bind("", "one", &[]), execute("", 0)])),
        hidden
    );
    assert!(
        server
            .logged()
            .contains(&"Execute failed: IO\nsecret detail".to_owned())
    );
}

#[test]
fn a_closed_database_ends_the_connection() {
    let server = server();
    let mut client = server.client();
    client.send(&[F::Query {
        sql: "LOCKED".into(),
    }]);
    let error = client.assert_fatal("57P01");
    assert_eq!(error.message(), Some("Database is closed: d"));

    let mut client = server.client();
    client.send(&[
        parse("", "LOCKED", &[]),
        bind("", "", &[]),
        execute("", 0),
        F::Sync,
    ]);
    assert_eq!(client.receive(), Some(B::ParseComplete));
    assert_eq!(client.receive(), Some(B::BindComplete));
    client.assert_fatal("57P01");
}

#[test]
fn parameters_are_decoded_by_their_types() {
    let server = server();
    let mut client = server.client();
    let replies = client.run(
        "PARAMS int float str bool",
        &["1", "2.5", "é", "t", "x"],
        &[0, 705, 0, 0, 25],
    );
    // The fifth parameter is declared by the client, and the SQL does not use it.
    assert_eq!(
        replies[2..],
        [
            row(&["Int(1)"]),
            row(&["Float(2.5)"]),
            row(&["Str(\"é\")"]),
            row(&["Bool(true)"]),
            complete("SELECT 4"),
        ]
    );
    // A whole float becomes an int where the SQL needs one.
    for oid in [1700, 701] {
        assert_eq!(
            client.run("PARAMS int", &["5"], &[oid])[2],
            row(&["Int(5)"])
        );
        assert_eq!(
            client.run("PARAMS int", &["5.5"], &[oid])[2],
            row(&["Float(5.5)"])
        );
    }
}

#[test]
fn declared_parameter_types() {
    let server = server();
    let mut client = server.client();
    for (sql, declared, described) in [
        ("PARAMS float", &[23][..], &[23][..]),
        ("PARAMS float", &[0], &[701]),
        ("PARAMS int float", &[705, 1700], &[20, 1700]),
        ("PARAMS bool int", &[16], &[16, 20]),
        ("PARAMS", &[0, 20], &[25, 20]),
    ] {
        let replies = client.batch(&[parse("", sql, declared), describe(Target::Statement, "")]);
        assert_eq!(replies[1], B::ParameterDescription(described.to_vec()));
    }
    assert_eq!(
        errors(&client.batch(&[parse("", "PARAMS int", &[1082])])),
        [("0A000", "Parameter $1 has unsupported type OID 1082")]
    );
    let replies = client.batch(&[parse("", "BEGIN", &[]), describe(Target::Statement, "")]);
    assert_eq!(replies[1..], [B::ParameterDescription(vec![]), B::NoData]);
}

#[test]
fn bad_binds() {
    let server = server();
    let mut client = server.client();
    let one = |param: &[u8]| Bind {
        params: vec![Some(param.to_vec())],
        ..Bind::default()
    };
    for (message, state, text) in [
        (
            Bind::default(),
            "08P01",
            "Statement takes 1 parameters, got 0",
        ),
        (
            Bind {
                params: vec![None],
                ..Bind::default()
            },
            "0A000",
            "Parameter $1 is NULL: not supported",
        ),
        (one(b"1.5"), "22P02", "Parameter $1 is not a valid int"),
        (
            one(b"9223372036854775808"),
            "22003",
            "Parameter $1 is out of range for its type",
        ),
        (
            one(b"1\0"),
            "22021",
            "Parameter $1 is not valid text: NUL in text",
        ),
        (
            one(b"\xff"),
            "22021",
            "Parameter $1 is not valid text: invalid start byte",
        ),
        (
            Bind {
                param_formats: vec![1],
                ..one(&[0; 7])
            },
            "22P03",
            "Parameter $1 is not a valid int",
        ),
        (
            Bind {
                result_formats: vec![0, 0],
                ..one(b"1")
            },
            "08P01",
            "Bind message has 2 result formats but the statement returns 1 columns",
        ),
    ] {
        let replies = client.batch(&[
            parse("", "PARAMS int", &[]),
            F::Bind(message),
            execute("", 0),
        ]);
        assert_eq!(errors(&replies), [(state, text)]);
    }
    let binary = Bind {
        param_formats: vec![1],
        ..one(&[0; 8])
    };
    let replies = client.batch(&[parse("", "PARAMS float", &[1700]), F::Bind(binary)]);
    assert_eq!(
        errors(&replies),
        [(
            "0A000",
            "Parameter $1 has no binary format for type OID 1700"
        )]
    );
}

#[test]
fn names_of_statements_and_portals() {
    let server = server();
    let mut client = server.client();
    let missing = only_error(client.batch(&[bind("", "it's", &[])]));
    assert_eq!(
        missing.message(),
        Some("Prepared statement \"it's\" does not exist")
    );
    assert_eq!(sqlstate(client.batch(&[execute("p", 0)])), "34000");
    assert_eq!(
        sqlstate(client.batch(&[describe(Target::Portal, "p")])),
        "34000"
    );

    client.batch(&[parse("s", "SELECT", &[])]);
    assert_eq!(sqlstate(client.batch(&[parse("s", "BEGIN", &[])])), "42P05");
    for _ in 0..2 {
        let replies = client.batch(&[bind("", "s", &[]), execute("", 0)]);
        assert_eq!(numbers(&replies), [0, 1, 2, 3, 4]);
    }
    let closed = client.batch(&[close(Target::Statement, "s"), close(Target::Portal, "none")]);
    assert_eq!(closed, [B::CloseComplete, B::CloseComplete]);
    assert_eq!(sqlstate(client.batch(&[bind("", "s", &[])])), "26000");

    // A simple Query drops the unnamed statement.
    client.batch(&[parse("", "SELECT", &[])]);
    client.query("COMMIT");
    assert_eq!(sqlstate(client.batch(&[bind("", "", &[])])), "26000");
}

#[test]
fn a_parse_that_fails_leaves_no_statement() {
    let server = server();
    let mut client = server.client();
    for (sql, state) in [("MISSING", "42P01"), ("SYNTAX 0", "42601")] {
        client.batch(&[parse("", "SELECT", &[])]);
        assert_eq!(sqlstate(client.batch(&[parse("", sql, &[])])), state);
        assert_eq!(sqlstate(client.batch(&[bind("", "", &[])])), "26000");
    }
}

#[test]
fn execute_row_limit_suspends_the_portal() {
    let server = server();
    let mut client = server.client();
    let replies = client.batch(&[
        parse("", "SELECT", &[]),
        bind("", "", &[]),
        execute("", 2),
        execute("", 2),
        execute("", 2),
        execute("", 2),
    ]);
    let n = |a: &str| row(&[a]);
    assert_eq!(
        replies[2..],
        [
            n("0"),
            n("1"),
            B::PortalSuspended,
            n("2"),
            n("3"),
            B::PortalSuspended,
            n("4"),
            complete("SELECT 1"),
            complete("SELECT 0"),
        ]
    );
    // Exactly the rows that are left still suspends.
    let replies = client.batch(&[
        bind("", "", &[]),
        execute("", 5),
        execute("", 0),
        execute("", -1),
    ]);
    assert_eq!(
        replies[6..],
        [
            B::PortalSuspended,
            complete("SELECT 0"),
            complete("SELECT 0")
        ]
    );
}

#[test]
fn portals_end_at_sync_unless_in_a_block() {
    let server = server();
    let mut client = server.client();
    client.batch(&[
        parse("s", "SELECT", &[]),
        bind("p", "s", &[]),
        execute("p", 1),
    ]);
    assert_eq!(sqlstate(client.batch(&[execute("p", 1)])), "34000");

    client.run("BEGIN", &[], &[]);
    assert_eq!(client.status, Status::Block);
    assert_eq!(
        numbers(&client.batch(&[bind("p", "s", &[]), execute("p", 1)])),
        [0]
    );
    assert_eq!(numbers(&client.batch(&[execute("p", 1)])), [1]);
    assert_eq!(sqlstate(client.batch(&[bind("p", "s", &[])])), "42P03");
    // That error ended the open portals, but not the block.
    assert_eq!(sqlstate(client.batch(&[execute("p", 1)])), "34000");
    assert_eq!(client.status, Status::Block);

    client.batch(&[bind("p", "s", &[]), execute("p", 1)]);
    client.query("COMMIT; BEGIN");
    assert_eq!(sqlstate(client.batch(&[execute("p", 0)])), "34000");
    client.query("ROLLBACK");
    assert_eq!(client.status, Status::Idle);
}

#[test]
fn a_portal_never_inserts_twice() {
    let server = server();
    let mut client = server.client();
    let replies = client.batch(&[
        parse("", "INSERT", &[]),
        bind("", "", &[]),
        execute("", 0),
        execute("", 0),
    ]);
    assert_eq!(replies[2], complete("INSERT 0 1"));
    assert_eq!(errors(&replies), [("55000", "Portal '' has already run")]);
    assert_eq!(*server.script.ran.lock().unwrap(), ["INSERT"]);
}

#[test]
fn an_error_mid_batch_skips_to_sync_and_sends_one_ready() {
    let server = server();
    let mut client = server.client();
    client.send(&[
        parse("", "PARAMS int", &[]),
        bind("", "", &[b"one"]),
        execute("", 0),
        F::Flush,
        F::Query {
            sql: "INSERT".into(),
        },
        parse("", "INSERT", &[]),
        bind("", "", &[]),
        execute("", 0),
        F::Sync,
        F::Query {
            sql: "COMMIT".into(),
        },
    ]);
    let replies = client.until_ready();
    assert_eq!(replies[0], B::ParseComplete);
    assert_eq!(
        errors(&replies),
        [("22P02", "Parameter $1 is not a valid int")]
    );
    assert_eq!(client.until_ready(), [complete("COMMIT")]);
    assert_eq!(*server.script.ran.lock().unwrap(), ["COMMIT"]);
}

#[test]
fn errors_and_flushed_replies_arrive_before_sync() {
    let server = server();
    let mut client = server.client();
    client.send(&[execute("missing", 0)]);
    assert!(matches!(client.receive(), Some(B::ErrorResponse(_))));
    assert_eq!(client.batch(&[]), []);
    client.send(&[parse("", "SELECT", &[]), F::Flush]);
    assert_eq!(client.receive(), Some(B::ParseComplete));
    assert_eq!(client.batch(&[]), []);
}

#[test]
fn deallocate_drops_prepared_statements() {
    let server = server();
    let mut client = server.client();
    for extended in [false, true] {
        let run = |client: &mut Client, sql: &str| {
            if extended {
                client.run(sql, &[], &[])
            } else {
                client.query(sql)
            }
        };
        for name in ["one", "two"] {
            client.batch(&[parse(name, "SELECT", &[])]);
        }
        assert_eq!(
            run(&mut client, "DEALLOCATE one").last(),
            Some(&complete("DEALLOCATE"))
        );
        assert_eq!(
            sqlstate(client.batch(&[describe(Target::Statement, "one")])),
            "26000"
        );
        assert_eq!(errors(&run(&mut client, "DEALLOCATE one"))[0].0, "26000");
        assert_eq!(client.batch(&[describe(Target::Statement, "two")]).len(), 2);
        assert_eq!(
            run(&mut client, "DEALLOCATE ALL").last(),
            Some(&complete("DEALLOCATE ALL"))
        );
        assert_eq!(
            sqlstate(client.batch(&[describe(Target::Statement, "two")])),
            "26000"
        );
    }
}

#[test]
fn client_encodings() {
    let server = server();
    for encoding in ["UTF8", "'utf-8'", "SQL_ASCII", "Unicode"] {
        let mut client = server.connect();
        client.start(&[("user", "ada"), ("client_encoding", encoding)]);
    }
    let mut client = server.connect();
    client.startup(startup(&[("client_encoding", "LATIN1")], 0));
    let error = client.assert_fatal("0A000");
    let refused = "Client encoding 'LATIN1' is not supported; use UTF8";
    assert_eq!(error.message(), Some(refused));

    let mut client = server.client();
    let error = only_error(client.query("COMMIT; SET LATIN1").split_off(1));
    assert_eq!(
        (error.message(), error.field('P')),
        (Some(refused), Some("8"))
    );
    assert_eq!(
        errors(&client.run("SET LATIN1", &[], &[])),
        [("0A000", refused)]
    );
    for sql in ["SET utf-8", "SET default"] {
        assert_eq!(client.query(sql), [complete("SET")]);
    }
}

#[test]
fn pipelined_and_split_messages() {
    let server = server();
    let mut client = server.client();
    let data = [
        F::Query {
            sql: "BEGIN".into(),
        },
        F::Query {
            sql: "COMMIT".into(),
        },
    ]
    .map(|m| m.encode().unwrap())
    .concat();
    client.write(&data[..data.len() - 5]);
    assert_eq!(client.until_ready(), [complete("BEGIN")]);
    client.write(&data[data.len() - 5..]);
    assert_eq!(client.until_ready(), [complete("COMMIT")]);
}

#[test]
fn a_result_larger_than_the_send_buffer() {
    let server = server();
    let mut client = server.client();
    let replies = client.query("BIG 500");
    assert_eq!(replies.len(), 502);
    assert_eq!(replies[501], complete("SELECT 500"));
}

#[test]
fn a_malformed_message_keeps_the_connection() {
    let server = server();
    let mut client = server.client();
    client.write(b"Q\x00\x00\x00\x06\xff\x00");
    assert_eq!(sqlstate(client.until_ready()), "08P01");
    // Outside a Query or Sync, the rest of the batch is skipped.
    client.write(b"H\x00\x00\x00\x05x");
    client.send(&[F::Query {
        sql: "INSERT".into(),
    }]);
    assert_eq!(sqlstate(client.batch(&[])), "08P01");
    assert_eq!(client.query("COMMIT"), [complete("COMMIT")]);
}

#[test]
fn broken_framing_is_fatal() {
    let server = server();
    let mut client = server.client();
    client.write(b"!");
    let error = client.assert_fatal("08P01");
    assert_eq!(error.message(), Some("Unknown frontend message type b'!'"));
}

#[test]
fn the_error_for_an_oversized_query_survives_the_rest_of_the_query() {
    let server = server();
    let mut client = server.client();
    let size = MAX_LARGE_MESSAGE_LENGTH + 1;
    client.write(
        &[
            b"Q".as_slice(),
            &size.to_be_bytes(),
            &vec![0; size as usize - 4],
        ]
        .concat(),
    );
    client.assert_fatal("08P01");
}

/// Close with a reset rather than the usual end of stream.
#[cfg(unix)]
fn reset(socket: TcpStream) {
    use std::os::fd::AsRawFd;

    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: the descriptor is open, and the option is a `linger` of the size given.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            std::ptr::from_ref(&linger).cast(),
            std::mem::size_of_val(&linger) as libc::socklen_t,
        )
    };
    assert_eq!(result, 0);
    drop(socket);
}

#[cfg(unix)]
#[test]
fn clients_that_reset_the_connection_at_once_are_ignored() {
    let server = server();
    for _ in 0..50 {
        reset(TcpStream::connect(("127.0.0.1", server.port)).unwrap());
    }

    assert_eq!(server.client().query("COMMIT"), [complete("COMMIT")]);
    // A reset connection is at most a disconnect, which only the debug log has.
    let others: Vec<_> = server
        .logged()
        .into_iter()
        .filter(|line| !line.contains(") disconnected: "))
        .collect();
    assert_eq!(others, ["Query: COMMIT"]);
}

#[test]
fn terminate_and_disconnects_leave_the_server_running() {
    let server = server();
    let mut client = server.client();
    client.send(&[F::Terminate]);
    assert_eq!(client.receive(), None);
    drop(server.connect());
    let mut abrupt = server.client();
    abrupt.write(b"Q\x00");
    abrupt.socket.shutdown(Shutdown::Both).unwrap();

    assert_eq!(server.client().query("COMMIT"), [complete("COMMIT")]);
    wait_until(|| {
        server
            .logged()
            .iter()
            .filter(|l| l.ends_with("end of stream"))
            .count()
            >= 2
    });
    assert!(
        server
            .logged()
            .iter()
            .any(|l| l.starts_with("Client ('127.0.0.1', "))
    );
}

#[test]
fn a_client_that_never_starts_is_disconnected() {
    let server = Running::new(Limits {
        startup_timeout: Duration::from_millis(50),
        ..Limits::default()
    });
    assert_eq!(server.connect().receive(), None);
    wait_until(|| {
        server
            .logged()
            .iter()
            .any(|l| l.ends_with("disconnected: timed out"))
    });

    let mut client = server.client();
    std::thread::sleep(Duration::from_millis(100)); // the time limit ends with the startup
    assert_eq!(client.query("COMMIT"), [complete("COMMIT")]);
}

#[test]
fn connections_over_the_limit_are_refused() {
    let server = Running::new(Limits {
        max_connections: 2,
        ..Limits::default()
    });
    let mut one = server.client();
    let _two = server.client();
    let mut three = server.connect();
    three.startup(startup(&[("user", "ada")], 0));
    let error = three.assert_fatal("53300");
    assert_eq!(error.message(), Some("Too many connections"));

    one.send(&[F::Terminate]);
    assert_eq!(one.receive(), None);
    // Its place is free again once its thread ends.
    wait_until(|| {
        let mut client = server.connect();
        client.startup(startup(&[("user", "ada")], 0));
        client.receive() == Some(B::AuthenticationOk)
    });
}

#[test]
fn connections_that_never_start_are_limited_too() {
    let server = Running::new(Limits {
        max_connections: 1,
        extra_connections: 1,
        ..Limits::default()
    });
    let mut waiting = [server.connect(), server.connect()];
    assert_eq!(server.connect().receive(), None);
    waiting[0].start(&[("user", "ada")]);
}

#[test]
fn closing_the_server_disconnects_idle_clients() {
    let mut server = server();
    let mut started = server.client();
    let mut silent = server.connect();
    silent.startup(StartupPhaseMessage::SslRequest); // so that it is surely accepted
    silent.socket.read_exact(&mut [0]).unwrap();
    assert_eq!(server.stop(), 0);

    for client in [&mut started, &mut silent] {
        let error = client.assert_fatal("57P01");
        assert_eq!(error.message(), Some("The server is shutting down"));
    }
}

#[test]
fn closing_the_server_lets_a_statement_finish_but_starts_no_other() {
    for queries in [&["SLOW", "INSERT"][..], &["SLOW; INSERT"]] {
        let mut server = server();
        let mut client = server.client();
        let messages: Vec<F> = queries
            .iter()
            .map(|q| F::Query { sql: q.to_string() })
            .collect();
        client.send(&messages);
        let script = server.script.clone();
        script.entered.wait();
        // Let SLOW go on only once the Server is closing: the idle client hears of it first.
        let mut idle = server.client();
        let release = script.clone();
        let watcher = std::thread::spawn(move || {
            idle.assert_fatal("57P01");
            release.release.open();
        });
        server.stop();
        watcher.join().unwrap();

        assert_eq!(client.receive(), Some(complete("INSERT 0 2")));
        if queries.len() == 2 {
            assert_eq!(client.receive(), Some(B::ReadyForQuery(Status::Idle)));
        }
        client.assert_fatal("57P01");
        assert_eq!(
            *script.ran.lock().unwrap(),
            [queries[0].split(' ').next().unwrap()]
        );
    }
}

#[test]
fn closing_the_server_gives_up_on_a_client_that_does_not_read() {
    let mut server = Running::new(Limits {
        close_timeout: Duration::from_millis(100),
        ..Limits::default()
    });
    let mut client = server.client();
    client.send(&[F::Query {
        sql: "BIG 20000".into(),
    }]);
    client.socket.read_exact(&mut [0]).unwrap();
    let start = Instant::now();
    assert_eq!(server.stop(), 0);
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn the_debug_log_has_every_run_of_a_statement() {
    let server = server();
    let mut client = server.client();
    client.query("SELECT");
    client.batch(&[parse("s", "SELECT", &[])]);
    // One run, read in two batches.
    client.batch(&[bind("", "s", &[]), execute("", 1), execute("", 0)]);
    client.batch(&[bind("", "s", &[]), execute("", 0)]);
    assert_eq!(
        server.logged(),
        [
            "Query: SELECT",
            "Parse: SELECT",
            "Execute: SELECT",
            "Execute: SELECT"
        ]
    );
}

#[test]
fn text_format_decode() {
    use Value::{Bool, Float, Int, Str};

    for (data, oid, value) in [
        (&b" -7 "[..], 20, Int(-7)),
        (b"+007\n", 20, Int(7)),
        (b"-32768", 21, Int(-32768)),
        (b"4294967295", 26, Int(4294967295)),
        (b"1e3", 701, Float(1000.0)),
        (b"-Infinity", 701, Float(f64::NEG_INFINITY)),
        (b" .5 ", 700, Float(0.5)),
        (b"9007199254740993", 1700, Int(9007199254740993)),
        (b"5.00", 1700, Int(5)),
        (b"1.5e1", 1700, Int(15)),
        (b"100e-2", 1700, Int(1)),
        (b"-0.0", 1700, Int(0)),
        (b"\x1c5", 1700, Int(5)),
        (b"-9223372036854775808", 1700, Int(i64::MIN)),
        (b"9223372036854775808", 1700, Float(2.0_f64.powi(63))),
        (b"0.1", 1700, Float(0.1)),
        (b"TRUE", 16, Bool(true)),
        (b"0", 16, Bool(false)),
        (b"\xc2\xa0ye\x1f", 16, Bool(true)),
        (b" x ", 25, Str(" x ".into())),
    ] {
        assert_eq!(TextFormat::decode(data, oid), Ok(value), "{data:?}");
    }
}

#[test]
fn text_format_decode_rejects_bad_values() {
    use DecodeError::{Encoding, Malformed, OutOfRange};

    let long = "1".repeat(4301);
    for (data, oid, error) in [
        (&b""[..], 20, Malformed),
        (b"1_0", 20, Malformed),
        ("\u{661}".as_bytes(), 20, Malformed),
        (b"\x1c1", 20, Malformed),
        (long.as_bytes(), 20, Malformed),
        (b"x", 701, Malformed),
        (b"x", 1700, Malformed),
        (b"sNaN", 1700, Malformed),
        (b"1e99999999999999999999", 1700, Malformed),
        (b"\x1c1.5", 1700, Malformed),
        (b"o", 16, Malformed),
        (b"\xff", 25, Encoding("invalid start byte")),
        (b"\xe2\x82", 25, Encoding("unexpected end of data")),
        (b"\xe2A", 25, Encoding("invalid continuation byte")),
        (b"\xed\xa0\x80", 25, Encoding("invalid continuation byte")),
        (b"\xc0\xaf", 25, Encoding("invalid start byte")),
        (b"a\0b", 25, Encoding("NUL in text")),
        (b"32768", 21, OutOfRange),
        (b"2147483648", 23, OutOfRange),
        (b"-1", 26, OutOfRange),
        (b"9223372036854775808", 20, OutOfRange),
        (
            b"100000000000000000000000000000000000000000",
            20,
            OutOfRange,
        ),
        (b"1e400", 701, OutOfRange),
        (b"-1e999999999", 1700, OutOfRange),
    ] {
        assert_eq!(TextFormat::decode(data, oid), Err(error), "{data:?}");
    }
}

#[test]
fn text_format_encode() {
    for (value, text) in [
        (Value::Bool(true), "t"),
        (Value::Bool(false), "f"),
        (Value::Int(-7), "-7"),
        (Value::Float(2.0), "2"),
        (Value::Float(-0.5), "-0.5"),
        (Value::Float(-0.0), "-0"),
        (Value::Float(100.0), "100"),
        (Value::Float(123.456), "123.456"),
        (Value::Float(0.0001), "0.0001"),
        (Value::Float(1e-7), "1e-07"),
        (Value::Float(-1.5e-5), "-1.5e-05"),
        (Value::Float(1e15), "1000000000000000"),
        (Value::Float(1e16), "1e+16"),
        (Value::Float(1e300), "1e+300"),
        (Value::Float(5e-324), "5e-324"),
        // Exact ties go to the even digit.
        (
            Value::Float(f64::from_bits(0x430c6bf526340002)),
            "1000000000000000.2",
        ),
        (Value::Float(2.0_f64.powi(-25)), "2.9802322387695312e-08"),
        (Value::Float(f64::MAX), "1.7976931348623157e+308"),
        (Value::Float(f64::INFINITY), "inf"),
        (Value::Float(f64::NEG_INFINITY), "-inf"),
        (Value::Float(-f64::NAN), "nan"),
        (Value::Str("é".into()), "é"),
    ] {
        assert_eq!(TextFormat::encode(&value), Some(text.as_bytes().to_vec()));
    }
    assert_eq!(TextFormat::encode(&Value::Null), None);
    assert_eq!(BinaryFormat::encode(&Value::Null), None);
}

#[test]
fn binary_format_decode() {
    for (data, oid, value) in [
        (&2_i64.to_be_bytes()[..], 20, Value::Int(2)),
        (&(-2_i32).to_be_bytes(), 23, Value::Int(-2)),
        (&2_i16.to_be_bytes(), 21, Value::Int(2)),
        (&u32::MAX.to_be_bytes(), 26, Value::Int(u32::MAX.into())),
        ("é".as_bytes(), 25, Value::Str("é".into())),
        (&2.0_f64.to_be_bytes(), 701, Value::Float(2.0)),
        (&2.0_f32.to_be_bytes(), 700, Value::Float(2.0)),
        (b"\x00", 16, Value::Bool(false)),
        (b"\x02", 16, Value::Bool(true)),
    ] {
        assert!(BinaryFormat::supports(oid));
        assert_eq!(BinaryFormat::decode(data, oid), Ok(value));
    }
    assert!(!BinaryFormat::supports(1700));
    assert_eq!(BinaryFormat::decode(&[], 16), Err(DecodeError::Malformed));
}

#[test]
fn the_server_listens_on_loopback_only() {
    let script = Arc::new(Script::default());
    let server = Server::bind(script, 0, Limits::default(), Log::new(false, |_| {})).unwrap();
    assert!(server.address().ip().is_loopback());
}
