//! Records sent over HTTP: acknowledged once they are staged, then delivered or rejected exactly
//! once, whatever fails or crashes.

mod common;
#[allow(dead_code)]
mod stream_harness;

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::{Faults, records, rows};
use pipedb::core::database::Database;
use pipedb::core::staging::Staging;
use pipedb::error::Code;
use pipedb::pg::catalog::Session;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use pipedb::types::Value;
use serde_json::{Value as Json, json};
use stream_harness::*;

const TOKEN: &str = "a-token-for-the-tests";
const STAGED: &str = "SELECT record FROM ingest_in_staged";
const REJECTED: &str = "SELECT staged_id, reason, record FROM ingest_in_rejected";

fn create_events(data: &Path) {
    let db = Database::open(data).unwrap();
    let sql = "CREATE TABLE events (id BIGINT, value TEXT) ORDER BY (id)";
    db.execute(sql, &[], &Session::default()).unwrap();
    close(db);
}

fn output(command: &mut Command) -> Output {
    let command = command.stdout(Stdio::piped()).stderr(Stdio::piped());
    spawn(command).wait_with_output().unwrap()
}

/// Serve `dir`/data, whose target `in` is the Table `events`.
fn serve(dir: &Path, paused: bool) -> Serving {
    fs::write(dir.join("token"), TOKEN).unwrap();
    let config = json!({
        "listen": "127.0.0.1:0", "token_file": "token", "targets": {"in": "events"},
        "paused": paused,
    });
    fs::write(dir.join("ingest.json"), config.to_string()).unwrap();
    Serving::start_with(dir, &["--ingest", "ingest.json"])
}

/// Send bytes, and return the status and the body of the answer.
fn send(server: &Serving, request: &[u8]) -> (u16, Json) {
    let mut stream = TcpStream::connect(server.api.as_ref().unwrap()).unwrap();
    stream.set_read_timeout(Some(DEADLINE)).unwrap();
    stream.write_all(request).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let answer = answer
        .strip_prefix("HTTP/1.1 100 Continue\r\n\r\n")
        .unwrap_or(&answer);
    let (head, body) = answer.split_once("\r\n\r\n").expect(answer);
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

fn request(target: &str, token: &str, body: &str) -> Vec<u8> {
    format!(
        "POST /v1/ingest/{target} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn post(server: &Serving, body: &str) -> (u16, Json) {
    send(server, &request("in", TOKEN, body))
}

/// Send a record that must be acknowledged, and return its ID.
fn staged(server: &Serving, body: &str) -> String {
    let (status, answer) = post(server, body);
    assert_eq!((status, &answer["status"]), (202, &json!("staged")));
    answer["id"].to_string()
}

fn event(id: i64) -> String {
    format!(r#"{{"id": {id}, "value": "v{id}"}}"#)
}

fn sorted(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.sort();
    rows
}

#[test]
fn staged_records_survive_a_kill_and_are_delivered_once() {
    let dir = tempfile::tempdir().unwrap();
    create_events(&dir.path().join("data"));
    let server = serve(dir.path(), true);
    let mut bodies = vec![event(1), event(1), event(2)];
    let bad = [
        (
            r#"{"id": "x", "value": "v"}"#,
            "Field 'id': Expected int, got str",
        ),
        (r#"{"id": 9}"#, "Record has no field 'value'"),
        (
            r#"{"id": 9, "value": "v9", "more": null}"#,
            "Record has an unknown field 'more'",
        ),
    ];
    bodies.extend(bad.map(|(body, _)| body.to_owned()));
    bodies.push(event(3));
    let ids: Vec<String> = bodies.iter().map(|body| staged(&server, body)).collect();

    // Acknowledged, and not delivered. More Parts than a merge needs, and it leaves them alone.
    thread::sleep(Duration::from_millis(2500));
    let mut client = server.client();
    let waiting = client.query(STAGED).unwrap().concat();
    let sort = |mut texts: Vec<String>| {
        texts.sort();
        texts
    };
    assert_eq!(sort(waiting), sort(bodies));
    assert!(client.ids("events").is_empty());
    assert!(client.query(REJECTED).unwrap().is_empty());
    server.kill();

    let server = serve(dir.path(), false);
    let mut client = server.client();
    let mut expected = BTreeMap::from([(1, 2), (2, 1), (3, 1)]);
    until("the staged rows", || {
        (client.ids("events") == expected).then_some(())
    });
    let rejected: Vec<Vec<String>> = bad
        .iter()
        .zip(&ids[3..])
        .map(|((body, reason), id)| vec![id.clone(), reason.to_string(), body.to_string()])
        .collect();
    until("the end of the batch", || {
        client.query(STAGED).unwrap().is_empty().then_some(())
    });
    assert_eq!(
        sorted(client.query(REJECTED).unwrap()),
        sorted(rejected.clone())
    );

    // A rejection alone in its batch, then a restart, and delivery without the API.
    let alone = staged(&server, "{}");
    until("the rejection", || {
        (client.query(REJECTED).unwrap().len() == 4).then_some(())
    });
    server.kill();
    let server = Serving::start(dir.path());
    let mut client = server.client();
    let sql = "INSERT INTO ingest_in_staged (received_at, record) VALUES (1, '{\"id\":4,\"value\":\"v4\"}')";
    client.query(sql).unwrap();
    client.wait_for("events", 4..5);
    expected.insert(4, 1);
    assert_eq!(client.ids("events"), expected);
    let found = client.query(REJECTED).unwrap();
    assert_eq!(found.len(), 4);
    assert!(found.iter().any(|row| row[0] == alone));
}

#[test]
fn refused_requests_stage_nothing() {
    let dir = tempfile::tempdir().unwrap();
    create_events(&dir.path().join("data"));
    let server = serve(dir.path(), true);
    let good = event(1);
    let plain = |head: &str, body: &str| {
        format!("{head}\r\nAuthorization: Bearer {TOKEN}\r\n\r\n{body}").into_bytes()
    };
    let unauthorized = String::from_utf8(request("in", TOKEN, &good)).unwrap();
    let unauthorized = unauthorized.replace(&format!("Authorization: Bearer {TOKEN}\r\n"), "");
    let big = format!(r#"{{"id": 1, "value": "{}"}}"#, "x".repeat(1024 * 1024));
    for (request, status, what) in [
        (unauthorized.into_bytes(), 401, "no token"),
        (request("in", "", &good), 401, "an empty token"),
        (
            request("in", "a-token-for-the-test", &good),
            401,
            "part of the token",
        ),
        (
            request("other", "wrong", &good),
            401,
            "a wrong token hides the targets",
        ),
        (request("other", TOKEN, &good), 404, "an unknown target"),
        (
            request("events", TOKEN, &good),
            404,
            "a Table that is no target",
        ),
        (request("in/", TOKEN, &good), 404, "a longer path"),
        (plain("GET /v1/ingest/in HTTP/1.1", ""), 405, "a GET"),
        (plain("GET / HTTP/1.1", ""), 404, "another path"),
        (
            plain("POST /v1/ingest/in HTTP/1.1", &good),
            411,
            "no length",
        ),
        (
            plain(
                "POST /v1/ingest/in HTTP/1.1\r\nContent-Length: 4\r\nTransfer-Encoding: chunked",
                "0\r\n\r\n",
            ),
            411,
            "a chunked body",
        ),
        (request("in", TOKEN, &big), 413, "a big record"),
        (request("in", TOKEN, ""), 400, "an empty body"),
        (request("in", TOKEN, "[1]"), 400, "a list"),
        (request("in", TOKEN, "{\"id\": 1"), 400, "half an object"),
        (
            request("in", TOKEN, &format!("{good}{good}")),
            400,
            "two objects",
        ),
        (b"\x16\x03\x01 not HTTP\r\n\r\n".to_vec(), 400, "no HTTP"),
    ] {
        let (answered, body) = send(&server, &request);
        assert_eq!(answered, status, "{what}: {body}");
        assert!(
            body["error"].is_string() && body.get("status").is_none(),
            "{what}"
        );
    }
    // A client that goes away in the middle of its record.
    let half = request("in", TOKEN, &good);
    let mut stream = TcpStream::connect(server.api.as_ref().unwrap()).unwrap();
    stream.write_all(&half[..half.len() - 1]).unwrap();
    drop(stream);
    assert!(server.client().query(STAGED).unwrap().is_empty());

    // The biggest record, from a client that waits to be told to send it.
    let most = 1024 * 1024 - r#"{"id": 1, "value": ""}"#.len();
    let biggest = format!(r#"{{"id": 1, "value": "{}"}}"#, "x".repeat(most));
    let waits = String::from_utf8(request("in", TOKEN, &biggest)).unwrap();
    let waits = waits.replacen("\r\n", "\r\nExpect: 100-continue\r\n", 1);
    assert_eq!(send(&server, waits.as_bytes()).0, 202);
}

/// The Parts of the Staging Table cannot be written, then those of the target.
#[test]
fn a_failed_save_is_not_acknowledged_and_a_failed_delivery_is_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    create_events(&data);
    let server = serve(dir.path(), false);
    let hide = |table: &str| {
        let parts = data.join("tables").join(table).join("parts");
        let hidden = parts.with_file_name("hidden");
        fs::rename(&parts, &hidden).unwrap();
        move || fs::rename(hidden, parts).unwrap()
    };
    let show = hide("ingest_in_staged");
    let (status, answer) = post(&server, &event(1));
    assert_eq!(status, 500);
    assert_eq!(answer, json!({"error": "The record could not be saved"}));
    show();
    assert!(server.logged("Could not stage a record for target 'in'"));

    let mut client = server.client();
    let show = hide("events");
    staged(&server, "{}");
    staged(&server, &event(2));
    until("a failed delivery", || {
        server
            .logged("Stream 'ingest_in' could not copy")
            .then_some(())
    });
    // It stays staged, and new records are still acknowledged.
    staged(&server, &event(3));
    assert!(client.query(STAGED).unwrap().len() >= 2);
    show();
    client.wait_for("events", 2..4);
    assert_eq!(client.ids("events"), each_once(2..4));
    until("the end of the batch", || {
        client.query(STAGED).unwrap().is_empty().then_some(())
    });
    assert_eq!(client.query(REJECTED).unwrap().len(), 1);
}

#[test]
fn a_server_with_a_bad_configuration_does_not_start() {
    let dir = tempfile::tempdir().unwrap();
    create_events(&dir.path().join("data"));
    fs::write(dir.path().join("token"), TOKEN).unwrap();
    for (listen, table, message) in [
        ("0.0.0.0:0", "events", "needs \"allow_remote\": true"),
        ("127.0.0.1:0", "none", "Table 'none' does not exist"),
    ] {
        let config = json!({"listen": listen, "token_file": "token", "targets": {"in": table}});
        fs::write(dir.path().join("ingest.json"), config.to_string()).unwrap();
        let output = output(
            Command::new(env!("CARGO_BIN_EXE_pipedb"))
                .args(["serve", "data", "--port", "0", "--ingest", "ingest.json"])
                .current_dir(dir.path()),
        );
        assert_eq!(output.status.code(), Some(1));
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains(message), "{error}");
    }
    let db = Database::open(&dir.path().join("data")).unwrap();
    assert!(db.streams().unwrap().is_empty());
}

/// Clients that connect and send nothing hold every place, until their time is up.
#[test]
fn idle_connections_are_bounded_in_number_and_time() {
    let dir = tempfile::tempdir().unwrap();
    create_events(&dir.path().join("data"));
    let server = serve(dir.path(), true);
    let connect = || {
        let stream = TcpStream::connect(server.api.as_ref().unwrap()).unwrap();
        stream.set_read_timeout(Some(DEADLINE)).unwrap();
        stream
    };
    let answer = |mut stream: TcpStream| {
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    };
    let idle: Vec<_> = (0..64).map(|_| connect()).collect();
    let refused = answer(connect());
    assert!(refused.starts_with("HTTP/1.1 503 "), "{refused}");
    for stream in idle {
        let late = answer(stream);
        assert!(late.starts_with("HTTP/1.1 408 "), "{late}");
    }
    until("a free place", || {
        (post(&server, &event(1)).0 == 202).then_some(())
    });
}

/// Ctrl-C ends the API too: at once when it is idle, and after a request in progress.
#[test]
fn an_interrupted_server_finishes_its_requests() {
    let dir = tempfile::tempdir().unwrap();
    create_events(&dir.path().join("data"));
    let idle = serve(dir.path(), false).interrupt();
    assert!(idle < Duration::from_secs(5), "{idle:?}");

    let server = serve(dir.path(), false);
    let whole = request("in", TOKEN, &event(1));
    let (first, last) = whole.split_at(whole.len() - 1);
    let mut stream = TcpStream::connect(server.api.as_ref().unwrap()).unwrap();
    stream.write_all(first).unwrap();
    // The API has taken the connection.
    thread::sleep(Duration::from_millis(300));
    let stopping = thread::spawn(move || server.interrupt());
    thread::sleep(Duration::from_millis(500));
    assert!(!stopping.is_finished());
    stream.write_all(last).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 202 "), "{answer}");
    drop(stream);
    stopping.join().unwrap();

    let server = serve(dir.path(), false);
    let ids = server.client().wait_for("events", 1..2);
    assert_eq!(ids, each_once(1..2));
}

/// The Server is killed while records arrive: whatever was acknowledged is delivered by the next Server.
#[test]
fn records_acknowledged_before_a_kill_are_all_delivered() {
    let dir = tempfile::tempdir().unwrap();
    create_events(&dir.path().join("data"));
    let next = Arc::new(AtomicI64::new(0));
    let mut acknowledged = Vec::new();
    for round in 0..3 {
        let server = serve(dir.path(), false);
        let api = server.api.clone().unwrap();
        let senders: Vec<_> = (0..4)
            .map(|_| {
                let (api, next) = (api.clone(), next.clone());
                thread::spawn(move || {
                    let mut ids = Vec::new();
                    loop {
                        let id = next.fetch_add(1, Ordering::SeqCst);
                        let body = if id % 3 == 0 { "{}".into() } else { event(id) };
                        let mut answer = String::new();
                        let sent = TcpStream::connect(&api).and_then(|mut stream| {
                            stream.write_all(&request("in", TOKEN, &body))?;
                            stream.read_to_string(&mut answer)
                        });
                        if sent.is_err() || !answer.starts_with("HTTP/1.1 202 ") {
                            return ids;
                        }
                        if id % 3 != 0 {
                            ids.push(id);
                        }
                    }
                })
            })
            .collect();
        thread::sleep(Duration::from_millis(900 + 130 * round));
        server.kill();
        for sender in senders {
            acknowledged.extend(sender.join().unwrap());
        }
    }
    assert!(acknowledged.len() > 10);
    let server = serve(dir.path(), false);
    let mut client = server.client();
    until("every record to be delivered", || {
        client.query(STAGED).unwrap().is_empty().then_some(())
    });
    let ids = client.ids("events");
    assert!(ids.values().all(|count| *count == 1), "{ids:?}");
    assert!(acknowledged.iter().all(|id| ids.contains_key(id)));
    let rejected = client.query(REJECTED).unwrap();
    let mut staged_ids: Vec<_> = rejected.iter().map(|row| &row[0]).collect();
    staged_ids.sort();
    staged_ids.dedup();
    assert_eq!(staged_ids.len(), rejected.len());
}

/// Four records, of which the second and the third are rejected.
fn stage_batch(db: &Database) -> Staging {
    let staging = db.ensure_ingestion("in", "events").unwrap();
    for body in [&event(1), "{}", "{}", &event(2)] {
        db.stage(&staging, body.to_owned()).unwrap();
    }
    staging
}

/// Each record of `stage_batch` has its outcome once, and nothing waits.
fn settled(db: &Database, staging: &Staging, what: &str) {
    until(what, || {
        (rows(db, staging.staged()).is_empty() && table_ids(db).len() == 2).then_some(())
    });
    thread::sleep(Duration::from_millis(300));
    assert_eq!(table_ids(db), each_once(1..3), "{what}");
    let rejected: Vec<Value> = rows(db, staging.rejected())
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert_eq!(rejected.len(), 2, "{what}: {rejected:?}");
    assert_ne!(rejected[0], rejected[1], "{what}");
}

/// Fail the first or the second time at each step of a batch. The first Operation of it records
/// the rejections, and the second inserts the rows.
#[test]
fn a_batch_that_fails_at_any_step_is_settled_once() {
    let check = |step: &'static str, nth: usize| {
        let what = format!("{step} {nth}");
        let dir = tempfile::tempdir().unwrap();
        create_events(dir.path());
        let faults = Faults::default();
        let db = Arc::new(faults.open(dir.path()));
        let staging = stage_batch(&db);
        let reached = AtomicUsize::new(0);
        let failed = Arc::new(AtomicBool::new(false));
        let hit = failed.clone();
        faults.fail(move |at| {
            let fails = at.name() == step && reached.fetch_add(1, Ordering::SeqCst) + 1 == nth;
            hit.fetch_or(fails, Ordering::SeqCst);
            fails
        });
        let _streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
        until(&what, || failed.load(Ordering::SeqCst).then_some(()));
        settled(&db, &staging, &what);
    };
    thread::scope(|scope| {
        for (step, times) in [
            ("stream.copy", 1),
            ("log.start", 2),
            ("Part.write", 2),
            ("parts.set_active", 2),
            ("log.commit", 2),
            ("parts.retire", 1),
            ("parts.retired", 1),
            ("stream.copied", 1),
        ] {
            for nth in 1..=times {
                scope.spawn(move || check(step, nth));
            }
        }
    });
}

/// The process that `crash_at` starts.
#[test]
#[ignore = "crashes; the crash tests run it"]
fn crash_child() {
    crash_child_process();
}

#[test]
fn a_crash_at_any_step_settles_each_record_once() {
    let check = |step: &str, delivered: bool| {
        let dir = tempfile::tempdir().unwrap();
        create_events(dir.path());
        let db = Database::open(dir.path()).unwrap();
        let staging = stage_batch(&db);
        close(db);
        let found = crash_at(step, dir.path());
        assert_eq!(!found.is_empty(), delivered, "{step}");
        let db = Arc::new(Database::open(dir.path()).unwrap());
        // Nothing is retired before its outcome is recorded.
        if !delivered {
            assert_eq!(rows(&db, staging.staged()).len(), 4, "{step}");
        }
        let _streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
        settled(&db, &staging, step);
    };
    thread::scope(|scope| {
        for (step, delivered) in [
            ("stream.copy", false),
            // These crash in the Operation that records the rejections.
            ("log.start", false),
            ("log.commit", false),
            // The rejections have committed, but not the rows.
            ("recovery.clear", false),
            ("parts.retire", true),
            ("parts.retired", true),
            ("stream.copied", true),
        ] {
            scope.spawn(move || check(step, delivered));
        }
    });
}

#[test]
fn a_target_keeps_its_table_and_its_staging_table_is_not_merged() {
    let dir = tempfile::tempdir().unwrap();
    create_events(dir.path());
    let db = Database::open(dir.path()).unwrap();
    let staging = stage_batch(&db);
    assert_eq!(db.ensure_ingestion("in", "events").unwrap(), staging);
    assert_eq!(db.streams().unwrap().len(), 1);
    let all = |parts: &[pipedb::core::database::PartEntry]| Some(0..parts.len());
    assert_eq!(db.merge(staging.staged(), all).unwrap(), None);
    // The records are not in the Part Registry, which is kept in memory.
    let registry = records(dir.path(), "parts.jsonl");
    assert!(registry.iter().all(|part| !part.to_string().contains("v1")));

    let sql = "CREATE TABLE other (id BIGINT) ORDER BY (id)";
    db.execute(sql, &[], &Session::default()).unwrap();
    let sql = "CREATE TABLE ingest_taken_staged (id BIGINT) ORDER BY (id)";
    db.execute(sql, &[], &Session::default()).unwrap();
    for (name, table, code) in [
        ("in", "other", Code::StreamExists),
        ("in", "none", Code::TableNotFound),
        ("a/b", "events", Code::SchemaInvalid),
        ("taken", "events", Code::SchemaInvalid),
        // A Table cannot be its own source.
        ("in", "ingest_in_staged", Code::SchemaInvalid),
    ] {
        let error = db.ensure_ingestion(name, table).unwrap_err();
        assert_eq!(error.code, code, "{name} {table}: {error}");
    }
}

/// The blocks of the guide that start with these fences, without their indentation.
fn guide_blocks(fence: &str) -> Vec<String> {
    let guide = include_str!("../docs/ingestion.md");
    let mut blocks = Vec::new();
    let mut lines = guide.lines().map(str::trim_start);
    while let Some(line) = lines.next() {
        if line.starts_with("```") {
            let block: Vec<&str> = lines.by_ref().take_while(|line| *line != "```").collect();
            if line == fence {
                blocks.push(block.join("\n") + "\n");
            }
        }
    }
    blocks
}

/// Follow the guide: its file, its `curl` commands and what it says that they print.
#[test]
fn the_guide_works_as_written() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("data")).unwrap();
    let commands = guide_blocks("```bash");
    let create = commands
        .iter()
        .find(|c| c.contains("CREATE TABLE"))
        .unwrap();
    db.execute(create.split('\'').nth(1).unwrap(), &[], &Session::default())
        .unwrap();
    close(db);
    fs::write(dir.path().join("ingest.token"), TOKEN).unwrap();
    let config = &guide_blocks("```json")[0];
    // Another program may use the port.
    let config = config.replace("127.0.0.1:8480", "127.0.0.1:0");
    let serve = |config: &str| {
        fs::write(dir.path().join("ingest.json"), config).unwrap();
        Serving::start_with(dir.path(), &["--ingest", "ingest.json"])
    };
    let server = serve(&config);
    let printed = guide_blocks("```text");
    let requests: Vec<_> = commands.iter().filter(|c| c.contains("curl ")).collect();
    assert_eq!(requests.len(), 2);
    for commands in requests {
        let address = server.api.as_ref().unwrap();
        let output = output(
            Command::new("sh")
                .args(["-c", &commands.replace("127.0.0.1:8480", address)])
                .current_dir(dir.path()),
        );
        assert!(output.status.success(), "{output:?}");
        let output = String::from_utf8(output.stdout).unwrap();
        assert!(printed.contains(&output), "{output}");
    }
    let mut client = server.client();
    let staged = "SELECT record FROM ingest_clicks_staged";
    let clicks = "SELECT id, user, score FROM clicks";
    assert_eq!(client.query(staged).unwrap().len(), 4);
    assert!(client.query(clicks).unwrap().is_empty());
    server.kill();

    let server = serve(&config.replace("true", "false"));
    let mut client = server.client();
    let started = Instant::now();
    until("the delivery", || {
        client.query(staged).unwrap().is_empty().then_some(())
    });
    println!("delivered after {:?}", started.elapsed());
    // The cells of a result as `psql` prints it.
    let cells = |sql: &str| {
        let at = commands.iter().position(|c| c.contains(sql)).expect(sql);
        assert!(commands[at].starts_with("psql "));
        let columns = sql.strip_prefix("SELECT ").unwrap();
        let columns = columns.split(" FROM ").next().unwrap().replace(", ", "|");
        let table = printed.iter().find(|text| {
            let header = text.lines().next().unwrap().replace(' ', "");
            header == columns
        });
        let rows = table.expect(sql).lines().skip(2);
        rows.take_while(|line| !line.starts_with('('))
            .map(|line| line.split('|').map(|cell| cell.trim().to_owned()).collect())
            .collect::<Vec<Vec<String>>>()
    };
    assert_eq!(client.query(clicks).unwrap(), cells(clicks));
    let rejected = "SELECT staged_id, reason, record FROM ingest_clicks_rejected";
    assert_eq!(client.query(rejected).unwrap(), cells(rejected));
}
