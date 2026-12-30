//! Ctrl-C on `pipedb serve`: it disconnects its clients and exits successfully. A second one
//! does not wait for them.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::*;

/// A running Server, killed when dropped.
struct Serving {
    child: Child,
    address: String,
    // Kept open until the Server has exited.
    _stdout: BufReader<ChildStdout>,
}

impl Serving {
    /// `pipedb serve` on the Database in `dir`/data.
    fn start(dir: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pipedb"))
            .args(["serve", "data", "--port", "0"])
            .current_dir(dir)
            // Test credentials for an SQS server that is away.
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("AWS_ENDPOINT_URL_SQS", "http://127.0.0.1:1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut banner = String::new();
        stdout.read_line(&mut banner).unwrap();
        let address = banner
            .strip_prefix("Serving data on ")
            .and_then(|rest| rest.strip_suffix(" (Ctrl-C stops)\n"))
            .unwrap_or_else(|| panic!("{banner:?}"))
            .to_string();
        Self {
            child,
            address,
            _stdout: stdout,
        }
    }

    /// A client that has started up and is idle.
    fn client(&self) -> TcpStream {
        let mut client = TcpStream::connect(&self.address).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let parameters = b"user\0pipedb\0\0";
        let mut startup = (8 + parameters.len() as u32).to_be_bytes().to_vec();
        startup.extend(196_608_u32.to_be_bytes());
        startup.extend(parameters);
        client.write_all(&startup).unwrap();
        let mut reply = Vec::new();
        while !reply.ends_with(b"Z\0\0\0\x05I") {
            let mut chunk = [0; 1024];
            let read = client.read(&mut chunk).unwrap();
            assert!(read > 0, "closed during startup: {reply:?}");
            reply.extend(&chunk[..read]);
        }
        client
    }

    fn interrupt(&self) {
        // The shell's own `kill`, as minimal Linux images have no such program.
        let interrupt = Command::new("sh")
            .args(["-c", &format!("kill -INT {}", self.child.id())])
            .status()
            .unwrap();
        assert!(interrupt.success());
    }

    /// The exit status and what was written to stderr, once it exits within `limit`.
    fn exit(&mut self, limit: Duration) -> (ExitStatus, String) {
        let deadline = Instant::now() + limit;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "the Server did not exit");
            thread::sleep(Duration::from_millis(10));
        };
        let mut errors = String::new();
        let stderr = self.child.stderr.as_mut().unwrap();
        stderr.read_to_string(&mut errors).unwrap();
        (status, errors)
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn ctrl_c_disconnects_the_clients_and_exits_successfully() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Serving::start(dir.path());
    let mut client = server.client();

    server.interrupt();

    client.read_to_end(&mut Vec::new()).unwrap();
    let (status, errors) = server.exit(Duration::from_secs(10));
    assert!(status.success(), "{status}");
    assert_eq!(errors, "");
}

#[test]
fn a_second_ctrl_c_does_not_wait_for_the_close() {
    let dir = tempfile::tempdir().unwrap();
    // A result far larger than the socket buffers, so that sending it blocks.
    let db = open(&dir.path().join("data"));
    create(&db, "t", &[("a", "int"), ("b", "str")], &["a"]);
    let long = "x".repeat(1000);
    let rows: Vec<_> = (0..40_000).map(|a| vec![int(a), text(&long)]).collect();
    insert(&db, "t", &["a", "b"], &rows);
    drop(db);
    let mut server = Serving::start(dir.path());

    let mut reader = server.client();
    let query = b"SELECT * FROM t\0";
    let mut message = vec![b'Q'];
    message.extend((4 + query.len() as u32).to_be_bytes());
    message.extend(query);
    reader.write_all(&message).unwrap();
    // The reply has started. No more of it is read.
    reader.read_exact(&mut [0]).unwrap();
    let mut idle = server.client();

    server.interrupt();
    let mut goodbye = Vec::new();
    idle.read_to_end(&mut goodbye).unwrap();
    assert!(goodbye.windows(5).any(|bytes| bytes == b"57P01"));
    assert!(server.child.try_wait().unwrap().is_none(), "did not wait");

    server.interrupt();
    // Well under the 10 seconds the close would wait for the reader.
    let (status, errors) = server.exit(Duration::from_secs(5));
    assert!(status.success(), "{status}");
    assert_eq!(errors, "");
}

#[test]
fn ctrl_c_stops_a_server_whose_streams_brokers_are_away() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir.path().join("data"));
    create(&db, "events", &[("id", "int")], &["id"]);
    for sql in [
        "CREATE STREAM s INTO events FROM 't' ENGINE KAFKA (brokers = '127.0.0.1:1')",
        "CREATE STREAM r INTO events FROM 't' ENGINE RABBITMQ (brokers = '127.0.0.1:1')",
        "CREATE STREAM q INTO events FROM 'https://sqs.eu-west-1.amazonaws.com/123456789012/t' ENGINE SQS",
    ] {
        db.execute(sql, &[], &Default::default()).unwrap();
    }
    db.close();
    let mut server = Serving::start(dir.path());
    let _client = server.client();
    // Long enough for the Stream to have joined its group and be waiting on the broker.
    thread::sleep(Duration::from_secs(1));
    server.interrupt();
    let (status, stderr) = server.exit(Duration::from_secs(15));
    assert!(status.success(), "{status} {stderr}");
    for report in [
        "Stream 's' reads Kafka topic 't'",
        "Stream 'r' reads RabbitMQ stream 't'",
        "Stream 'r': RabbitMQ at 127.0.0.1:1: Connection refused",
        "Stream 'q' reads SQS queue 'https://sqs.eu-west-1.amazonaws.com/123456789012/t'",
        "Stream 'q': could not read the SQS queue, and keeps trying: could not connect",
    ] {
        assert!(stderr.contains(report), "{stderr}");
    }
}
