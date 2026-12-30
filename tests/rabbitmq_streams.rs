//! Streams against a real RabbitMQ broker. Run with `tests/rabbitmq_check.sh`, which starts one.

mod stream_harness;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::ops::Range;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use flate2::Compression;
use flate2::write::GzEncoder;
use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use stream_harness::*;

fn setting(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} must be set: tests/rabbitmq_check.sh"))
}

fn broker() -> String {
    setting("PIPEDB_RABBITMQ_BROKER")
}

/// A frame of the stream protocol, or part of one.
#[derive(Default)]
struct Bytes(Vec<u8>);

impl Bytes {
    fn number<const N: usize>(mut self, bytes: [u8; N]) -> Self {
        self.0.extend(bytes);
        self
    }

    fn text(self, text: &str) -> Self {
        let mut bytes = self.number((text.len() as u16).to_be_bytes());
        bytes.0.extend(text.as_bytes());
        bytes
    }

    fn long(self, content: &[u8]) -> Self {
        let mut bytes = self.number((content.len() as u32).to_be_bytes());
        bytes.0.extend(content);
        bytes
    }
}

/// A publisher that shares no code with pipedb's own client.
struct Publisher(TcpStream);

impl Publisher {
    const CREATE: u16 = 0x0d;
    const DELETE: u16 = 0x0e;

    fn connect() -> Self {
        let mut publisher = Self(TcpStream::connect(broker()).unwrap());
        publisher.0.set_read_timeout(Some(DEADLINE)).unwrap();
        publisher.request(0x11, Bytes::default().number([0; 4]));
        publisher.request(0x12, Bytes::default());
        publisher.request(0x13, Bytes::default().text("PLAIN").long(b"\0guest\0guest"));
        let limits = publisher.read(0x14);
        publisher.send(0x14, Bytes(limits));
        publisher.request(0x15, Bytes::default().text("/"));
        publisher
    }

    fn send(&mut self, key: u16, body: Bytes) {
        let mut frame = key.to_be_bytes().to_vec();
        frame.extend(1_u16.to_be_bytes());
        frame.extend(body.0);
        self.0.write_all(&Bytes::default().long(&frame).0).unwrap();
    }

    /// The body of the next frame with `key`.
    fn read(&mut self, key: u16) -> Vec<u8> {
        loop {
            let mut length = [0; 4];
            self.0.read_exact(&mut length).unwrap();
            let mut frame = vec![0; u32::from_be_bytes(length) as usize];
            self.0.read_exact(&mut frame).unwrap();
            if frame[..2] == key.to_be_bytes() {
                return frame.split_off(4);
            }
        }
    }

    fn request(&mut self, key: u16, body: Bytes) {
        let mut request = Bytes::default().number(7_u32.to_be_bytes());
        request.0.extend(body.0);
        self.send(key, request);
        let response = self.read(key | 0x8000);
        assert_eq!(response[4..6], [0, 1], "request {key:#x} was refused");
    }

    /// Publish entries, and wait until the broker has stored them.
    fn publish(&mut self, stream: &str, entries: &[Vec<u8>]) {
        // An unnamed publisher.
        self.request(1, Bytes::default().number([0]).text("").text(stream));
        for entries in entries.chunks(500) {
            let mut body = Bytes::default()
                .number([0])
                .number((entries.len() as u32).to_be_bytes());
            for (id, entry) in entries.iter().enumerate() {
                body = body.number((id as u64).to_be_bytes());
                body.0.extend(entry);
            }
            self.send(2, body);
            let mut confirmed = 0;
            while confirmed < entries.len() {
                let body = self.read(3);
                confirmed += u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
            }
        }
        self.request(6, Bytes::default().number([0]));
    }
}

/// Create an empty RabbitMQ stream with a new name.
fn new_stream(name: &str) -> String {
    let name = unique(name);
    create_queue(&name);
    name
}

fn create_queue(name: &str) {
    let body = Bytes::default().text(name).number([0; 4]);
    Publisher::connect().request(Publisher::CREATE, body);
}

fn delete_queue(name: &str) {
    Publisher::connect().request(Publisher::DELETE, Bytes::default().text(name));
}

/// A message with `body` in one AMQP 1.0 data section.
fn amqp(body: &str) -> Vec<u8> {
    let start = Bytes(vec![0x00, 0x53, 0x75, 0xb0]);
    start.long(body.as_bytes()).0
}

fn record(id: i64) -> String {
    format!(r#"{{"id":{id},"value":"v{id}"}}"#)
}

/// Send `{"id": n, "value": "vN"}` for each ID.
fn produce(stream: &str, ids: Range<i64>) {
    let values: Vec<String> = ids.map(record).collect();
    send(stream, &values);
}

fn send(stream: &str, values: &[String]) {
    let entries: Vec<Vec<u8>> = values
        .iter()
        .map(|value| Bytes::default().long(&amqp(value)).0)
        .collect();
    Publisher::connect().publish(stream, &entries);
}

fn create_stream(table: &str, stream: &str, source: &str) -> String {
    create_stream_at(&broker(), table, stream, source)
}

fn create_stream_at(broker: &str, table: &str, stream: &str, source: &str) -> String {
    format!(
        "CREATE STREAM {stream} INTO {table} FROM '{source}' \
         ENGINE RABBITMQ (brokers = '{broker}', consumer_name = '{source}')"
    )
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_killed_server_resumes_its_streams_without_creating_them_again() {
    let dir = tempfile::tempdir().unwrap();
    let source = new_stream("resume");
    // Records from before the Stream, and from after it.
    produce(&source, 0..100);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", &create_stream("events", "incoming", &source));
    client.wait_for("events", 0..100);
    produce(&source, 100..200);
    client.wait_for("events", 0..200);
    server.kill();
    produce(&source, 200..300);

    let server = Serving::start(dir.path());
    let mut client = server.client();
    let found = client.wait_for("events", 0..300);
    assert_eq!(found.len(), 300);
    let again = client.query(&create_stream("events", "incoming", &source));
    let message = again.unwrap_err();
    assert!(
        message.contains("Stream 'incoming' already exists"),
        "{message}"
    );
    // The new records come once. Only a batch the kill left without an offset may come twice.
    assert!((200..300).all(|id| found[&id] == 1), "{found:?}");
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn queries_run_while_a_stream_inserts() {
    const TOTAL: i64 = 4000;
    let dir = tempfile::tempdir().unwrap();
    let source = new_stream("concurrent");
    let server = Serving::start(dir.path());
    let sql = create_stream("events", "incoming", &source);
    server.client().create("events", &sql);
    rows_appear_while_queried(&server, TOTAL, move || {
        for start in (0..TOTAL).step_by(500) {
            produce(&source, start..start + 500);
            thread::sleep(Duration::from_millis(400));
        }
    });
}

/// The process that `crash_at` starts.
#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn crash_child() {
    crash_child_process();
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_crash_before_the_offset_is_stored_inserts_the_batch_again() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let source = new_stream("before_store");
    saved_stream(&data, &create_stream("events", "incoming", &source));
    produce(&source, 0..200);

    let inserted = crash_at("stream.commit", &data);
    assert!(!inserted.is_empty(), "the crash came before the insert");
    assert!(inserted.values().all(|count| *count == 1), "{inserted:?}");

    let server = Serving::start(dir.path());
    let mut client = server.client();
    produce(&source, 200..300);
    // The crashed batch comes a second time; nothing is missing.
    let mut expected = each_once(0..300);
    for id in inserted.keys() {
        *expected.get_mut(id).unwrap() += 1;
    }
    until("the replayed rows", || {
        (client.ids("events") == expected).then_some(())
    });
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_crash_after_the_offset_is_stored_repeats_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let source = new_stream("after_store");
    saved_stream(&data, &create_stream("events", "incoming", &source));
    produce(&source, 0..200);

    let inserted = crash_at("stream.committed", &data);
    assert!(!inserted.is_empty(), "the crash came before the insert");

    let server = Serving::start(dir.path());
    let mut client = server.client();
    produce(&source, 200..300);
    client.wait_for("events", 0..300);
    // A record read twice would be in the Table by the time a later one is.
    produce(&source, 300..400);
    client.wait_for("events", 0..400);
    assert_eq!(client.ids("events"), each_once(0..400));
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_failed_insert_is_tried_again_before_its_offset_is_stored() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let source = new_stream("retry");
    saved_stream(&data, &create_stream("events", "incoming", &source));
    produce(&source, 0..200);
    failed_insert_is_tried_again(&data, |ids| produce(&source, ids));
}

/// Run the README's command that stores the offset of a bad record, for this test's consumer.
fn follow_the_guide(source: &str, offset: i64) {
    let readme = include_str!("../README.md");
    let command = readme
        .split("```")
        .find(|block| block.starts_with("bash\n") && block.contains("osiris:write_tracking"))
        .expect("the README has the command")
        .trim_start_matches("bash\n");
    for example in [
        "<<\"clicks\">>",
        "<<\"pipedb-clicks_rabbit-18f3a2\">>",
        "{offset, 42}",
    ] {
        assert!(command.contains(example), "{example} is not in {command}");
    }
    let command = command
        .replace("clicks\"", &format!("{source}\""))
        .replace("pipedb-clicks_rabbit-18f3a2", source)
        .replace("{offset, 42}", &format!("{{offset, {offset}}}"));
    let container = setting("PIPEDB_RABBITMQ_CONTAINER");
    let output = Command::new("docker")
        .args(["exec", &container, "sh", "-c", &command])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "ok");
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_bad_record_stops_its_stream_until_the_guide_is_followed() {
    let dir = tempfile::tempdir().unwrap();
    let source = new_stream("bad");
    let good_source = new_stream("good");
    let mut values: Vec<String> = (0..6).map(record).collect();
    values[3] = r#"{"id":"three","value":"v3"}"#.into();
    send(&source, &values);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", &create_stream("events", "incoming", &source));
    let sql = create_stream("others", "unharmed", &good_source);
    client.create("others", &sql);

    let report = "Stream 'incoming' stopped, and reads no more until the Server restarts: \
                  [VALUE_INVALID] bad record at offset 3: Field 'id': Expected int, got str";
    until("the report", || server.logged(report).then_some(()));
    assert!(server.logged(&format!("as consumer '{source}'")));
    assert_eq!(client.ids("events"), each_once(0..3));
    produce(&good_source, 0..5);
    client.wait_for("others", 0..5);
    server.kill();

    // A restart stops at the same record, and does not repeat what came before it.
    let server = Serving::start(dir.path());
    until("the report", || server.logged(report).then_some(()));
    assert_eq!(server.client().ids("events"), each_once(0..3));
    server.kill();

    follow_the_guide(&source, 3);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.wait_for("events", 4..6);
    let mut expected = each_once(0..6);
    expected.remove(&3);
    assert_eq!(client.ids("events"), expected);
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn batches_that_a_publisher_packed_are_read() {
    let dir = tempfile::tempdir().unwrap();
    let source = new_stream("packed");
    let packed = |compression: u8, ids: Range<i64>| {
        let count = ids.end - ids.start;
        let plain: Vec<u8> = ids
            .flat_map(|id| Bytes::default().long(&amqp(&record(id))).0)
            .collect();
        let data = match compression {
            0 => plain.clone(),
            _ => {
                let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
                encoder.write_all(&plain).unwrap();
                encoder.finish().unwrap()
            }
        };
        Bytes(vec![0x80 | compression << 4])
            .number((count as u16).to_be_bytes())
            .number((plain.len() as u32).to_be_bytes())
            .long(&data)
            .0
    };
    let entries = [packed(0, 0..100), packed(1, 100..200)];
    Publisher::connect().publish(&source, &entries);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", &create_stream("events", "incoming", &source));
    client.wait_for("events", 0..200);
    // The offset stored for a batch is that of its last record.
    server.kill();
    produce(&source, 200..210);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.wait_for("events", 0..210);
    assert!((200..210).all(|id| client.ids("events")[&id] == 1));
}

/// Passes connections on to the broker until they are cut.
struct Proxy {
    address: String,
    open: Arc<Mutex<Vec<TcpStream>>>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let open = Arc::new(Mutex::new(Vec::new()));
        let connections = open.clone();
        thread::spawn(move || {
            for client in listener.incoming().map_while(Result::ok) {
                let server = TcpStream::connect(broker()).unwrap();
                for (from, to) in [(&client, &server), (&server, &client)] {
                    let (mut from, mut to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
                    thread::spawn(move || {
                        let _ = std::io::copy(&mut from, &mut to);
                        let _ = to.shutdown(Shutdown::Both);
                    });
                }
                connections.lock().unwrap().extend([client, server]);
            }
        });
        Self { address, open }
    }

    fn cut(&self) {
        for connection in self.open.lock().unwrap().drain(..) {
            let _ = connection.shutdown(Shutdown::Both);
        }
    }
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_lost_connection_loses_no_records() {
    let dir = tempfile::tempdir().unwrap();
    let source = new_stream("cut");
    let proxy = Proxy::start();
    let server = Serving::start(dir.path());
    let mut client = server.client();
    let sql = create_stream_at(&proxy.address, "events", "incoming", &source);
    client.create("events", &sql);
    for start in (0..1000).step_by(100) {
        produce(&source, start..start + 100);
        thread::sleep(Duration::from_millis(300));
        if start % 300 == 0 {
            proxy.cut();
        }
    }
    let found = client.wait_for("events", 0..1000);
    assert_eq!(found.len(), 1000);
    assert!(server.logged("Stream 'incoming': lost its connection to RabbitMQ"));
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_stream_made_late_or_again_is_read_from_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let source = unique("again");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", &create_stream("events", "incoming", &source));
    until("the report", || {
        server.logged("the stream does not exist").then_some(())
    });
    create_queue(&source);
    produce(&source, 0..50);
    client.wait_for("events", 0..50);
    delete_queue(&source);
    create_queue(&source);
    // Fewer than before, so that the old offset would be past them.
    produce(&source, 50..60);
    client.wait_for("events", 0..60);
}

#[test]
#[ignore = "needs a RabbitMQ broker: tests/rabbitmq_check.sh"]
fn a_stream_made_again_before_its_offset_is_stored_is_read_from_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let source = new_stream("replaced");
    saved_stream(&data, &create_stream("events", "incoming", &source));
    produce(&source, 0..50);

    // The first batch is in the Table when its stream is replaced, and its offset is not stored.
    let replaced = AtomicBool::new(false);
    let name = source.clone();
    let hooks = Hooks::new(move |step| {
        if step.name() == "stream.commit" && !replaced.swap(true, Ordering::SeqCst) {
            delete_queue(&name);
            create_queue(&name);
            // The broker's notice to the Stream is on its way.
            thread::sleep(Duration::from_secs(1));
        }
        Ok(())
    });
    let db = Arc::new(Database::open_with(&data, hooks).unwrap());
    let _streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
    until("the first rows", || {
        (!table_ids(&db).is_empty()).then_some(())
    });
    thread::sleep(Duration::from_secs(2));
    // Fewer than before, so that the old offset would skip them.
    produce(&source, 50..60);
    until("the new rows", || {
        let ids = table_ids(&db);
        (50..60).all(|id| ids.get(&id) == Some(&1)).then_some(())
    });
}
