//! Streams against a real Kafka broker. Run with `tests/kafka_check.sh`, which starts one.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use pipedb::error::Error;
use pipedb::pg::catalog::Session;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use pipedb::types::Value;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

/// Longer than a killed member of a group takes to expire.
const DEADLINE: Duration = Duration::from_secs(60);

const NEEDS_BROKER: &str = "PIPEDB_KAFKA_BROKERS must name a Kafka broker";

fn brokers() -> String {
    std::env::var("PIPEDB_KAFKA_BROKERS").expect(NEEDS_BROKER)
}

/// A name no other test or run uses, for topics, groups and Streams.
fn unique(name: &str) -> String {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    format!("{name}_{}", nanos.as_nanos())
}

/// Send `{"id": n, "value": "vN"}` for each ID, all to `partition` if one is given.
fn produce(topic: &str, ids: std::ops::Range<i64>, partition: Option<i32>) {
    let values: Vec<String> = ids
        .map(|id| format!(r#"{{"id":{id},"value":"v{id}"}}"#))
        .collect();
    send(topic, &values, partition);
}

fn send(topic: &str, values: &[String], partition: Option<i32>) {
    send_as("none", topic, values, partition);
}

fn send_as(codec: &str, topic: &str, values: &[String], partition: Option<i32>) {
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("compression.type", codec)
        .create()
        .unwrap();
    for (number, value) in values.iter().enumerate() {
        let key = number.to_string();
        let mut record = BaseRecord::to(topic).key(&key).payload(value);
        if let Some(partition) = partition {
            record = record.partition(partition);
        }
        producer.send(record).map_err(|(error, _)| error).unwrap();
        producer.poll(Duration::ZERO);
    }
    producer.flush(DEADLINE).unwrap();
}

/// Commit `offset` for one partition, as `kafka-consumer-groups.sh --reset-offsets` does.
fn move_group(group: &str, topic: &str, partition: i32, offset: i64) {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", group)
        .create()
        .unwrap();
    let mut offsets = TopicPartitionList::new();
    offsets
        .add_partition_offset(topic, partition, Offset::Offset(offset))
        .unwrap();
    // The broker refuses while the stopped Server's consumer is still a member.
    until("the group to be empty", || {
        consumer.commit(&offsets, CommitMode::Sync).ok()
    });
}

fn until<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = ready() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// `pipedb serve` on the Database in `dir`/data, killed when dropped.
struct Serving {
    child: Child,
    address: String,
    log: Arc<Mutex<String>>,
}

impl Serving {
    fn start(dir: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pipedb"))
            .args(["serve", "data", "--port", "0"])
            .current_dir(dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let log = Arc::new(Mutex::new(String::new()));
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let lines = log.clone();
        thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                let mut lines = lines.lock().unwrap();
                lines.push_str(&line);
                lines.push('\n');
            }
        });
        let mut banner = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut banner)
            .unwrap();
        let address = banner
            .strip_prefix("Serving data on ")
            .and_then(|rest| rest.strip_suffix(" (Ctrl-C stops)\n"))
            .unwrap_or_else(|| panic!("{banner:?} {}", log.lock().unwrap()))
            .to_string();
        Self {
            child,
            address,
            log,
        }
    }

    /// Stop as a crash does, without any chance to clean up.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    fn client(&self) -> Client {
        Client::connect(&self.address)
    }

    fn logged(&self, text: &str) -> bool {
        self.log.lock().unwrap().contains(text)
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            eprintln!("Server log:\n{}", self.log.lock().unwrap());
        }
    }
}

/// A client of the simple query protocol.
struct Client(TcpStream);

impl Client {
    fn connect(address: &str) -> Self {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(DEADLINE)).unwrap();
        let mut client = Self(stream);
        let parameters = b"user\0pipedb\0\0";
        let mut startup = (8 + parameters.len() as u32).to_be_bytes().to_vec();
        startup.extend(196_608_u32.to_be_bytes());
        startup.extend(parameters);
        client.0.write_all(&startup).unwrap();
        client.answer().unwrap();
        client
    }

    /// The rows of one statement as text, or the message of its error.
    fn query(&mut self, sql: &str) -> Result<Vec<Vec<String>>, String> {
        let mut message = vec![b'Q'];
        message.extend((sql.len() as u32 + 5).to_be_bytes());
        message.extend(sql.as_bytes());
        message.push(0);
        self.0.write_all(&message).unwrap();
        self.answer()
    }

    /// Read messages up to `ReadyForQuery`.
    fn answer(&mut self) -> Result<Vec<Vec<String>>, String> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let mut header = [0; 5];
            self.0.read_exact(&mut header).unwrap();
            let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0; length - 4];
            self.0.read_exact(&mut body).unwrap();
            match header[0] {
                b'D' => rows.push(Self::row(&body)),
                b'E' => error = Some(String::from_utf8_lossy(&body).into_owned()),
                b'Z' => return error.map_or(Ok(rows), Err),
                _ => {}
            }
        }
    }

    fn row(body: &[u8]) -> Vec<String> {
        let mut at = 2;
        (0..u16::from_be_bytes([body[0], body[1]]))
            .map(|_| {
                let length = i32::from_be_bytes(body[at..at + 4].try_into().unwrap()) as usize;
                at += 4 + length;
                String::from_utf8(body[at - length..at].to_vec()).unwrap()
            })
            .collect()
    }

    /// How many times each ID is in `table`, checking that each row is whole.
    fn ids(&mut self, table: &str) -> BTreeMap<i64, usize> {
        let mut ids = BTreeMap::new();
        for row in self
            .query(&format!("SELECT id, value FROM {table}"))
            .unwrap()
        {
            assert_eq!(row[1], format!("v{}", row[0]));
            *ids.entry(row[0].parse().unwrap()).or_default() += 1;
        }
        ids
    }

    /// Wait until every ID of `ids` is in `table`.
    fn wait_for(&mut self, table: &str, ids: std::ops::Range<i64>) -> BTreeMap<i64, usize> {
        until(&format!("rows {ids:?}"), || {
            let found = self.ids(table);
            ids.clone()
                .all(|id| found.contains_key(&id))
                .then_some(found)
        })
    }

    fn create(&mut self, table: &str, stream: &str, topic: &str, group: &str) {
        let columns = "(id BIGINT, value TEXT) ORDER BY (id)";
        self.query(&format!("CREATE TABLE {table} {columns}"))
            .unwrap();
        self.query(&create_stream(table, stream, topic, group))
            .unwrap();
    }
}

fn create_stream(table: &str, stream: &str, topic: &str, group: &str) -> String {
    format!(
        "CREATE STREAM {stream} INTO {table} FROM '{topic}' \
         ENGINE KAFKA (brokers = '{}', group_id = '{group}')",
        brokers()
    )
}

fn each_once(ids: std::ops::Range<i64>) -> BTreeMap<i64, usize> {
    ids.map(|id| (id, 1)).collect()
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_killed_server_resumes_its_streams_without_creating_them_again() {
    let dir = tempfile::tempdir().unwrap();
    let topic = unique("resume");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    // The topic does not exist until the first record is sent.
    client.create("events", "incoming", &topic, &topic);
    produce(&topic, 0..200, None);
    client.wait_for("events", 0..200);
    server.kill();
    produce(&topic, 200..300, None);

    let server = Serving::start(dir.path());
    let mut client = server.client();
    let found = client.wait_for("events", 0..300);
    assert_eq!(found.len(), 300);
    let again = client.query(&create_stream("events", "incoming", &topic, "other"));
    let message = again.unwrap_err();
    assert!(
        message.contains("Stream 'incoming' already exists"),
        "{message}"
    );
    // The new records come once. Only a batch the kill left uncommitted may come twice.
    assert!((200..300).all(|id| found[&id] == 1), "{found:?}");
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn queries_run_while_a_stream_inserts() {
    const TOTAL: i64 = 4000;
    let dir = tempfile::tempdir().unwrap();
    let topic = unique("concurrent");
    let server = Serving::start(dir.path());
    server.client().create("events", "incoming", &topic, &topic);
    let sending = {
        let topic = topic.clone();
        thread::spawn(move || {
            for start in (0..TOTAL).step_by(500) {
                produce(&topic, start..start + 500, None);
                thread::sleep(Duration::from_millis(400));
            }
        })
    };
    let partial = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let mut client = server.client();
            let partial = partial.clone();
            thread::spawn(move || {
                let mut seen = 0;
                until("every row", || {
                    let ids = client.ids("events");
                    assert!(ids.values().all(|count| *count == 1), "{ids:?}");
                    assert!(ids.len() >= seen, "rows disappeared");
                    seen = ids.len();
                    if seen > 0 && seen < TOTAL as usize {
                        partial.fetch_add(1, Ordering::SeqCst);
                    }
                    (seen == TOTAL as usize).then_some(())
                });
            })
        })
        .collect();
    sending.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    assert!(
        partial.load(Ordering::SeqCst) > 0,
        "no query saw a part of the rows"
    );
    assert_eq!(server.client().ids("events"), each_once(0..TOTAL));
}

/// What `crash_child` reads: the hook step to abort at, and the data directory.
const CRASH_AT: &str = "PIPEDB_TEST_CRASH_AT";
const CRASH_DIR: &str = "PIPEDB_TEST_CRASH_DIR";

/// The process that the crash tests start, so that the abort takes no test with it.
#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn crash_child() {
    let (Ok(at), Ok(dir)) = (std::env::var(CRASH_AT), std::env::var(CRASH_DIR)) else {
        return;
    };
    let hooks = Hooks::new(move |step| {
        if step.name() == at {
            std::process::abort();
        }
        Ok(())
    });
    let db = Arc::new(Database::open_with(Path::new(&dir), hooks).unwrap());
    let _streams = StreamRunner::start(db, Log::stderr(false)).unwrap();
    thread::sleep(DEADLINE);
    panic!("the Stream never reached the step to crash at");
}

/// Run the saved Streams of `data` until the process aborts at `step`, and return the rows.
fn crash_at(step: &str, data: &Path) -> BTreeMap<i64, usize> {
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["crash_child", "--exact", "--ignored", "--nocapture"])
        .env(CRASH_AT, step)
        .env(CRASH_DIR, data)
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGABRT), "{status}");
    table_ids(&Database::open(data).unwrap())
}

/// How many times each ID is in `events`.
fn table_ids(db: &Database) -> BTreeMap<i64, usize> {
    let mut ids = BTreeMap::new();
    for row in db.scan("events", None).unwrap() {
        let row = row.unwrap();
        let Value::Int(id) = row[0] else {
            panic!("{row:?}")
        };
        *ids.entry(id).or_default() += 1;
    }
    ids
}

/// Save a Table and its Stream in a new data directory, without reading from the topic.
fn saved_stream(data: &Path, topic: &str) {
    let db = Database::open(data).unwrap();
    let columns = "(id BIGINT, value TEXT) ORDER BY (id)";
    for sql in [
        format!("CREATE TABLE events {columns}"),
        create_stream("events", "incoming", topic, topic),
    ] {
        db.execute(&sql, &[], &Session::default()).unwrap();
    }
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_crash_before_the_offset_commit_inserts_the_batch_again() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let topic = unique("before_commit");
    saved_stream(&data, &topic);
    produce(&topic, 0..200, None);

    let inserted = crash_at("stream.commit", &data);
    assert!(!inserted.is_empty(), "the crash came before the insert");
    assert!(inserted.values().all(|count| *count == 1), "{inserted:?}");

    let server = Serving::start(dir.path());
    let mut client = server.client();
    produce(&topic, 200..300, None);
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
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_crash_after_the_offset_commit_repeats_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let topic = unique("after_commit");
    saved_stream(&data, &topic);
    produce(&topic, 0..200, None);

    let inserted = crash_at("stream.committed", &data);
    assert!(!inserted.is_empty(), "the crash came before the insert");

    let server = Serving::start(dir.path());
    let mut client = server.client();
    produce(&topic, 200..300, None);
    client.wait_for("events", 0..300);
    // A record read twice would be in the Table by the time a later one is.
    produce(&topic, 300..400, None);
    client.wait_for("events", 0..400);
    assert_eq!(client.ids("events"), each_once(0..400));
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_failed_insert_is_tried_again_before_its_offsets_are_committed() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let topic = unique("retry");
    saved_stream(&data, &topic);
    produce(&topic, 0..200, None);

    // The steps of each insert and offset commit, in order. The first insert fails.
    let steps = Arc::new(Mutex::new(Vec::new()));
    let seen = steps.clone();
    let hooks = Hooks::new(move |step| {
        let name = step.name();
        if !["log.commit", "stream.commit", "stream.committed"].contains(&name) {
            return Ok(());
        }
        let mut seen = seen.lock().unwrap();
        if seen.is_empty() {
            seen.push("failed insert");
            return Err(Error::internal("the disk is full"));
        }
        seen.push(name);
        Ok(())
    });
    let db = Arc::new(Database::open_with(&data, hooks).unwrap());
    let streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
    until("the rows and their offsets", || {
        let count = |name| steps.lock().unwrap().iter().filter(|s| **s == name).count();
        let committed = count("stream.committed");
        (table_ids(&db).len() == 200 && committed > 0 && committed == count("log.commit"))
            .then_some(())
    });
    assert_eq!(table_ids(&db), each_once(0..200));
    // No offsets were committed until the insert had worked.
    assert_eq!(
        steps.lock().unwrap()[..4],
        [
            "failed insert",
            "log.commit",
            "stream.commit",
            "stream.committed"
        ]
    );
    streams.shutdown();
    db.close();

    let db = Arc::new(Database::open(&data).unwrap());
    let _streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
    produce(&topic, 200..300, None);
    // A record read twice would be in the Table by the time a later one is.
    until("the new rows", || {
        (table_ids(&db).len() == 300).then_some(())
    });
    produce(&topic, 300..400, None);
    until("the last rows", || {
        (table_ids(&db).len() == 400).then_some(())
    });
    assert_eq!(table_ids(&db), each_once(0..400));
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_bad_record_stops_its_stream_until_the_group_moves_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let topic = unique("bad");
    let good_topic = unique("good");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", "incoming", &topic, &topic);
    client.create("others", "unharmed", &good_topic, &good_topic);
    produce(&topic, 0..3, Some(0));
    send(
        &topic,
        &[r#"{"id":"three","value":"v3"}"#.to_owned()],
        Some(0),
    );
    produce(&topic, 4..6, Some(0));

    let report = "Stream 'incoming' stopped, and reads no more until the Server restarts: \
                  [VALUE_INVALID] bad record in partition 0 at offset 3: \
                  Field 'id': Expected int, got str";
    until("the report", || server.logged(report).then_some(()));
    assert!(server.logged(&format!("as consumer group '{topic}'")));
    assert_eq!(client.ids("events"), each_once(0..3));
    produce(&good_topic, 0..5, None);
    client.wait_for("others", 0..5);
    server.kill();

    // A restart stops at the same record, and does not repeat what came before it.
    let server = Serving::start(dir.path());
    until("the report", || server.logged(report).then_some(()));
    assert_eq!(server.client().ids("events"), each_once(0..3));
    server.kill();

    move_group(&topic, &topic, 0, 4);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.wait_for("events", 4..6);
    let mut expected = each_once(0..6);
    expected.remove(&3);
    assert_eq!(client.ids("events"), expected);
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn compressed_records_are_read() {
    let dir = tempfile::tempdir().unwrap();
    let topic = unique("compressed");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", "incoming", &topic, &topic);
    for (start, codec) in ["gzip", "snappy", "lz4", "zstd"].into_iter().enumerate() {
        let start = start as i64 * 100;
        let values: Vec<String> = (start..start + 100)
            .map(|id| format!(r#"{{"id":{id},"value":"v{id}"}}"#))
            .collect();
        send_as(codec, &topic, &values, None);
    }
    client.wait_for("events", 0..400);
    assert_eq!(client.ids("events"), each_once(0..400));
}
