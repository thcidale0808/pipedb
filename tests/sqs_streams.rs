//! Streams against an SQS-compatible server. Run with `tests/sqs_check.sh`, which starts one and
//! sets test credentials.

mod stream_harness;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use pipedb::error::Error;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use serde_json::{Value as Json, json};
use stream_harness::*;

/// The message groups of a FIFO queue: message N is in group N % GROUPS.
const GROUPS: i64 = 4;

/// `http://host:port` of the server.
fn endpoint() -> String {
    std::env::var("PIPEDB_SQS_ENDPOINT")
        .expect("PIPEDB_SQS_ENDPOINT must be set: tests/sqs_check.sh")
}

/// An HTTP message: its first line and headers, and its body.
struct Http {
    head: String,
    body: Vec<u8>,
}

impl Http {
    /// Returns `None` if the peer has no more messages.
    fn read(reader: &mut impl BufRead) -> Option<Self> {
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            if reader.read_line(&mut head).ok()? == 0 {
                return None;
            }
        }
        let length = Self::find(&head, "content-length")
            .expect("a content-length")
            .parse()
            .unwrap();
        let mut body = vec![0; length];
        reader.read_exact(&mut body).ok()?;
        Some(Self { head, body })
    }

    fn find(head: &str, name: &str) -> Option<String> {
        head.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    }

    fn json(&self) -> Json {
        if self.body.is_empty() {
            return Json::Null;
        }
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|_| panic!("{} {:?}", self.head, String::from_utf8_lossy(&self.body)))
    }
}

/// Ask the server directly, with a client that shares no code with pipedb's. Returns the status
/// line too.
fn call(action: &str, request: &Json) -> Option<(String, Json)> {
    let endpoint = endpoint();
    let address = endpoint.strip_prefix("http://").unwrap();
    let mut socket = TcpStream::connect(address).unwrap();
    socket.set_read_timeout(Some(DEADLINE)).unwrap();
    let body = request.to_string();
    write!(
        socket,
        "POST / HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\
         Content-Type: application/x-amz-json-1.0\r\nX-Amz-Target: AmazonSQS.{action}\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let answer = Http::read(&mut BufReader::new(socket))?;
    let status = answer.head.lines().next().unwrap().to_owned();
    Some((status, answer.json()))
}

fn ask(action: &str, request: &Json) -> Json {
    let (status, answer) = call(action, request).unwrap();
    assert!(status.contains(" 200 "), "{action}: {status} {answer}");
    answer
}

fn record(id: i64) -> String {
    format!(r#"{{"id":{id},"value":"v{id}"}}"#)
}

#[derive(Clone)]
struct Queue {
    name: String,
    url: String,
    fifo: bool,
}

impl Queue {
    /// Create an empty queue with a new name.
    fn new(name: &str, fifo: bool, visibility: u32) -> Self {
        Self::with(
            name,
            fifo,
            json!({"VisibilityTimeout": visibility.to_string()}),
        )
    }

    fn with(name: &str, fifo: bool, mut attributes: Json) -> Self {
        let mut name = unique(name);
        if fifo {
            name.push_str(".fifo");
            attributes["FifoQueue"] = "true".into();
        }
        ask(
            "CreateQueue",
            &json!({"QueueName": name, "Attributes": attributes}),
        );
        let url = format!("{}/000000000000/{name}", endpoint());
        Self { name, url, fifo }
    }

    /// Send `{"id": n, "value": "vN"}` for each ID, in order.
    fn produce(&self, ids: Range<i64>) {
        self.send(ids.map(|id| (id, record(id))));
    }

    /// Send bodies, each in the group of its number.
    fn send(&self, bodies: impl Iterator<Item = (i64, String)>) {
        let bodies: Vec<_> = bodies.collect();
        for bodies in bodies.chunks(10) {
            let entries: Vec<Json> = bodies
                .iter()
                .map(|(id, body)| {
                    let mut entry = json!({"Id": id.to_string(), "MessageBody": body});
                    if self.fifo {
                        entry["MessageGroupId"] = format!("g{}", id % GROUPS).into();
                        entry["MessageDeduplicationId"] = id.to_string().into();
                    }
                    entry
                })
                .collect();
            let answer = ask(
                "SendMessageBatch",
                &json!({"QueueUrl": self.url, "Entries": entries}),
            );
            let sent = answer["Successful"].as_array().unwrap().len();
            assert_eq!(sent, bodies.len(), "{answer}");
        }
    }

    /// How many messages the queue holds, visible or not.
    fn len(&self) -> i64 {
        let names = [
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ];
        let request = json!({"QueueUrl": self.url, "AttributeNames": names});
        let attributes = &ask("GetQueueAttributes", &request)["Attributes"];
        names
            .iter()
            .map(|name| attributes[name].as_str().unwrap().parse::<i64>().unwrap())
            .sum()
    }

    fn wait_for_len(&self, len: i64) {
        until(&format!("{len} messages in the queue"), || {
            (self.len() == len).then_some(())
        });
    }

    fn create_stream(&self, name: &str, table: &str) -> String {
        format!(
            "CREATE STREAM {name} INTO {table} FROM '{}' ENGINE SQS (region = 'eu-west-1')",
            self.url
        )
    }
}

/// Fail if a message of a group is in the Table without all those before it. As it is checked
/// after commits, a message that overtook another is found.
fn check_order(ids: &BTreeMap<i64, usize>) -> Result<(), String> {
    for id in ids.keys() {
        if *id >= GROUPS && !ids.contains_key(&(id - GROUPS)) {
            return Err(format!("message {id} was inserted before {}", id - GROUPS));
        }
    }
    Ok(())
}

/// Whether the delete of a message is to fail, given its ID and how often it was tried before.
type Fault = Box<dyn Fn(i64, usize) -> bool + Send + Sync>;

#[derive(Default)]
struct Seen {
    /// The ID in each message received, by receipt.
    received: HashMap<String, i64>,
    attempts: HashMap<i64, usize>,
    /// The IDs deleted, in order.
    deleted: Vec<i64>,
    faults: usize,
    wrong: Vec<String>,
    /// Reads Table `events` before each delete goes on.
    reader: Option<Client>,
}

/// Stands between the Server and the queue. It lets chosen deletes fail, and checks of every
/// delete that its row is in the Table, and that the rows of a FIFO queue are in order.
struct Proxy {
    address: String,
    seen: Arc<Mutex<Seen>>,
}

impl Proxy {
    fn start(fifo: bool, fault: impl Fn(i64, usize) -> bool + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Seen::default()));
        let fault: Arc<Fault> = Arc::new(Box::new(fault));
        let state = seen.clone();
        thread::spawn(move || {
            for socket in listener.incoming().map_while(Result::ok) {
                let (state, fault) = (state.clone(), fault.clone());
                thread::spawn(move || Self::serve(&socket, fifo, &state, &fault));
            }
        });
        Self { address, seen }
    }

    fn serve(socket: &TcpStream, fifo: bool, seen: &Mutex<Seen>, fault: &Fault) -> Option<()> {
        let mut reader = BufReader::new(socket);
        loop {
            let request = Http::read(&mut reader)?;
            let target = Http::find(&request.head, "x-amz-target").unwrap();
            let action = target.strip_prefix("AmazonSQS.").unwrap();
            let mut body = request.json();
            let mut failed = Vec::new();
            if action == "DeleteMessageBatch" {
                failed = Self::check_delete(&mut body, fifo, &mut seen.lock().unwrap(), fault);
            }
            let nothing_left = body["Entries"].as_array().is_some_and(Vec::is_empty);
            let (status, mut answer) = if nothing_left {
                ("HTTP/1.1 200 OK".into(), json!({"Successful": []}))
            } else {
                call(action, &body)?
            };
            if action == "DeleteMessageBatch" {
                let mut all = answer["Failed"].as_array().cloned().unwrap_or_default();
                all.extend(failed);
                answer["Failed"] = all.into();
                let mut seen = seen.lock().unwrap();
                for entry in answer["Successful"].as_array().unwrap() {
                    let sent = body["Entries"].as_array().unwrap().iter();
                    let receipt = sent
                        .clone()
                        .find(|sent| sent["Id"] == entry["Id"])
                        .unwrap()["ReceiptHandle"]
                        .as_str()
                        .unwrap();
                    let id = seen.received[receipt];
                    seen.deleted.push(id);
                }
            }
            if action == "ReceiveMessage" {
                let mut seen = seen.lock().unwrap();
                for message in answer["Messages"].as_array().into_iter().flatten() {
                    let body: Json =
                        serde_json::from_str(message["Body"].as_str().unwrap()).unwrap();
                    if let Some(id) = body["id"].as_i64() {
                        let receipt = message["ReceiptHandle"].as_str().unwrap().to_owned();
                        seen.received.insert(receipt, id);
                    }
                }
            }
            let answer = answer.to_string();
            write!(
                &mut &*socket,
                "{status}\r\nContent-Type: application/x-amz-json-1.0\r\n\
                 Content-Length: {}\r\n\r\n{answer}",
                answer.len()
            )
            .ok()?;
        }
    }

    /// Take the entries that are to fail out of a request, and return the answers to them.
    fn check_delete(body: &mut Json, fifo: bool, seen: &mut Seen, fault: &Fault) -> Vec<Json> {
        let rows = seen.reader.as_mut().and_then(|reader| {
            let rows = reader.try_query("SELECT id, value FROM events").ok()?;
            let ids = rows.unwrap().into_iter().map(|row| row[0].parse().unwrap());
            Some(ids.fold(BTreeMap::new(), |mut ids, id: i64| {
                *ids.entry(id).or_default() += 1;
                ids
            }))
        });
        if fifo && let Some(Err(wrong)) = rows.as_ref().map(check_order) {
            seen.wrong.push(wrong);
        }
        let mut failed = Vec::new();
        body["Entries"].as_array_mut().unwrap().retain(|entry| {
            let receipt = entry["ReceiptHandle"].as_str().unwrap();
            let Some(&id) = seen.received.get(receipt) else {
                seen.wrong.push("a malformed message was deleted".into());
                return true;
            };
            if rows.as_ref().is_some_and(|rows| !rows.contains_key(&id)) {
                seen.wrong
                    .push(format!("message {id} was deleted before its insert"));
            }
            let attempts = seen.attempts.entry(id).or_default();
            *attempts += 1;
            if !fault(id, *attempts - 1) {
                return true;
            }
            seen.faults += 1;
            failed.push(json!({
                "Id": entry["Id"], "Code": "InternalError", "SenderFault": false,
                "Message": "made up"
            }));
            false
        });
        failed
    }

    /// Start a Server that reaches the queue through here.
    fn serving(&self, dir: &Path) -> Serving {
        let server = Serving::launch(dir, &[], &[("AWS_ENDPOINT_URL_SQS", &self.address)]);
        self.seen.lock().unwrap().reader = Some(server.client());
        server
    }

    fn check(&self) {
        let seen = self.seen.lock().unwrap();
        assert!(seen.wrong.is_empty(), "{:?}", seen.wrong);
    }
}

/// Everything below `dir`, to look for secrets in.
fn contents(dir: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            bytes.extend(contents(&path));
        } else {
            bytes.extend(std::fs::read(path).unwrap());
        }
    }
    bytes
}

fn a_killed_server_resumes(fifo: bool) {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::new("resume", fifo, 3);
    // Messages from before the Stream, and from after it.
    queue.produce(0..100);
    let proxy = Proxy::start(fifo, |_, _| false);
    let server = proxy.serving(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    client.wait_for("events", 0..100);
    queue.produce(100..200);
    client.wait_for("events", 0..200);
    assert!(server.logged(&format!(
        "Stream 'incoming' reads SQS queue '{}'",
        queue.url
    )));
    server.kill();
    queue.produce(200..300);

    let server = proxy.serving(dir.path());
    let mut client = server.client();
    let found = client.wait_for("events", 0..300);
    assert_eq!(found.len(), 300);
    // Only a batch that the kill left in the queue may come twice.
    assert!((200..300).all(|id| found[&id] == 1), "{found:?}");
    queue.wait_for_len(0);
    let again = client.query(&queue.create_stream("incoming", "events"));
    assert!(
        again
            .unwrap_err()
            .contains("Stream 'incoming' already exists")
    );
    let second = client.query(&queue.create_stream("second", "events"));
    assert!(
        second
            .unwrap_err()
            .contains("is already used by Stream 'incoming'")
    );
    proxy.check();

    let saved = contents(dir.path());
    for name in [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ] {
        let secret = std::env::var(name).unwrap();
        assert!(!server.logged(&secret), "{name} is in the log");
        let found = saved.windows(secret.len()).any(|w| w == secret.as_bytes());
        assert!(!found, "{name} is in the data directory");
    }
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_killed_server_resumes_a_standard_queue() {
    a_killed_server_resumes(false);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_killed_server_resumes_a_fifo_queue() {
    a_killed_server_resumes(true);
}

fn queries_run_while_a_stream_inserts(fifo: bool) {
    const TOTAL: i64 = 1000;
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::new("concurrent", fifo, 30);
    let server = Serving::start(dir.path());
    let sql = queue.create_stream("incoming", "events");
    server.client().create("events", &sql);
    let sending = queue.clone();
    rows_appear_while_queried(&server, TOTAL, move || {
        for start in (0..TOTAL).step_by(250) {
            sending.produce(start..start + 250);
            thread::sleep(Duration::from_millis(400));
        }
    });
    queue.wait_for_len(0);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn queries_run_while_a_standard_queue_is_read() {
    queries_run_while_a_stream_inserts(false);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn queries_run_while_a_fifo_queue_is_read() {
    queries_run_while_a_stream_inserts(true);
}

/// The process that `crash_at` starts.
#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn crash_child() {
    crash_child_process();
}

/// Crash at `step` with the messages 0 to 39 in the queue, then let a Server read the rest.
/// Returns the rows at the crash, how many messages were left, and the rows in the end.
fn crash(step: &str, fifo: bool) -> (BTreeMap<i64, usize>, i64, BTreeMap<i64, usize>) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let queue = Queue::new("crash", fifo, 3);
    saved_stream(&data, &queue.create_stream("incoming", "events"));
    queue.produce(0..40);
    let at_crash = crash_at(step, &data);
    let left = queue.len();
    if fifo {
        check_order(&at_crash).unwrap();
    }

    let proxy = Proxy::start(fifo, |_, _| false);
    let server = proxy.serving(dir.path());
    queue.produce(40..60);
    server.client().wait_for("events", 0..60);
    // Every message that is still to come has come once the queue is empty.
    queue.wait_for_len(0);
    proxy.check();
    (at_crash, left, server.client().ids("events"))
}

fn crashes_lose_nothing(fifo: bool) {
    thread::scope(|scope| {
        scope.spawn(move || {
            let (rows, left, end) = crash("log.commit", fifo);
            assert!(rows.is_empty(), "{rows:?}");
            assert_eq!(left, 40, "a message was deleted before its row was durable");
            assert_eq!(end, each_once(0..60));
        });
        scope.spawn(move || {
            let (rows, left, end) = crash("stream.commit", fifo);
            assert!(!rows.is_empty(), "the crash came before the insert");
            assert_eq!(left, 40, "a message was deleted before the crash");
            // The crashed batch comes a second time, and nothing else does.
            let mut expected = each_once(0..60);
            for id in rows.keys() {
                *expected.get_mut(id).unwrap() += 1;
            }
            assert_eq!(end, expected);
        });
        scope.spawn(move || {
            let (rows, left, end) = crash("stream.committed", fifo);
            assert!(!rows.is_empty(), "the crash came before the insert");
            assert_eq!(left, 40 - rows.len() as i64);
            assert_eq!(end, each_once(0..60));
        });
    });
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn crashes_lose_nothing_of_a_standard_queue() {
    crashes_lose_nothing(false);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn crashes_lose_nothing_of_a_fifo_queue() {
    crashes_lose_nothing(true);
}

/// The first inserts fail for longer than the visibility timeout, so that the queue hands out
/// again what the Stream still holds.
fn inserts_fail_until_the_messages_are_visible_again(fifo: bool) {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let queue = Queue::new("retry", fifo, 1);
    saved_stream(&data, &queue.create_stream("incoming", "events"));
    queue.produce(0..40);
    let failures = Arc::new(AtomicUsize::new(0));
    let before_insert = Arc::new(Mutex::new(Vec::new()));
    let (count, lens, asked) = (failures.clone(), before_insert.clone(), queue.clone());
    let hooks = Hooks::new(move |step| {
        if step.name() != "log.commit" {
            return Ok(());
        }
        if lens.lock().unwrap().len() == 2 {
            return Ok(());
        }
        lens.lock().unwrap().push(asked.len());
        count.fetch_add(1, Ordering::SeqCst);
        Err(Error::internal("the disk is full"))
    });
    let db = Arc::new(Database::open_with(&data, hooks).unwrap());
    let streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
    until("the rows", || {
        let ids = table_ids(&db);
        if fifo {
            check_order(&ids).unwrap();
        }
        (ids.len() == 40).then_some(())
    });
    queue.wait_for_len(0);
    assert_eq!(table_ids(&db), each_once(0..40));
    assert_eq!(failures.load(Ordering::SeqCst), 2);
    assert_eq!(
        *before_insert.lock().unwrap(),
        [40, 40],
        "deleted too early"
    );
    streams.shutdown();
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn failed_inserts_outlast_the_visibility_of_a_standard_queue() {
    inserts_fail_until_the_messages_are_visible_again(false);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn failed_inserts_outlast_the_visibility_of_a_fifo_queue() {
    inserts_fail_until_the_messages_are_visible_again(true);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_failed_insert_is_tried_again_before_its_messages_are_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let queue = Queue::new("steps", false, 3);
    saved_stream(&data, &queue.create_stream("incoming", "events"));
    queue.produce(0..200);
    failed_insert_is_tried_again(&data, |ids| queue.produce(ids));
}

/// Some deletes of a request fail, some of them twice. The messages come again and are deleted
/// then, without a second row.
fn failed_deletes_make_no_second_row(fifo: bool) {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::new("partial", fifo, 1);
    queue.produce(0..60);
    let proxy = Proxy::start(fifo, |id, attempts| match id % 6 {
        0 => attempts < 1,
        1 => attempts < 2,
        _ => false,
    });
    let server = proxy.serving(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    client.wait_for("events", 0..60);
    queue.wait_for_len(0);
    assert_eq!(client.ids("events"), each_once(0..60));
    assert!(server.logged(
        "messages from the SQS queue, and deletes them when they come again: InternalError"
    ));
    proxy.check();
    let seen = proxy.seen.lock().unwrap();
    assert_eq!(seen.faults, 30);
    if fifo {
        for group in 0..GROUPS {
            let deleted = seen.deleted.iter().filter(|id| *id % GROUPS == group);
            assert!(deleted.is_sorted(), "{:?}", seen.deleted);
        }
    }
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn failed_deletes_of_a_standard_queue_make_no_second_row() {
    failed_deletes_make_no_second_row(false);
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn failed_deletes_of_a_fifo_queue_make_no_second_row() {
    failed_deletes_make_no_second_row(true);
}

/// A Server that is killed while a delete keeps failing has forgotten which rows it inserted. The
/// rows inserted again must be the last of their group, so that none lands after a later one.
#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_delete_that_failed_before_a_kill_replays_only_the_end_of_its_group() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::new("suffix", true, 2);
    queue.produce(0..40);
    let broken = 8;
    let proxy = Proxy::start(true, move |id, _| id == broken);
    let server = proxy.serving(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    // The other groups are done, and the broken one does not get past its message.
    let others = |ids: &BTreeMap<i64, usize>| ids.keys().filter(|id| *id % GROUPS != 0).count();
    until("the other groups", || {
        (others(&client.ids("events")) == 30).then_some(())
    });
    queue.wait_for_len(8);
    let before = client.ids("events");
    server.kill();
    proxy.check();

    let proxy = Proxy::start(true, |_, _| false);
    let server = proxy.serving(dir.path());
    queue.wait_for_len(0);
    let after = server.client().ids("events");
    proxy.check();
    let twice: BTreeSet<i64> = after
        .iter()
        .filter(|(_, count)| **count == 2)
        .map(|(id, _)| *id)
        .collect();
    let expected: BTreeSet<i64> = before
        .keys()
        .copied()
        .filter(|id| id % GROUPS == broken % GROUPS && *id >= broken)
        .collect();
    assert_eq!(twice, expected);
    assert_eq!(after.len(), 40);
}

/// Message 5 does not fit the Table.
fn bodies(ids: Range<i64>) -> impl Iterator<Item = (i64, String)> {
    ids.map(|id| match id {
        5 => (id, r#"{"id":"five","value":"v5"}"#.to_owned()),
        _ => (id, record(id)),
    })
}

fn left(server: &Serving) -> bool {
    server.logged("Stream 'incoming' left malformed message '")
        && server.logged("Field 'id': Expected int, got str")
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_malformed_message_stays_in_a_standard_queue_while_others_go_on() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::new("bad", false, 1);
    queue.send(bodies(0..20));
    let proxy = Proxy::start(false, |_, _| false);
    let mut expected = each_once(0..20);
    expected.remove(&5);
    let server = proxy.serving(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    until("the rows", || {
        (client.ids("events") == expected).then_some(())
    });
    until("the report", || left(&server).then_some(()));
    queue.wait_for_len(1);
    server.kill();

    // A restart reports it again, and goes on with what is new.
    let server = proxy.serving(dir.path());
    until("the report", || left(&server).then_some(()));
    queue.produce(20..30);
    expected.extend(each_once(20..30));
    until("the new rows", || {
        (server.client().ids("events") == expected).then_some(())
    });
    queue.wait_for_len(1);
    proxy.check();
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_malformed_message_holds_back_its_group_until_it_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let queue = Queue::new("bad", true, 2);
    queue.send(bodies(0..40));
    let proxy = Proxy::start(false, |_, _| false);
    let server = proxy.serving(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    // Group 1 has 1 before the malformed 5, and 9 to 37 after it.
    let mut expected = each_once(0..40);
    expected.retain(|id, _| id % GROUPS != 1 || *id < 5);
    until("the other groups", || {
        (client.ids("events") == expected).then_some(())
    });
    until("the report", || left(&server).then_some(()));
    // Long enough for the message to come again a few times.
    thread::sleep(Duration::from_secs(5));
    assert_eq!(client.ids("events"), expected);
    assert_eq!(queue.len(), 9);
    proxy.check();
    server.kill();

    // As the README says: with the Server stopped, receive the message and delete it.
    let bad = until("the malformed message", || {
        let request = json!({"QueueUrl": queue.url, "MaxNumberOfMessages": 1});
        let answer = ask("ReceiveMessage", &request);
        answer["Messages"].get(0).cloned()
    });
    assert!(bad["Body"].as_str().unwrap().contains("five"), "{bad}");
    let request = json!({"QueueUrl": queue.url, "ReceiptHandle": bad["ReceiptHandle"]});
    ask("DeleteMessage", &request);
    let server = proxy.serving(dir.path());
    let mut expected = each_once(0..40);
    expected.remove(&5);
    until("the rest of the group", || {
        (server.client().ids("events") == expected).then_some(())
    });
    queue.wait_for_len(0);
    proxy.check();
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_fifo_dead_letter_queue_takes_a_malformed_message_and_those_it_held_back() {
    let dir = tempfile::tempdir().unwrap();
    let dead = Queue::new("dead", true, 30);
    let policy = json!({
        "deadLetterTargetArn": format!("arn:aws:sqs:elasticmq:000000000000:{}", dead.name),
        "maxReceiveCount": 3,
    });
    let attributes = json!({"VisibilityTimeout": "1", "RedrivePolicy": policy.to_string()});
    let queue = Queue::with("redrive", true, attributes);
    queue.send(bodies(0..12));
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    // Message 9 waits behind the malformed 5, and is received as often.
    dead.wait_for_len(2);
    queue.wait_for_len(0);
    let mut expected = each_once(0..12);
    expected.retain(|id, _| ![5, 9].contains(id));
    assert_eq!(client.ids("events"), expected);
    // The group goes on.
    queue.produce(13..14);
    expected.insert(13, 1);
    until("the next message", || {
        (client.ids("events") == expected).then_some(())
    });
}

#[test]
#[ignore = "needs an SQS server: tests/sqs_check.sh"]
fn a_queue_made_late_is_read_once_it_exists() {
    let dir = tempfile::tempdir().unwrap();
    let mut queue = Queue::new("late", false, 30);
    let missing = format!("{}_later", queue.name);
    queue.url = queue.url.replace(&queue.name, &missing);
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create("events", &queue.create_stream("incoming", "events"));
    until("the report", || {
        let report = "Stream 'incoming': could not read the SQS queue, and keeps trying: ";
        (server.logged(report) && server.logged("QueueDoesNotExist")).then_some(())
    });
    ask("CreateQueue", &json!({"QueueName": missing}));
    queue.produce(0..10);
    client.wait_for("events", 0..10);
}
