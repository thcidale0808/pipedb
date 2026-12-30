//! Streams against a real Kafka broker. Run with `tests/kafka_check.sh`, which starts one.

mod stream_harness;

use std::thread;
use std::time::Duration;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use stream_harness::*;

const NEEDS_BROKER: &str = "PIPEDB_KAFKA_BROKERS must name a Kafka broker";

fn brokers() -> String {
    std::env::var("PIPEDB_KAFKA_BROKERS").expect(NEEDS_BROKER)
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

fn create_stream(table: &str, stream: &str, topic: &str, group: &str) -> String {
    format!(
        "CREATE STREAM {stream} INTO {table} FROM '{topic}' \
         ENGINE KAFKA (brokers = '{}', group_id = '{group}')",
        brokers()
    )
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_killed_server_resumes_its_streams_without_creating_them_again() {
    let dir = tempfile::tempdir().unwrap();
    let topic = unique("resume");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    // The topic does not exist until the first record is sent.
    client.create(
        "events",
        &create_stream("events", "incoming", &topic, &topic),
    );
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
    server.client().create(
        "events",
        &create_stream("events", "incoming", &topic, &topic),
    );
    rows_appear_while_queried(&server, TOTAL, move || {
        for start in (0..TOTAL).step_by(500) {
            produce(&topic, start..start + 500, None);
            thread::sleep(Duration::from_millis(400));
        }
    });
}

/// The process that `crash_at` starts.
#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn crash_child() {
    crash_child_process();
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_crash_before_the_offset_commit_inserts_the_batch_again() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let topic = unique("before_commit");
    saved_stream(&data, &create_stream("events", "incoming", &topic, &topic));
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
    saved_stream(&data, &create_stream("events", "incoming", &topic, &topic));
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
    saved_stream(&data, &create_stream("events", "incoming", &topic, &topic));
    produce(&topic, 0..200, None);

    failed_insert_is_tried_again(&data, |ids| produce(&topic, ids, None));
}

#[test]
#[ignore = "needs a Kafka broker: tests/kafka_check.sh"]
fn a_bad_record_stops_its_stream_until_the_group_moves_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let topic = unique("bad");
    let good_topic = unique("good");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create(
        "events",
        &create_stream("events", "incoming", &topic, &topic),
    );
    client.create(
        "others",
        &create_stream("others", "unharmed", &good_topic, &good_topic),
    );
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
    client.create(
        "events",
        &create_stream("events", "incoming", &topic, &topic),
    );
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
