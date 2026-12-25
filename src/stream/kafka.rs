//! Read one Kafka topic as the member of a consumer group.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

use crate::core::stream::KafkaOptions;
use crate::error::{Error, Result};
use crate::pg::server::Log;

/// Where a record is in its topic, and its value.
pub(crate) struct KafkaRecord {
    pub partition: i32,
    pub offset: i64,
    pub value: Option<Vec<u8>>,
}

/// The offset to resume from in each partition: the one after the last record read.
pub(crate) type Offsets = BTreeMap<i32, i64>;

/// Logs what librdkafka reports, once for each kind of error until a record arrives again, as
/// it repeats itself for as long as a broker is away.
struct Reports {
    stream: String,
    log: Arc<Log>,
    seen: Mutex<Vec<Option<RDKafkaErrorCode>>>,
}

impl Reports {
    fn report(&self, error: &KafkaError) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let code = error.rdkafka_error_code();
        if !seen.contains(&code) {
            seen.push(code);
            self.log
                .warning(&format!("Stream {}: {error}", self.stream));
        }
    }

    fn recovered(&self) {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

struct Context(Arc<Reports>);

impl ClientContext for Context {
    fn error(&self, error: KafkaError, _reason: &str) {
        self.0.report(&error);
    }
}

impl ConsumerContext for Context {}

pub(crate) struct KafkaSource {
    consumer: BaseConsumer<Context>,
    reports: Arc<Reports>,
    topic: String,
}

impl KafkaSource {
    /// Join the group and read `topic` from its committed offsets, or from its start.
    pub fn subscribe(
        stream: &str,
        topic: &str,
        options: &KafkaOptions,
        log: Arc<Log>,
    ) -> Result<Self> {
        let reports = Arc::new(Reports {
            stream: stream.to_owned(),
            log,
            seen: Mutex::default(),
        });
        let consumer: BaseConsumer<Context> = ClientConfig::new()
            .set("bootstrap.servers", &options.brokers)
            .set("group.id", &options.group_id)
            .set("client.id", "pipedb")
            // Offsets are committed only by `commit`, after the rows are durable.
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            // A group without offsets, such as one that crashed before its first commit, must
            // not skip what is already there.
            .set("auto.offset.reset", "earliest")
            .set("allow.auto.create.topics", "false")
            // A restarted Server waits this long at most for the member it replaces to expire.
            .set("session.timeout.ms", "10000")
            .set("heartbeat.interval.ms", "3000")
            .create_with_context(Context(reports.clone()))
            .map_err(Self::failed)?;
        consumer.subscribe(&[topic]).map_err(Self::failed)?;
        Ok(Self {
            consumer,
            reports,
            topic: topic.to_owned(),
        })
    }

    /// The next record, if one arrives within `timeout`. Fails on records that cannot be read,
    /// which reading on could pass over. librdkafka retries after any other error.
    pub fn poll(&self, timeout: Duration) -> Result<Option<KafkaRecord>> {
        match self.consumer.poll(timeout) {
            None => Ok(None),
            Some(Ok(message)) => {
                self.reports.recovered();
                Ok(Some(KafkaRecord {
                    partition: message.partition(),
                    offset: message.offset(),
                    value: message.payload().map(<[u8]>::to_vec),
                }))
            }
            Some(Err(error)) if Self::is_unreadable(&error) => Err(Self::failed(error)),
            Some(Err(error)) => {
                self.reports.report(&error);
                Ok(None)
            }
        }
    }

    fn is_unreadable(error: &KafkaError) -> bool {
        matches!(
            error.rdkafka_error_code(),
            Some(
                RDKafkaErrorCode::BadMessage
                    | RDKafkaErrorCode::BadCompression
                    | RDKafkaErrorCode::InvalidMessage
                    | RDKafkaErrorCode::NotImplemented
                    | RDKafkaErrorCode::UnsupportedCompressionType
            )
        )
    }

    /// Commit, and wait for the broker to have done so.
    pub fn commit(&self, offsets: &Offsets) -> Result<()> {
        let mut list = TopicPartitionList::new();
        for (&partition, &offset) in offsets {
            list.add_partition_offset(&self.topic, partition, Offset::Offset(offset))
                .map_err(Self::failed)?;
        }
        self.consumer
            .commit(&list, CommitMode::Sync)
            .map_err(Self::failed)
    }

    fn failed(error: KafkaError) -> Error {
        Error::internal(error.to_string())
    }
}
