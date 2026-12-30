//! Read one Kafka topic as the member of a consumer group.

use std::sync::Arc;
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
use crate::stream::source::{Offsets, Polled, Record, Reports, Source};

struct Context(Arc<Reports>);

impl Context {
    fn report(reports: &Reports, error: &KafkaError) {
        let kind = format!("{:?}", error.rdkafka_error_code());
        reports.report(kind, &error.to_string());
    }
}

impl ClientContext for Context {
    fn error(&self, error: KafkaError, _reason: &str) {
        Self::report(&self.0, &error);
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
        let reports = Arc::new(Reports::new(stream, log));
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

    fn failed(error: KafkaError) -> Error {
        Error::internal(error.to_string())
    }
}

impl Source for KafkaSource {
    /// Fails on records that cannot be read. librdkafka retries after any other error.
    fn poll(&mut self, timeout: Duration) -> Result<Polled> {
        match self.consumer.poll(timeout) {
            None => Ok(Polled::Nothing),
            Some(Ok(message)) => {
                self.reports.recovered();
                Ok(Polled::Record(Record {
                    partition: message.partition(),
                    offset: message.offset(),
                    value: message.payload().map(<[u8]>::to_vec),
                }))
            }
            Some(Err(error)) if Self::is_unreadable(&error) => Err(Self::failed(error)),
            Some(Err(error)) => {
                Context::report(&self.reports, &error);
                Ok(Polled::Nothing)
            }
        }
    }

    fn commit(&mut self, offsets: &Offsets) -> Result<()> {
        let mut list = TopicPartitionList::new();
        for (&partition, &offset) in offsets {
            list.add_partition_offset(&self.topic, partition, Offset::Offset(offset))
                .map_err(Self::failed)?;
        }
        self.consumer
            .commit(&list, CommitMode::Sync)
            .map_err(Self::failed)
    }

    fn place(&self, record: &Record) -> String {
        format!(
            "in partition {} at offset {}",
            record.partition, record.offset
        )
    }
}
