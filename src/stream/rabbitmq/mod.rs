//! Read one RabbitMQ stream as a named consumer, whose offset the broker keeps.

mod chunk;
mod connection;
mod wire;

use std::collections::VecDeque;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use self::chunk::{Chunk, Message};
use self::connection::{Connection, Failure};
use crate::core::stream::RabbitMqOptions;
use crate::error::{Error, Result};
use crate::pg::server::Log;
use crate::stream::source::{Offsets, Polled, Record, Reports, Source};

/// The wait before the next attempt to connect.
const RECONNECT: Duration = Duration::from_secs(1);

pub(crate) struct RabbitMqSource {
    stream: String,
    options: RabbitMqOptions,
    reports: Reports,
    subscription: Option<Subscription>,
    /// Which broker to try next, and when.
    next_broker: usize,
    next_attempt: Instant,
}

impl RabbitMqSource {
    /// Read `stream` from after the offset stored for its consumer, or from its start. It
    /// connects once it is polled.
    pub fn new(name: &str, stream: &str, options: &RabbitMqOptions, log: Arc<Log>) -> Self {
        Self {
            stream: stream.to_owned(),
            options: options.clone(),
            reports: Reports::new(name, log),
            subscription: None,
            next_broker: 0,
            next_attempt: Instant::now(),
        }
    }

    /// Try one broker, so that a Stream that is told to stop does not wait for all of them.
    fn connect(&mut self) {
        let brokers: Vec<&str> = self.options.addresses().collect();
        let broker = brokers[self.next_broker % brokers.len()];
        match Subscription::open(broker, &self.stream, &self.options.consumer_name) {
            Ok(subscription) => self.subscription = Some(subscription),
            Err(failure) => {
                let message = format!("RabbitMQ at {broker}: {failure}");
                self.reports.report(message.clone(), &message);
                self.next_broker = self.next_broker.wrapping_add(1);
                self.next_attempt = Instant::now() + RECONNECT;
            }
        }
    }

    /// Give up the connection, with all that was read over it.
    fn disconnect(&mut self, failure: &Failure) {
        let message = format!("lost its connection to RabbitMQ: {failure}");
        self.reports.report(message.clone(), &message);
        self.subscription = None;
        self.next_attempt = Instant::now() + RECONNECT;
    }

    fn record(message: Message) -> Result<Record> {
        Ok(Record {
            partition: 0,
            offset: i64::try_from(message.offset)
                .map_err(|_| Error::validation("Offset is outside the int64 range"))?,
            value: message.body,
        })
    }
}

impl Source for RabbitMqSource {
    /// Fails on messages that cannot be read. After any other error it connects again, and goes
    /// on from the offset the broker has, as the stream may have been deleted and created again.
    fn poll(&mut self, timeout: Duration) -> Result<Polled> {
        let Some(subscription) = &mut self.subscription else {
            let wait = self.next_attempt.saturating_duration_since(Instant::now());
            if wait.is_zero() {
                self.connect();
            } else {
                thread::sleep(wait.min(timeout));
            }
            return Ok(Polled::Nothing);
        };
        if let Some(message) = subscription.unread.pop_front() {
            return Self::record(message).map(Polled::Record);
        }
        if let Some(error) = subscription.unreadable.take() {
            return Err(error);
        }
        match subscription.receive(timeout) {
            Ok(true) => {
                self.reports.recovered();
                Ok(Polled::Nothing)
            }
            Ok(false) => Ok(Polled::Nothing),
            Err(failure) => {
                self.disconnect(&failure);
                Ok(Polled::Restarted)
            }
        }
    }

    /// RabbitMQ keeps the offset of the last record a consumer is done with, not of the next.
    fn commit(&mut self, offsets: &Offsets) -> Result<()> {
        let Some(last) = offsets
            .get(&0)
            .and_then(|next| u64::try_from(next - 1).ok())
        else {
            return Ok(());
        };
        let Some(subscription) = &mut self.subscription else {
            return Err(Error::internal("not connected to RabbitMQ"));
        };
        let connection = &mut subscription.connection;
        connection
            .store_offset(&self.options.consumer_name, &self.stream, last)
            .map_err(|failure| Error::internal(failure.to_string()))
    }

    fn keep_alive(&mut self) {
        if let Some(subscription) = &mut self.subscription
            && let Err(failure) = subscription.connection.keep_alive()
        {
            self.disconnect(&failure);
        }
    }

    fn place(&self, record: &Record) -> String {
        format!("at offset {}", record.offset)
    }
}

/// A connection over which the broker delivers the stream.
struct Subscription {
    connection: Connection,
    /// The first offset to read.
    from: u64,
    unread: VecDeque<Message>,
    /// What is wrong with the message after those in `unread`.
    unreadable: Option<Error>,
}

impl Subscription {
    fn open(broker: &str, stream: &str, consumer: &str) -> std::result::Result<Self, Failure> {
        let mut connection = Connection::open(broker)?;
        let from = connection
            .query_offset(consumer, stream)?
            .map(|done| done.saturating_add(1));
        connection.subscribe(stream, from)?;
        Ok(Self {
            connection,
            from: from.unwrap_or(0),
            unread: VecDeque::new(),
            unreadable: None,
        })
    }

    /// Read the next chunk, if one arrives within `timeout`.
    fn receive(&mut self, timeout: Duration) -> std::result::Result<bool, Failure> {
        let Some(bytes) = self.connection.next_chunk(timeout)? else {
            return Ok(false);
        };
        let chunk = Chunk::read(&bytes, self.from);
        self.unread = chunk.messages.into();
        self.unreadable = chunk.failure;
        Ok(true)
    }
}
