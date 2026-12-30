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
        let stored = connection.store_offset(&self.options.consumer_name, &self.stream, last);
        stored.map_err(|failure| {
            // What the broker said is said only once, so the next poll would not hear of it.
            if !matches!(failure, Failure::NotStored) {
                self.disconnect(&failure);
            }
            Error::internal(failure.to_string())
        })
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

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    use super::chunk::tests::{chunk, data, simple};
    use super::wire::Writer;
    use super::*;

    /// Writes a frame, whose body starts with `body`.
    fn send(socket: &mut TcpStream, key: u16, body: Writer) {
        let mut frame = Writer::default().u16(key).u16(1).0;
        frame.extend(body.0);
        let frame = Writer::default().long_bytes(&frame).0;
        socket.write_all(&frame).unwrap();
    }

    /// A broker without stored offsets, whose stream has one message. When the first connection
    /// stores an offset, it only answers that the stream is gone.
    fn serve(mut socket: TcpStream, first: bool) -> std::io::Result<()> {
        loop {
            let mut length = [0; 4];
            socket.read_exact(&mut length)?;
            let mut frame = vec![0; u32::from_be_bytes(length) as usize];
            socket.read_exact(&mut frame)?;
            let key = u16::from_be_bytes([frame[0], frame[1]]);
            let answer = |code| {
                let mut answer = Writer::default();
                answer.0.extend(&frame[4..8]);
                answer.u16(code).u64(0)
            };
            match key {
                0x0a if first => send(&mut socket, 0x10, Writer::default().u16(6).text("s")),
                0x0b => send(&mut socket, 0x800b, answer(19)),
                0x07 => {
                    send(&mut socket, 0x8007, answer(1));
                    let body: &[u8] = if first { b"old" } else { b"new" };
                    let mut delivery = Writer::default().u8(0);
                    delivery.0.extend(chunk(0, &[simple(&data(body))]));
                    send(&mut socket, 0x08, delivery);
                }
                0x13 => {
                    send(&mut socket, 0x8013, answer(1));
                    send(&mut socket, 0x14, Writer::default().u32(1 << 20).u32(60));
                }
                0x11 | 0x12 | 0x15 => send(&mut socket, key | 0x8000, answer(1)),
                _ => {}
            }
        }
    }

    #[test]
    fn a_stream_that_is_gone_during_a_commit_is_read_again() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let options = RabbitMqOptions {
            brokers: listener.local_addr().unwrap().to_string(),
            consumer_name: "c".into(),
        };
        thread::spawn(move || {
            for (number, socket) in listener.incoming().enumerate() {
                let socket = socket.unwrap();
                thread::spawn(move || serve(socket, number == 0));
            }
        });
        let log = Arc::new(Log::stderr(false));
        let mut source = RabbitMqSource::new("s", "s", &options, log);
        let next = |source: &mut RabbitMqSource| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                let polled = source.poll(Duration::from_millis(50)).unwrap();
                if let Polled::Record(record) = polled {
                    return record.value.unwrap();
                }
            }
            panic!("no record arrived");
        };
        assert_eq!(next(&mut source), b"old");
        let error = source.commit(&Offsets::from([(0, 1)])).unwrap_err();
        assert_eq!(error.message, "the stream was deleted or moved");
        assert_eq!(next(&mut source), b"new");
    }
}
