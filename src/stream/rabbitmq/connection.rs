//! A blocking client of the RabbitMQ Stream protocol, with only what reading one stream needs.
//!
//! The protocol is described in `PROTOCOL.adoc` of RabbitMQ's `rabbitmq_stream` plugin.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use super::wire::{Reader, Writer};

/// The credentials and virtual host of a broker that has its defaults.
const USER: &str = "guest";
const PASSWORD: &str = "guest";
const VIRTUAL_HOST: &str = "/";

const SUBSCRIBE: u16 = 0x07;
const DELIVER: u16 = 0x08;
const CREDIT: u16 = 0x09;
const STORE_OFFSET: u16 = 0x0a;
const QUERY_OFFSET: u16 = 0x0b;
const METADATA_UPDATE: u16 = 0x10;
const PEER_PROPERTIES: u16 = 0x11;
const SASL_HANDSHAKE: u16 = 0x12;
const SASL_AUTHENTICATE: u16 = 0x13;
const TUNE: u16 = 0x14;
const OPEN: u16 = 0x15;
const CLOSE: u16 = 0x16;
const HEARTBEAT: u16 = 0x17;
/// Set in the key of a response.
const RESPONSE: u16 = 0x8000;
const CREDIT_REFUSED: u16 = CREDIT | RESPONSE;
const VERSION: u16 = 1;

const OK: u16 = 1;
const NO_OFFSET: u16 = 19;

/// The one subscription of a connection.
const SUBSCRIPTION: u8 = 0;
/// How many chunks the broker may send ahead.
const CREDITS: u16 = 4;

/// How long the broker has to answer.
const ANSWER: Duration = Duration::from_secs(5);
/// Longer than any frame of a broker, whose chunks are a few MiB at most.
const LONGEST_FRAME: usize = 256 * 1024 * 1024;
/// The heartbeat for a broker that does not ask for one, in seconds.
const DEFAULT_HEARTBEAT: u32 = 60;

/// Why a connection cannot go on, or a request was refused.
#[derive(Debug)]
pub(super) enum Failure {
    Io(io::Error),
    /// The broker's response code.
    Refused(u16),
    Closed(u16),
    /// The stream was deleted, or moved to another node.
    StreamGone,
    TimedOut,
    /// The broker answers, but does not have the offset it was sent. The connection still works.
    NotStored,
    Garbled,
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let code = match self {
            Self::Io(error) => return write!(f, "{error}"),
            Self::StreamGone => return f.write_str("the stream was deleted or moved"),
            Self::TimedOut => return f.write_str("the broker does not answer"),
            Self::NotStored => return f.write_str("the broker has not stored the offset"),
            Self::Garbled => return f.write_str("the broker sent a frame that is not understood"),
            Self::Closed(code) => {
                f.write_str("the broker closed the connection: ")?;
                code
            }
            Self::Refused(code) => code,
        };
        match code {
            1 => f.write_str("no error"),
            2 => f.write_str("the stream does not exist"),
            6 => f.write_str("the stream is not available"),
            7..=9 => f.write_str("the broker refused the default user"),
            11 => f.write_str("the broker accepts the default user only from its own host"),
            12 => f.write_str("the default user may not use the virtual host '/'"),
            16 => f.write_str("the default user may not read the stream"),
            _ => write!(f, "RabbitMQ response code {code}"),
        }
    }
}

type Result<T> = std::result::Result<T, Failure>;

struct Frame {
    key: u16,
    body: Vec<u8>,
}

pub(super) struct Connection {
    socket: TcpStream,
    /// What has arrived of the next frame, and maybe of those after it.
    received: Vec<u8>,
    /// Chunks that arrived while waiting for something else.
    chunks: VecDeque<Vec<u8>>,
    correlation: u32,
    heartbeat: Duration,
    last_sent: Instant,
    last_received: Instant,
}

impl Connection {
    /// Connect to `host:port` and log in.
    pub fn open(address: &str) -> Result<Self> {
        let deadline = Instant::now() + ANSWER;
        let mut connection = Self::new(Self::connect(address, deadline)?)?;
        // An empty map of properties.
        connection.request(PEER_PROPERTIES, Writer::default().u32(0))?;
        connection.request(SASL_HANDSHAKE, Writer::default())?;
        let login = format!("\0{USER}\0{PASSWORD}");
        let login = Writer::default().text("PLAIN").long_bytes(login.as_bytes());
        connection.request(SASL_AUTHENTICATE, login)?;
        connection.tune()?;
        connection.request(OPEN, Writer::default().text(VIRTUAL_HOST))?;
        Ok(connection)
    }

    fn connect(address: &str, deadline: Instant) -> Result<TcpStream> {
        let mut failure = Failure::TimedOut;
        for address in address.to_socket_addrs()? {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            match TcpStream::connect_timeout(&address, left) {
                Ok(socket) => return Ok(socket),
                Err(error) => failure = error.into(),
            }
        }
        Err(failure)
    }

    fn new(socket: TcpStream) -> Result<Self> {
        socket.set_nodelay(true)?;
        socket.set_write_timeout(Some(ANSWER))?;
        let now = Instant::now();
        Ok(Self {
            socket,
            received: Vec::new(),
            chunks: VecDeque::new(),
            correlation: 0,
            heartbeat: Duration::from_secs(DEFAULT_HEARTBEAT.into()),
            last_sent: now,
            last_received: now,
        })
    }

    /// Accept the limits that the broker offers once it knows the user.
    fn tune(&mut self) -> Result<()> {
        let frame = self.expect(TUNE)?;
        let mut body = Reader(&frame.body);
        let limits = body.u32().zip(body.u32());
        let (longest_frame, heartbeat) = limits.ok_or(Failure::Garbled)?;
        let heartbeat = match heartbeat {
            0 => DEFAULT_HEARTBEAT,
            seconds => seconds,
        };
        self.heartbeat = Duration::from_secs(heartbeat.into());
        self.send(TUNE, Writer::default().u32(longest_frame).u32(heartbeat))
    }

    /// Have the broker deliver `stream` from an offset, or from the oldest message it still has.
    /// If the one at the offset is gone, that is also where it starts.
    pub fn subscribe(&mut self, stream: &str, from: Option<u64>) -> Result<()> {
        let body = Writer::default().u8(SUBSCRIPTION).text(stream);
        let body = match from {
            None => body.u16(1),
            Some(offset) => body.u16(4).u64(offset),
        };
        self.request(SUBSCRIBE, body.u16(CREDITS).u32(0)).map(drop)
    }

    /// The next chunk of the subscription, if one arrives within `timeout`.
    pub fn next_chunk(&mut self, timeout: Duration) -> Result<Option<Vec<u8>>> {
        let deadline = Instant::now() + timeout;
        while self.chunks.is_empty() {
            match self.next_frame(deadline)? {
                // An answer that came too late for its request.
                Some(_) => {}
                None if self.chunks.is_empty() => return Ok(None),
                None => {}
            }
        }
        // The broker may send another in its place.
        self.send(CREDIT, Writer::default().u8(SUBSCRIPTION).u16(1))?;
        Ok(self.chunks.pop_front())
    }

    /// Take in what has arrived, and tell the broker that this end is still there. Fails if the
    /// broker has said that the subscription is over.
    pub fn keep_alive(&mut self) -> Result<()> {
        self.send_heartbeat()?;
        // Only heartbeats come without a credit, so this ends.
        while let Some(frame) = self.read_frame(Instant::now())? {
            self.sort(frame)?;
        }
        Ok(())
    }

    /// The offset stored for a consumer of a stream, if there is one.
    pub fn query_offset(&mut self, consumer: &str, stream: &str) -> Result<Option<u64>> {
        let body = Writer::default().text(consumer).text(stream);
        match self.request(QUERY_OFFSET, body) {
            Ok(body) => Reader(&body).u64().ok_or(Failure::Garbled).map(Some),
            Err(Failure::Refused(NO_OFFSET)) => Ok(None),
            Err(failure) => Err(failure),
        }
    }

    /// Store an offset, and wait for the broker to have done so. It sends no answer to a store,
    /// so ask for the offset until it is there.
    pub fn store_offset(&mut self, consumer: &str, stream: &str, offset: u64) -> Result<()> {
        // If the stream was deleted and created again, the offset is of the old one. The new one
        // must not get it, or its records up to there would be skipped.
        self.keep_alive()?;
        let body = Writer::default().text(consumer).text(stream).u64(offset);
        self.send(STORE_OFFSET, body)?;
        let deadline = Instant::now() + ANSWER;
        while self.query_offset(consumer, stream)? != Some(offset) {
            if Instant::now() >= deadline {
                return Err(Failure::NotStored);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }

    /// Send a request, and return the body of its response if it worked.
    fn request(&mut self, key: u16, body: Writer) -> Result<Vec<u8>> {
        self.correlation = self.correlation.wrapping_add(1);
        let correlation = self.correlation;
        let mut with_id = Writer::default().u32(correlation);
        with_id.0.extend(body.0);
        self.send(key, with_id)?;
        loop {
            let frame = self.expect(key | RESPONSE)?;
            let mut reader = Reader(&frame.body);
            let head = reader.u32().zip(reader.u16());
            let (id, code) = head.ok_or(Failure::Garbled)?;
            if id == correlation {
                return match code {
                    OK => Ok(reader.0.to_vec()),
                    code => Err(Failure::Refused(code)),
                };
            }
        }
    }

    /// Wait for a frame with `key`.
    fn expect(&mut self, key: u16) -> Result<Frame> {
        let deadline = Instant::now() + ANSWER;
        loop {
            match self.next_frame(deadline)? {
                Some(frame) if frame.key == key => return Ok(frame),
                Some(_) => {}
                None if Instant::now() >= deadline => return Err(Failure::TimedOut),
                None => {}
            }
        }
    }

    fn send(&mut self, key: u16, body: Writer) -> Result<()> {
        let mut frame = Writer::default()
            .u32(4 + body.0.len() as u32)
            .u16(key)
            .u16(VERSION)
            .0;
        frame.extend(body.0);
        self.socket.write_all(&frame)?;
        self.last_sent = Instant::now();
        Ok(())
    }

    /// Read a frame, waiting until `deadline` for it. `None` if none is there by then, or if it
    /// was a chunk, which is kept, or a heartbeat.
    fn next_frame(&mut self, deadline: Instant) -> Result<Option<Frame>> {
        self.send_heartbeat()?;
        match self.read_frame(deadline)? {
            Some(frame) => self.sort(frame),
            None => Ok(None),
        }
    }

    fn send_heartbeat(&mut self) -> Result<()> {
        if self.last_sent.elapsed() >= self.heartbeat / 2 {
            self.send(HEARTBEAT, Writer::default())?;
        }
        Ok(())
    }

    /// Keep a chunk, and return an answer to a request. Fails if the frame ends the subscription.
    fn sort(&mut self, frame: Frame) -> Result<Option<Frame>> {
        let mut body = Reader(&frame.body);
        match frame.key {
            DELIVER => {
                body.u8().ok_or(Failure::Garbled)?;
                self.chunks.push_back(body.0.to_vec());
                Ok(None)
            }
            HEARTBEAT => Ok(None),
            METADATA_UPDATE => Err(Failure::StreamGone),
            // The broker answers a credit only if it does not know the subscription.
            CREDIT_REFUSED => Err(Failure::StreamGone),
            CLOSE => {
                let code = body.u32().and_then(|_| body.u16());
                Err(Failure::Closed(code.ok_or(Failure::Garbled)?))
            }
            _ => Ok(Some(frame)),
        }
    }

    fn read_frame(&mut self, deadline: Instant) -> Result<Option<Frame>> {
        loop {
            if let Some(frame) = self.take_frame()? {
                return Ok(Some(frame));
            }
            let mut arrived = [0; 64 * 1024];
            let left = deadline.saturating_duration_since(Instant::now());
            // A socket cannot wait for no time at all.
            self.socket
                .set_read_timeout(Some(left.max(Duration::from_millis(1))))?;
            match self.socket.read(&mut arrived) {
                Ok(0) => return Err(io::Error::from(ErrorKind::UnexpectedEof).into()),
                Ok(length) => {
                    self.received.extend(&arrived[..length]);
                    self.last_received = Instant::now();
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) =>
                {
                    if self.last_received.elapsed() > self.heartbeat * 2 {
                        return Err(Failure::TimedOut);
                    }
                    if Instant::now() >= deadline {
                        return Ok(None);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Take the first frame out of what has arrived, if all of it has.
    fn take_frame(&mut self) -> Result<Option<Frame>> {
        let mut reader = Reader(&self.received);
        let Some(length) = reader.u32() else {
            return Ok(None);
        };
        let length = length as usize;
        if !(4..=LONGEST_FRAME).contains(&length) {
            return Err(Failure::Garbled);
        }
        let Some(frame) = reader.take(length) else {
            return Ok(None);
        };
        let mut frame = Reader(frame);
        let head = frame.u16().zip(frame.u16());
        let (key, _version) = head.ok_or(Failure::Garbled)?;
        let body = frame.0.to_vec();
        self.received.drain(..4 + length);
        Ok(Some(Frame { key, body }))
    }
}
