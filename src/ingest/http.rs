//! As much of HTTP/1.1 as one request on a connection needs.

use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

const MAX_HEAD: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;

/// How much, and for how long, to read what a client still sends after an answer. A close with
/// unread input could take the answer back.
const DRAIN_BYTES: usize = 4 * 1024 * 1024;
const DRAIN_TIME: Duration = Duration::from_secs(1);

/// An answer, whose body is a JSON object.
#[derive(Debug, PartialEq)]
pub struct Response {
    status: u16,
    header: Option<&'static str>,
    body: Json,
}

impl Response {
    pub fn staged(id: u64) -> Self {
        Self {
            status: 202,
            header: None,
            body: json!({"status": "staged", "id": id}),
        }
    }

    pub fn error(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            header: None,
            body: json!({"error": message.into()}),
        }
    }

    pub fn with_header(self, header: &'static str) -> Self {
        Self {
            header: Some(header),
            ..self
        }
    }

    fn reason(&self) -> &'static str {
        match self.status {
            202 => "Accepted",
            400 => "Bad Request",
            401 => "Unauthorized",
            404 => "Not Found",
            405 => "Method Not Allowed",
            408 => "Request Timeout",
            411 => "Length Required",
            413 => "Content Too Large",
            431 => "Request Header Fields Too Large",
            503 => "Service Unavailable",
            _ => "Internal Server Error",
        }
    }

    fn bytes(&self) -> Vec<u8> {
        let body = format!("{}\n", self.body);
        let header = self
            .header
            .map_or(String::new(), |line| format!("{line}\r\n"));
        format!(
            "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n{header}\r\n{body}",
            self.status,
            self.reason(),
            body.len(),
        )
        .into_bytes()
    }
}

/// Why there is no request to answer as asked.
#[derive(Debug)]
pub enum Failure {
    Answer(Response),
    /// The client has gone, or never sent anything.
    Gone,
}

impl From<Response> for Failure {
    fn from(response: Response) -> Self {
        Self::Answer(response)
    }
}

/// The request line and the headers that matter.
#[derive(Debug, PartialEq)]
pub struct Head {
    pub method: String,
    pub path: String,
    /// The token of an `Authorization: Bearer` header.
    pub bearer: Option<Vec<u8>>,
    length: Option<u64>,
    chunked: bool,
    expects_continue: bool,
}

impl Head {
    /// Read a whole head, or return None if more of it is to come. Also returns its size.
    fn parse(data: &[u8]) -> Result<Option<(Self, usize)>, Response> {
        let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        let size = match request.parse(data) {
            Ok(httparse::Status::Complete(size)) => size,
            Ok(httparse::Status::Partial) => return Ok(None),
            Err(httparse::Error::TooManyHeaders) => {
                return Err(Response::error(431, "Too many headers"));
            }
            Err(_) => return Err(Response::error(400, "Not an HTTP/1.1 request")),
        };
        let mut head = Self {
            method: request.method.unwrap_or_default().to_owned(),
            path: request.path.unwrap_or_default().to_owned(),
            bearer: None,
            length: None,
            chunked: false,
            expects_continue: false,
        };
        let mut authorized = false;
        for header in request.headers.iter() {
            let value = header.value.trim_ascii();
            let named = |name: &str| header.name.eq_ignore_ascii_case(name);
            if named("content-length") {
                let digits = !value.is_empty() && value.iter().all(u8::is_ascii_digit);
                let length = std::str::from_utf8(value)
                    .ok()
                    .filter(|_| digits && head.length.is_none())
                    .and_then(|value| value.parse().ok());
                if length.is_none() {
                    return Err(Response::error(400, "Invalid Content-Length"));
                }
                head.length = length;
            } else if named("transfer-encoding") {
                head.chunked = true;
            } else if named("expect") {
                head.expects_continue = value.eq_ignore_ascii_case(b"100-continue");
            } else if named("authorization") {
                if authorized {
                    return Err(Response::error(400, "More than one Authorization header"));
                }
                authorized = true;
                head.bearer = value
                    .split_at_checked(7)
                    .filter(|(scheme, _)| scheme.eq_ignore_ascii_case(b"bearer "))
                    .map(|(_, token)| token.trim_ascii().to_vec());
            }
        }
        Ok(Some((head, size)))
    }
}

/// A connection, from which one request is read before a deadline.
pub struct Connection {
    stream: TcpStream,
    deadline: Instant,
    /// What was read and not yet used.
    buffer: Vec<u8>,
}

impl Connection {
    pub fn new(stream: TcpStream, time: Duration) -> io::Result<Self> {
        stream.set_write_timeout(Some(time))?;
        Ok(Self {
            stream,
            deadline: Instant::now() + time,
            buffer: Vec::new(),
        })
    }

    /// Read more into the buffer.
    fn fill(&mut self) -> Result<(), Failure> {
        let late = || Response::error(408, "The request took too long to arrive");
        let left = self.deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(late().into());
        }
        // Fails only for a duration of zero.
        let _ = self.stream.set_read_timeout(Some(left));
        let mut chunk = [0; 16 * 1024];
        match self.stream.read(&mut chunk) {
            Ok(0) => Err(Failure::Gone),
            Ok(read) => {
                self.buffer.extend_from_slice(&chunk[..read]);
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                Err(late().into())
            }
            Err(_) => Err(Failure::Gone),
        }
    }

    pub fn head(&mut self) -> Result<Head, Failure> {
        loop {
            if let Some((head, size)) = Head::parse(&self.buffer)? {
                self.buffer.drain(..size);
                return Ok(head);
            }
            if self.buffer.len() >= MAX_HEAD {
                return Err(Response::error(431, "The headers are too long").into());
            }
            self.fill()?;
        }
    }

    /// The body that belongs to `head`, of at most `most` bytes.
    pub fn body(&mut self, head: &Head, most: usize) -> Result<Vec<u8>, Failure> {
        let length = match head.length {
            Some(length) if !head.chunked => length,
            _ => {
                let message = "The body needs a Content-Length, and no Transfer-Encoding";
                return Err(Response::error(411, message).into());
            }
        };
        let Some(length) = usize::try_from(length)
            .ok()
            .filter(|&length| length <= most)
        else {
            let message = format!("A record can have at most {most} bytes");
            return Err(Response::error(413, message).into());
        };
        if head.expects_continue && self.buffer.len() < length {
            let interim = self.stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
            interim.map_err(|_| Failure::Gone)?;
        }
        while self.buffer.len() < length {
            self.fill()?;
        }
        self.buffer.truncate(length);
        Ok(std::mem::take(&mut self.buffer))
    }

    /// Tell a client that no request will be read. It may miss that, as this does not wait.
    pub fn refuse(mut stream: TcpStream) {
        let response = Response::error(503, "Too many requests at once");
        let _ = stream.set_nonblocking(true);
        let _ = stream.write_all(&response.bytes());
        let _ = stream.shutdown(Shutdown::Write);
    }

    /// Send the answer and close.
    pub fn answer(mut self, response: &Response) -> io::Result<()> {
        self.stream.write_all(&response.bytes())?;
        self.stream.shutdown(Shutdown::Write)?;
        self.deadline = Instant::now() + DRAIN_TIME;
        let mut drained = 0;
        while drained < DRAIN_BYTES && self.fill().is_ok() {
            drained += self.buffer.len();
            self.buffer.clear();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(headers: &str) -> Result<Head, u16> {
        let text = format!("POST /v1/ingest/a HTTP/1.1\r\n{headers}\r\n");
        match Head::parse(text.as_bytes()) {
            Ok(head) => Ok(head.expect("a whole head").0),
            Err(response) => Err(response.status),
        }
    }

    #[test]
    fn heads_are_read() {
        let head = parse(
            "host: x\r\nCONTENT-LENGTH: 12\r\nauthorization: bearer  t0ken\r\nExpect: 100-Continue\r\n",
        )
        .unwrap();
        let expected = Head {
            method: "POST".into(),
            path: "/v1/ingest/a".into(),
            bearer: Some(b"t0ken".to_vec()),
            length: Some(12),
            chunked: false,
            expects_continue: true,
        };
        assert_eq!(head, expected);
        assert_eq!(Head::parse(b"POST / HTTP/1.1\r\nHost: x\r\n"), Ok(None));
        assert_eq!(parse("Authorization: Basic abc\r\n").unwrap().bearer, None);
    }

    #[test]
    fn ambiguous_and_malformed_heads_are_refused() {
        for (headers, status) in [
            ("Content-Length: 1\r\nContent-Length: 1\r\n", 400),
            ("Content-Length: +1\r\n", 400),
            ("Content-Length:\r\n", 400),
            ("Content-Length: 99999999999999999999999\r\n", 400),
            ("Content-Length : 1\r\n", 400),
            (
                "Authorization: Bearer a\r\nAuthorization: Bearer b\r\n",
                400,
            ),
            (&"a: b\r\n".repeat(MAX_HEADERS + 1), 431),
        ] {
            assert_eq!(parse(headers), Err(status), "{headers}");
        }
    }
}
