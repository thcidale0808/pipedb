//! Postgres protocol v3 messages, with no sockets. Mirrors `pipedb/pg/messages.py`.
//!
//! Every message has an `encode` method that returns its bytes on the wire. The `decode` methods
//! read one message from the front of a buffer and return it with the bytes consumed, or `None`
//! when the buffer does not yet hold a whole frame. A malformed message is a [`ProtocolError`];
//! its `consumed` says whether the stream can continue.
//!
//! Frontend and backend messages reuse type bytes with different meanings, so each direction has
//! its own decoder. The first client message has no type byte: [`StartupPhaseMessage`].

use std::fmt::Write as _;

use crate::core::python::PyRepr;
use crate::pg::oids::{type_oid, type_size};
use crate::types::ColumnType;

pub const PROTOCOL_MAJOR: u16 = 3;
pub const PROTOCOL_VERSION: u32 = (PROTOCOL_MAJOR as u32) << 16; // 3.0
pub const SSL_REQUEST_CODE: u32 = 80877103;
pub const GSSENC_REQUEST_CODE: u32 = 80877104;
pub const CANCEL_REQUEST_CODE: u32 = 80877102;

pub const TEXT_FORMAT: i16 = 0;
pub const BINARY_FORMAT: i16 = 1;

// Limits on a frame's length field, so a bad length cannot make the caller buffer forever.
// The first two match Postgres; it allows 1 GB for the messages that carry SQL or values.
pub const MAX_STARTUP_LENGTH: i32 = 10_004;
pub const MAX_SMALL_MESSAGE_LENGTH: i32 = 10_000;
pub const MAX_LARGE_MESSAGE_LENGTH: i32 = 64 * 1024 * 1024;

/// A message does not follow the protocol.
///
/// `consumed` is the size of the bad frame when the whole frame was read, so the caller can report
/// the error, skip the frame and go on. It is `None` when the frame's end is unknown (bad length
/// or message type) and the connection must close.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtocolError {
    pub message: String,
    pub consumed: Option<usize>,
}

impl ProtocolError {
    pub const CODE: &str = "PROTOCOL_VIOLATION";

    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            consumed: None,
        }
    }
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", Self::CODE, self.message)
    }
}

impl std::error::Error for ProtocolError {}

type Result<T> = std::result::Result<T, ProtocolError>;

/// Python's `repr()` of bytes. Of a `str`, `core::python::PyRepr` is it.
pub struct Repr;

impl Repr {
    pub fn bytes(value: &[u8]) -> String {
        let quote = Self::quote(value.contains(&b'\''), value.contains(&b'"'));
        let mut out = format!("b{quote}");
        for &byte in value {
            match byte {
                b'\\' => out.push_str("\\\\"),
                b'\t' => out.push_str("\\t"),
                b'\n' => out.push_str("\\n"),
                b'\r' => out.push_str("\\r"),
                _ if char::from(byte) == quote => {
                    out.push('\\');
                    out.push(quote);
                }
                0x20..=0x7e => out.push(char::from(byte)),
                _ => {
                    let _ = write!(out, "\\x{byte:02x}");
                }
            }
        }
        out.push(quote);
        out
    }

    fn quote(has_single: bool, has_double: bool) -> char {
        if has_single && !has_double { '"' } else { '\'' }
    }
}

/// Reads fields from one complete message body.
struct Reader<'a> {
    body: &'a [u8],
    pos: usize,
    name: &'static str,
}

impl<'a> Reader<'a> {
    /// Read a whole frame's body with `read`, recording the frame size on any error.
    fn read_body<T>(
        body: &'a [u8],
        name: &'static str,
        consumed: usize,
        read: impl FnOnce(&mut Reader<'a>) -> Result<T>,
    ) -> Result<T> {
        let mut reader = Reader { body, pos: 0, name };
        read(&mut reader)
            .and_then(|message| reader.done().map(|()| message))
            .map_err(|error| ProtocolError {
                consumed: Some(consumed),
                ..error
            })
    }

    fn fail(&self, what: impl std::fmt::Display) -> ProtocolError {
        ProtocolError::new(format!("{} message {what}", self.name))
    }

    fn take(&mut self, size: usize) -> Result<&'a [u8]> {
        if size > self.body.len() - self.pos {
            return Err(self.fail("is shorter than its fields"));
        }
        let chunk = &self.body[self.pos..self.pos + size];
        self.pos += size;
        Ok(chunk)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self
            .take(N)?
            .try_into()
            .expect("take returns the size asked for"))
    }

    fn int16(&mut self) -> Result<i16> {
        self.array().map(i16::from_be_bytes)
    }

    fn int32(&mut self) -> Result<i32> {
        self.array().map(i32::from_be_bytes)
    }

    fn uint16(&mut self) -> Result<u16> {
        self.array().map(u16::from_be_bytes)
    }

    fn uint32(&mut self) -> Result<u32> {
        self.array().map(u32::from_be_bytes)
    }

    fn char(&mut self) -> Result<char> {
        let value = self.take(1)?;
        if !value.is_ascii() {
            return Err(self.fail(format!("has a non-ASCII code {}", Repr::bytes(value))));
        }
        Ok(char::from(value[0]))
    }

    fn cstring(&mut self) -> Result<String> {
        let Some(size) = self.body[self.pos..].iter().position(|&b| b == 0) else {
            return Err(self.fail("has an unterminated string"));
        };
        let raw = self.take(size)?;
        self.pos += 1;
        match std::str::from_utf8(raw) {
            Ok(text) => Ok(text.to_owned()),
            Err(_) => Err(self.fail("has a string that is not UTF-8")),
        }
    }

    fn done(&self) -> Result<()> {
        if self.pos == self.body.len() {
            Ok(())
        } else {
            Err(self.fail("has trailing bytes"))
        }
    }

    fn values(&mut self) -> Result<Vec<Option<Vec<u8>>>> {
        let count = self.uint16()?;
        let mut values = Vec::new();
        for _ in 0..count {
            let size = self.int32()?;
            values.push(match size {
                -1 => None,
                ..-1 => return Err(ProtocolError::new(format!("Invalid value length {size}"))),
                _ => Some(self.take(size as usize)?.to_vec()),
            });
        }
        Ok(values)
    }

    fn formats(&mut self) -> Result<Vec<i16>> {
        let count = self.uint16()?;
        let formats = (0..count)
            .map(|_| self.int16())
            .collect::<Result<Vec<_>>>()?;
        if let Some(code) = formats
            .iter()
            .find(|&&c| c != TEXT_FORMAT && c != BINARY_FORMAT)
        {
            return Err(ProtocolError::new(format!("Unknown format code {code}")));
        }
        Ok(formats)
    }

    fn oids(&mut self) -> Result<Vec<u32>> {
        let count = self.uint16()?;
        (0..count).map(|_| self.uint32()).collect()
    }

    fn target(&mut self) -> Result<Target> {
        match self.char()? {
            'S' => Ok(Target::Statement),
            'P' => Ok(Target::Portal),
            kind => {
                let kind = PyRepr(kind.encode_utf8(&mut [0; 4])).to_string();
                Err(ProtocolError::new(format!(
                    "Unknown target kind {kind}; expected 'S' or 'P'"
                )))
            }
        }
    }
}

/// Appends a message's fields to a buffer.
struct Writer<'a> {
    out: &'a mut Vec<u8>,
}

impl Writer<'_> {
    /// Append one frame, with the length that `body` turns out to have. On an error `out` is
    /// left as it was.
    fn frame(
        out: &mut Vec<u8>,
        type_byte: Option<u8>,
        body: impl FnOnce(&mut Writer<'_>) -> Result<()>,
    ) -> Result<()> {
        let start = out.len();
        out.extend(type_byte);
        let length_at = out.len();
        out.extend([0; 4]);
        let result = body(&mut Writer { out }).and_then(|()| {
            i32::try_from(out.len() - length_at).map_err(|_| Self::too_big('i', i32::MAX as u64))
        });
        match result {
            Ok(length) => {
                out[length_at..length_at + 4].copy_from_slice(&length.to_be_bytes());
                Ok(())
            }
            Err(error) => {
                out.truncate(start);
                Err(error)
            }
        }
    }

    fn too_big(format: char, max: u64) -> ProtocolError {
        let range = if format == 'H' {
            format!("0 <= number <= {max}")
        } else {
            format!("-{} <= number <= {max}", max + 1)
        };
        ProtocolError::new(format!(
            "Value does not fit its protocol field: '{format}' format requires {range}"
        ))
    }

    fn bytes(&mut self, value: &[u8]) {
        self.out.extend_from_slice(value);
    }

    fn int16(&mut self, value: i16) {
        self.bytes(&value.to_be_bytes());
    }

    fn int32(&mut self, value: i32) {
        self.bytes(&value.to_be_bytes());
    }

    fn uint16(&mut self, value: u16) {
        self.bytes(&value.to_be_bytes());
    }

    fn uint32(&mut self, value: u32) {
        self.bytes(&value.to_be_bytes());
    }

    fn count(&mut self, count: usize) -> Result<()> {
        let count = u16::try_from(count).map_err(|_| Self::too_big('H', u16::MAX.into()))?;
        self.uint16(count);
        Ok(())
    }

    fn cstring(&mut self, value: &str) -> Result<()> {
        if value.contains('\0') {
            return Err(ProtocolError::new("Protocol strings cannot contain NUL"));
        }
        self.bytes(value.as_bytes());
        self.out.push(0);
        Ok(())
    }

    fn char(&mut self, value: char) -> Result<()> {
        if !value.is_ascii() || value == '\0' {
            let code = PyRepr(value.encode_utf8(&mut [0; 4])).to_string();
            return Err(ProtocolError::new(format!(
                "Invalid one-letter code {code}"
            )));
        }
        self.out.push(value as u8);
        Ok(())
    }

    fn values(&mut self, values: &[Option<Vec<u8>>]) -> Result<()> {
        self.count(values.len())?;
        for value in values {
            match value {
                None => self.int32(-1),
                Some(value) => {
                    let size = i32::try_from(value.len())
                        .map_err(|_| Self::too_big('i', i32::MAX as u64))?;
                    self.int32(size);
                    self.bytes(value);
                }
            }
        }
        Ok(())
    }

    fn formats(&mut self, formats: &[i16]) -> Result<()> {
        self.count(formats.len())?;
        formats.iter().for_each(|&code| self.int16(code));
        Ok(())
    }

    fn oids(&mut self, oids: &[u32]) -> Result<()> {
        self.count(oids.len())?;
        oids.iter().for_each(|&oid| self.uint32(oid));
        Ok(())
    }
}

/// The length field at `offset`, or `None` if the frame is not all in the buffer.
fn complete_length(buffer: &[u8], offset: usize, limit: i32) -> Result<Option<usize>> {
    let Some(field) = buffer.get(offset..offset + 4) else {
        return Ok(None);
    };
    let length = i32::from_be_bytes(field.try_into().expect("four bytes"));
    if !(4..=limit).contains(&length) {
        return Err(ProtocolError::new(format!(
            "Invalid message length {length}"
        )));
    }
    let length = length as usize;
    Ok((buffer.len() >= offset + length).then_some(length))
}

/// The first message a client sends, which has no type byte.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StartupPhaseMessage {
    /// Connection parameters as `(name, value)` pairs, and the 3.x minor version asked for. A
    /// server that gets a minor version above its own replies NegotiateProtocolVersion.
    Startup {
        parameters: Vec<(String, String)>,
        minor_version: u16,
    },
    SslRequest,
    GssEncRequest,
    CancelRequest {
        process_id: u32,
        secret_key: u32,
    },
}

impl StartupPhaseMessage {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        Writer::frame(&mut out, None, |w| {
            match self {
                Self::Startup {
                    parameters,
                    minor_version,
                } => {
                    w.uint16(PROTOCOL_MAJOR);
                    w.uint16(*minor_version);
                    for (name, value) in parameters {
                        w.cstring(name)?;
                        w.cstring(value)?;
                    }
                    w.bytes(&[0]);
                }
                Self::SslRequest => w.uint32(SSL_REQUEST_CODE),
                Self::GssEncRequest => w.uint32(GSSENC_REQUEST_CODE),
                Self::CancelRequest {
                    process_id,
                    secret_key,
                } => {
                    w.uint32(CANCEL_REQUEST_CODE);
                    w.uint32(*process_id);
                    w.uint32(*secret_key);
                }
            }
            Ok(())
        })?;
        Ok(out)
    }

    pub fn decode(buffer: &[u8]) -> Result<Option<(Self, usize)>> {
        let Some(length) = complete_length(buffer, 0, MAX_STARTUP_LENGTH)? else {
            return Ok(None);
        };
        let message = Reader::read_body(&buffer[4..length], "Startup", length, Self::read)?;
        Ok(Some((message, length)))
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self> {
        let code = reader.uint32()?;
        match code {
            SSL_REQUEST_CODE => return Ok(Self::SslRequest),
            GSSENC_REQUEST_CODE => return Ok(Self::GssEncRequest),
            CANCEL_REQUEST_CODE => {
                let (process_id, secret_key) = (reader.uint32()?, reader.uint32()?);
                return Ok(Self::CancelRequest {
                    process_id,
                    secret_key,
                });
            }
            _ => {}
        }
        let (major, minor_version) = ((code >> 16) as u16, code as u16);
        if major != PROTOCOL_MAJOR {
            return Err(ProtocolError::new(format!(
                "Unsupported protocol version {major}.{minor_version}"
            )));
        }
        let mut parameters = Vec::new();
        loop {
            let name = reader.cstring()?;
            if name.is_empty() {
                return Ok(Self::Startup {
                    parameters,
                    minor_version,
                });
            }
            parameters.push((name, reader.cstring()?));
        }
    }
}

/// What Describe and Close name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Target {
    Statement,
    Portal,
}

impl Target {
    fn code(self) -> u8 {
        match self {
            Self::Statement => b'S',
            Self::Portal => b'P',
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Parse {
    pub statement: String,
    pub query: String,
    pub param_types: Vec<u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Bind {
    pub portal: String,
    pub statement: String,
    pub params: Vec<Option<Vec<u8>>>,
    pub param_formats: Vec<i16>,
    pub result_formats: Vec<i16>,
}

/// A client message after startup.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FrontendMessage {
    Query { sql: String },
    Parse(Parse),
    Bind(Bind),
    Describe { kind: Target, name: String },
    Execute { portal: String, max_rows: i32 },
    Close { kind: Target, name: String },
    Sync,
    Flush,
    Terminate,
}

impl FrontendMessage {
    pub const QUERY: u8 = b'Q';
    pub const SYNC: u8 = b'S';
    pub const TERMINATE: u8 = b'X';

    pub fn type_byte(&self) -> u8 {
        match self {
            Self::Query { .. } => Self::QUERY,
            Self::Parse(_) => b'P',
            Self::Bind(_) => b'B',
            Self::Describe { .. } => b'D',
            Self::Execute { .. } => b'E',
            Self::Close { .. } => b'C',
            Self::Sync => Self::SYNC,
            Self::Flush => b'H',
            Self::Terminate => Self::TERMINATE,
        }
    }

    /// The message's name, for the log.
    pub fn name(&self) -> &'static str {
        Self::name_of(self.type_byte()).expect("every message has a name")
    }

    fn name_of(type_byte: u8) -> Option<&'static str> {
        Some(match type_byte {
            b'Q' => "Query",
            b'P' => "Parse",
            b'B' => "Bind",
            b'D' => "Describe",
            b'E' => "Execute",
            b'C' => "Close",
            b'S' => "Sync",
            b'H' => "Flush",
            b'X' => "Terminate",
            _ => return None,
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        Writer::frame(&mut out, Some(self.type_byte()), |w| {
            match self {
                Self::Query { sql } => w.cstring(sql)?,
                Self::Parse(parse) => {
                    w.cstring(&parse.statement)?;
                    w.cstring(&parse.query)?;
                    w.oids(&parse.param_types)?;
                }
                Self::Bind(bind) => {
                    w.cstring(&bind.portal)?;
                    w.cstring(&bind.statement)?;
                    w.formats(&bind.param_formats)?;
                    w.values(&bind.params)?;
                    w.formats(&bind.result_formats)?;
                }
                Self::Describe { kind, name } | Self::Close { kind, name } => {
                    w.bytes(&[kind.code()]);
                    w.cstring(name)?;
                }
                Self::Execute { portal, max_rows } => {
                    w.cstring(portal)?;
                    w.int32(*max_rows);
                }
                Self::Sync | Self::Flush | Self::Terminate => {}
            }
            Ok(())
        })?;
        Ok(out)
    }

    pub fn decode(buffer: &[u8]) -> Result<Option<(Self, usize)>> {
        let Some(&type_byte) = buffer.first() else {
            return Ok(None);
        };
        let Some(name) = Self::name_of(type_byte) else {
            let code = Repr::bytes(&[type_byte]);
            return Err(ProtocolError::new(format!(
                "Unknown frontend message type {code}"
            )));
        };
        let limit = match type_byte {
            b'Q' | b'P' | b'B' => MAX_LARGE_MESSAGE_LENGTH,
            _ => MAX_SMALL_MESSAGE_LENGTH,
        };
        let Some(length) = complete_length(buffer, 1, limit)? else {
            return Ok(None);
        };
        let consumed = 1 + length;
        let message = Reader::read_body(&buffer[5..consumed], name, consumed, |reader| {
            Self::read(type_byte, reader)
        })?;
        Ok(Some((message, consumed)))
    }

    fn read(type_byte: u8, reader: &mut Reader<'_>) -> Result<Self> {
        Ok(match type_byte {
            b'Q' => Self::Query {
                sql: reader.cstring()?,
            },
            b'P' => Self::Parse(Parse {
                statement: reader.cstring()?,
                query: reader.cstring()?,
                param_types: reader.oids()?,
            }),
            b'B' => {
                let portal = reader.cstring()?;
                let statement = reader.cstring()?;
                let param_formats = reader.formats()?;
                let params = reader.values()?;
                let (formats, count) = (param_formats.len(), params.len());
                if formats > 1 && formats != count {
                    return Err(ProtocolError::new(format!(
                        "Bind message has {formats} parameter formats but {count} parameters"
                    )));
                }
                let result_formats = reader.formats()?;
                Self::Bind(Bind {
                    portal,
                    statement,
                    params,
                    param_formats,
                    result_formats,
                })
            }
            b'D' => Self::Describe {
                kind: reader.target()?,
                name: reader.cstring()?,
            },
            b'E' => Self::Execute {
                portal: reader.cstring()?,
                max_rows: reader.int32()?,
            },
            b'C' => Self::Close {
                kind: reader.target()?,
                name: reader.cstring()?,
            },
            b'S' => Self::Sync,
            b'H' => Self::Flush,
            _ => Self::Terminate,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FieldDescription {
    pub name: String,
    pub type_oid: u32,
    pub type_size: i16,
    pub type_modifier: i32,
    pub format: i16,
    pub table_oid: u32,
    pub column_number: i16,
}

impl FieldDescription {
    pub fn new(name: impl Into<String>, type_oid: u32, type_size: i16) -> Self {
        Self {
            name: name.into(),
            type_oid,
            type_size,
            type_modifier: -1,
            format: TEXT_FORMAT,
            table_oid: 0,
            column_number: 0,
        }
    }

    /// Describe a pipedb column in text format.
    pub fn for_column(name: impl Into<String>, column_type: ColumnType) -> Self {
        Self::new(name, type_oid(column_type), type_size(column_type))
    }
}

/// Error fields as `(code, text)` pairs: `S` severity, `C` SQLSTATE, `M` message.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ErrorResponse {
    pub fields: Vec<(char, String)>,
}

impl ErrorResponse {
    pub fn of(sqlstate: &str, message: impl Into<String>, severity: &str) -> Self {
        Self {
            fields: vec![
                ('S', severity.into()),
                ('V', severity.into()),
                ('C', sqlstate.into()),
                ('M', message.into()),
            ],
        }
    }

    pub fn field(&self, code: char) -> Option<&str> {
        self.fields
            .iter()
            .rev()
            .find(|(c, _)| *c == code)
            .map(|(_, value)| value.as_str())
    }

    pub fn sqlstate(&self) -> Option<&str> {
        self.field('C')
    }

    pub fn message(&self) -> Option<&str> {
        self.field('M')
    }
}

/// The transaction status in ReadyForQuery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Status {
    Idle,
    Block,
    Failed,
}

impl Status {
    fn code(self) -> u8 {
        match self {
            Self::Idle => b'I',
            Self::Block => b'T',
            Self::Failed => b'E',
        }
    }
}

/// A server message.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BackendMessage {
    AuthenticationOk,
    /// Tells a client which version and `_pq_.` startup options the server cannot accept.
    /// `version` is the whole version number (196608 for 3.0), as Postgres sends it.
    NegotiateProtocolVersion {
        version: u32,
        unrecognized_options: Vec<String>,
    },
    ParameterStatus {
        name: String,
        value: String,
    },
    BackendKeyData {
        process_id: u32,
        secret_key: u32,
    },
    ReadyForQuery(Status),
    RowDescription(Vec<FieldDescription>),
    /// One row; each value is its encoded bytes, or `None` for NULL (length -1).
    DataRow(Vec<Option<Vec<u8>>>),
    CommandComplete(String),
    ErrorResponse(ErrorResponse),
    EmptyQueryResponse,
    ParseComplete,
    BindComplete,
    CloseComplete,
    /// Execute stopped at its `max_rows`; the portal has more rows.
    PortalSuspended,
    NoData,
    ParameterDescription(Vec<u32>),
}

impl BackendMessage {
    pub fn type_byte(&self) -> u8 {
        match self {
            Self::AuthenticationOk => b'R',
            Self::NegotiateProtocolVersion { .. } => b'v',
            Self::ParameterStatus { .. } => b'S',
            Self::BackendKeyData { .. } => b'K',
            Self::ReadyForQuery(_) => b'Z',
            Self::RowDescription(_) => b'T',
            Self::DataRow(_) => b'D',
            Self::CommandComplete(_) => b'C',
            Self::ErrorResponse(_) => b'E',
            Self::EmptyQueryResponse => b'I',
            Self::ParseComplete => b'1',
            Self::BindComplete => b'2',
            Self::CloseComplete => b'3',
            Self::PortalSuspended => b's',
            Self::NoData => b'n',
            Self::ParameterDescription(_) => b't',
        }
    }

    fn name_of(type_byte: u8) -> Option<&'static str> {
        Some(match type_byte {
            b'R' => "AuthenticationOk",
            b'v' => "NegotiateProtocolVersion",
            b'S' => "ParameterStatus",
            b'K' => "BackendKeyData",
            b'Z' => "ReadyForQuery",
            b'T' => "RowDescription",
            b'D' => "DataRow",
            b'C' => "CommandComplete",
            b'E' => "ErrorResponse",
            b'I' => "EmptyQueryResponse",
            b'1' => "ParseComplete",
            b'2' => "BindComplete",
            b'3' => "CloseComplete",
            b's' => "PortalSuspended",
            b'n' => "NoData",
            b't' => "ParameterDescription",
            _ => return None,
        })
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.encode_into(&mut out)?;
        Ok(out)
    }

    /// Append the message to `out`, which is left as it was on an error.
    pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
        Writer::frame(out, Some(self.type_byte()), |w| {
            match self {
                Self::AuthenticationOk => w.int32(0),
                Self::NegotiateProtocolVersion {
                    version,
                    unrecognized_options,
                } => {
                    w.uint32(*version);
                    w.uint32(unrecognized_options.len() as u32);
                    for option in unrecognized_options {
                        w.cstring(option)?;
                    }
                }
                Self::ParameterStatus { name, value } => {
                    w.cstring(name)?;
                    w.cstring(value)?;
                }
                Self::BackendKeyData {
                    process_id,
                    secret_key,
                } => {
                    w.uint32(*process_id);
                    w.uint32(*secret_key);
                }
                Self::ReadyForQuery(status) => w.bytes(&[status.code()]),
                Self::RowDescription(fields) => {
                    w.count(fields.len())?;
                    for f in fields {
                        w.cstring(&f.name)?;
                        w.uint32(f.table_oid);
                        w.int16(f.column_number);
                        w.uint32(f.type_oid);
                        w.int16(f.type_size);
                        w.int32(f.type_modifier);
                        w.int16(f.format);
                    }
                }
                Self::DataRow(values) => w.values(values)?,
                Self::CommandComplete(tag) => w.cstring(tag)?,
                Self::ErrorResponse(response) => {
                    for (code, value) in &response.fields {
                        w.char(*code)?;
                        w.cstring(value)?;
                    }
                    w.bytes(&[0]);
                }
                Self::ParameterDescription(oids) => w.oids(oids)?,
                Self::EmptyQueryResponse
                | Self::ParseComplete
                | Self::BindComplete
                | Self::CloseComplete
                | Self::PortalSuspended
                | Self::NoData => {}
            }
            Ok(())
        })
    }

    pub fn decode(buffer: &[u8]) -> Result<Option<(Self, usize)>> {
        let Some(&type_byte) = buffer.first() else {
            return Ok(None);
        };
        let Some(name) = Self::name_of(type_byte) else {
            let code = Repr::bytes(&[type_byte]);
            return Err(ProtocolError::new(format!(
                "Unknown backend message type {code}"
            )));
        };
        // A client trusts its server, and a row can be any size.
        let Some(length) = complete_length(buffer, 1, i32::MAX)? else {
            return Ok(None);
        };
        let consumed = 1 + length;
        let message = Reader::read_body(&buffer[5..consumed], name, consumed, |reader| {
            Self::read(type_byte, reader)
        })?;
        Ok(Some((message, consumed)))
    }

    fn read(type_byte: u8, reader: &mut Reader<'_>) -> Result<Self> {
        Ok(match type_byte {
            b'R' => {
                let method = reader.int32()?;
                if method != 0 {
                    return Err(ProtocolError::new(format!(
                        "Unsupported authentication request {method}"
                    )));
                }
                Self::AuthenticationOk
            }
            b'v' => {
                let version = reader.uint32()?;
                let count = reader.uint32()?;
                let unrecognized_options = (0..count)
                    .map(|_| reader.cstring())
                    .collect::<Result<_>>()?;
                Self::NegotiateProtocolVersion {
                    version,
                    unrecognized_options,
                }
            }
            b'S' => Self::ParameterStatus {
                name: reader.cstring()?,
                value: reader.cstring()?,
            },
            b'K' => Self::BackendKeyData {
                process_id: reader.uint32()?,
                secret_key: reader.uint32()?,
            },
            b'Z' => Self::ReadyForQuery(match reader.char()? {
                'I' => Status::Idle,
                'T' => Status::Block,
                'E' => Status::Failed,
                status => {
                    let status = PyRepr(status.encode_utf8(&mut [0; 4])).to_string();
                    return Err(ProtocolError::new(format!(
                        "Unknown transaction status {status}"
                    )));
                }
            }),
            b'T' => {
                let count = reader.uint16()?;
                let mut fields = Vec::new();
                for _ in 0..count {
                    let name = reader.cstring()?;
                    let mut field = Reader {
                        body: reader.take(18)?,
                        pos: 0,
                        name: reader.name,
                    };
                    fields.push(FieldDescription {
                        name,
                        table_oid: field.uint32()?,
                        column_number: field.int16()?,
                        type_oid: field.uint32()?,
                        type_size: field.int16()?,
                        type_modifier: field.int32()?,
                        format: field.int16()?,
                    });
                }
                Self::RowDescription(fields)
            }
            b'D' => Self::DataRow(reader.values()?),
            b'C' => Self::CommandComplete(reader.cstring()?),
            b'E' => {
                let mut fields = Vec::new();
                loop {
                    let code = reader.char()?;
                    if code == '\0' {
                        break;
                    }
                    fields.push((code, reader.cstring()?));
                }
                Self::ErrorResponse(ErrorResponse { fields })
            }
            b'I' => Self::EmptyQueryResponse,
            b'1' => Self::ParseComplete,
            b'2' => Self::BindComplete,
            b'3' => Self::CloseComplete,
            b's' => Self::PortalSuspended,
            b'n' => Self::NoData,
            _ => Self::ParameterDescription(reader.oids()?),
        })
    }
}
