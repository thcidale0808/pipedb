//! Serve a Database to Postgres clients over TCP.
//!
//! Each connection runs in its own thread, and all of them share one Database, whose operation
//! lock serialises writes. There are two query protocols:
//!
//! - Simple: a `Query` message runs its SQL statements at once, in order, up to the first error.
//! - Extended: `Parse` makes a prepared statement from one SQL statement, `Bind` gives it
//!   parameter values and makes a portal, and `Execute` runs the portal. The replies wait for a
//!   `Sync` or `Flush`. After an error, every message up to the next `Sync` is skipped.
//!
//! Parameters and rows use the text format, unless the client's `Bind` asks for the binary one.
//!
//! There is no authentication, so the Server listens only on `127.0.0.1`. All text is UTF-8.

use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::core::database::Database;
use crate::core::python::{PyFloat, PyRepr};
use crate::error::{Code, Error, Result};
use crate::pg::catalog::{Session, Settings, USER_NAME};
use crate::pg::compat;
use crate::pg::messages::{
    BINARY_FORMAT, BackendMessage, Bind, ErrorResponse, FieldDescription, FrontendMessage,
    PROTOCOL_VERSION, Parse, ProtocolError, StartupPhaseMessage, Status, TEXT_FORMAT, Target,
};
use crate::pg::oids::{BOOL_OID, FLOAT8_OID, INT8_OID, TEXT_OID, type_oid};
use crate::sql::engine::{Description, QueryResult};
use crate::sql::{self, StatementInfo};
use crate::types::{ColumnType, Value};

pub const DEFAULT_PORT: u16 = 5432;

/// The settings a client is told when it connects; SHOW gives the same values.
const PARAMETERS: [&str; 7] = [
    "server_version",
    "server_encoding",
    "client_encoding",
    "DateStyle",
    "TimeZone",
    "integer_datetimes",
    "standard_conforming_strings",
];

const INTERNAL_ERROR: &str = "XX000";
const FEATURE_NOT_SUPPORTED: &str = "0A000";
const TOO_MANY_CONNECTIONS: &str = "53300";
const ADMIN_SHUTDOWN: &str = "57P01";
const PROTOCOL_VIOLATION: &str = "08P01";
const INVALID_TEXT_REPRESENTATION: &str = "22P02";
const INVALID_BINARY_REPRESENTATION: &str = "22P03";
const NUMERIC_VALUE_OUT_OF_RANGE: &str = "22003";
const CHARACTER_NOT_IN_REPERTOIRE: &str = "22021";
const INVALID_STATEMENT_NAME: &str = "26000";
const INVALID_PORTAL_NAME: &str = "34000";
const DUPLICATE_STATEMENT: &str = "42P05";
const DUPLICATE_PORTAL: &str = "42P03";
const OBJECT_NOT_READY: &str = "55000"; // object_not_in_prerequisite_state

// Types a client may declare for a parameter, beyond those pipedb sends.
const INT2_OID: u32 = 21;
const INT4_OID: u32 = 23;
const OID_OID: u32 = 26; // the type of many catalog columns in Postgres
const FLOAT4_OID: u32 = 700;
const NUMERIC_OID: u32 = 1700;
const NAME_OID: u32 = 19;
const BPCHAR_OID: u32 = 1042;
const VARCHAR_OID: u32 = 1043;
const UNSPECIFIED_OIDS: [u32; 2] = [0, 705]; // 705 is the type "unknown"

const BUFFER_SIZE: usize = 64 * 1024;

/// The Postgres SQLSTATE for a pipedb code. `SchemaInvalid` and `ValueInvalid` each cover several
/// Postgres errors, so they map to the general code of the matching class.
pub fn sqlstate(code: Code) -> &'static str {
    match code {
        Code::Internal => INTERNAL_ERROR,
        // admin_shutdown: a running Server only sees this once its Database closes
        Code::Locked => ADMIN_SHUTDOWN,
        Code::TableExists => "42P07",
        Code::TableNotFound => "42P01",
        // duplicate_object
        Code::StreamExists => "42710",
        Code::SchemaInvalid => "42000",
        Code::ValueInvalid => "22000",
        Code::DataCorrupt => "XX001",
        Code::PartWriteFailed => "58030",
        // undefined_parameter: a simple Query carries no values for them
        Code::ParamCount => "42P02",
        Code::SqlSyntax => "42601",
        Code::SqlUnsupported => FEATURE_NOT_SUPPORTED,
    }
}

/// An I/O error as Python's `str(OSError)` words it.
pub fn os_error_message(error: &io::Error) -> String {
    if matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    ) {
        return "timed out".into();
    }
    match error.raw_os_error() {
        Some(number) => {
            let text = error.to_string();
            let suffix = format!(" (os error {number})");
            format!(
                "[Errno {number}] {}",
                text.strip_suffix(&suffix).unwrap_or(&text)
            )
        }
        None => error.to_string(),
    }
}

/// What a connection asks of the database. [`Database`] is the real one; tests supply their own.
pub trait Engine: Send + Sync {
    fn execute(
        &self,
        sql: &str,
        params: &[Value],
        session: &Session,
        log: &Log,
    ) -> Result<QueryResult>;
    fn describe(&self, sql: &str) -> Result<Description>;
    fn split_statements<'a>(&self, sql: &'a str) -> Vec<(usize, &'a str)>;
    fn is_empty(&self, sql: &str) -> Result<bool>;
    fn statement_info(&self, sql: &str) -> Result<StatementInfo>;
    fn setting(&self, name: &str, session: &Session) -> Option<(&'static str, String)>;
}

/// Statements go through `compat`, which also answers what DBeaver and psql send.
impl Engine for Database {
    fn execute(
        &self,
        sql: &str,
        params: &[Value],
        session: &Session,
        log: &Log,
    ) -> Result<QueryResult> {
        compat::execute(self, sql, params, session, log)
    }

    fn describe(&self, sql: &str) -> Result<Description> {
        compat::describe(self, sql)
    }

    fn split_statements<'a>(&self, sql: &'a str) -> Vec<(usize, &'a str)> {
        sql::split_statements(sql)
    }

    fn is_empty(&self, sql: &str) -> Result<bool> {
        sql::is_empty(sql)
    }

    fn statement_info(&self, sql: &str) -> Result<StatementInfo> {
        sql::statement_info(sql)
    }

    fn setting(&self, name: &str, session: &Session) -> Option<(&'static str, String)> {
        Settings::find(name, session)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Each connection uses a file descriptor, which Parts and System Tables need too, and macOS
    /// allows a process 256 by default.
    pub max_connections: usize,
    /// Connections beyond the limit that may be in the startup phase, to be told why they are
    /// refused.
    pub extra_connections: usize,
    /// For each read while a client has not finished its startup.
    pub startup_timeout: Duration,
    /// For statements in progress when the Server closes.
    pub close_timeout: Duration,
    /// For reading what a client still sends after a fatal error.
    pub drain_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_connections: 100,
            extra_connections: 20,
            startup_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(10),
            drain_timeout: Duration::from_secs(2),
        }
    }
}

type Sink = Box<dyn Fn(&str) + Send + Sync>;

/// Where the Server reports what it does. Errors are always written; the SQL that clients send
/// and why they disconnect only with `queries`.
pub struct Log {
    queries: bool,
    sink: Sink,
}

impl Log {
    pub fn new(queries: bool, sink: impl Fn(&str) + Send + Sync + 'static) -> Self {
        Self {
            queries,
            sink: Box::new(sink),
        }
    }

    /// Write to stderr, with the time first when logging queries.
    pub fn stderr(queries: bool) -> Self {
        Self::new(queries, move |message| {
            // A closed stderr must not end the connection.
            let _ = if queries {
                writeln!(io::stderr(), "{} {message}", Self::timestamp())
            } else {
                writeln!(io::stderr(), "{message}")
            };
        })
    }

    /// The local time as Python's `logging` writes it: `2026-01-31 13:45:09,123`.
    fn timestamp() -> String {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let seconds = now.as_secs() as libc::time_t;
        // SAFETY: `tm` is plain data, and both pointers are valid for the call.
        let time = unsafe {
            let mut time: libc::tm = std::mem::zeroed();
            libc::localtime_r(&seconds, &mut time);
            time
        };
        format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02},{:03}",
            time.tm_year + 1900,
            time.tm_mon + 1,
            time.tm_mday,
            time.tm_hour,
            time.tm_min,
            time.tm_sec,
            now.subsec_millis()
        )
    }

    fn debug(&self, message: impl FnOnce() -> String) {
        if self.queries {
            (self.sink)(&message());
        }
    }

    fn error(&self, message: &str) {
        (self.sink)(message);
    }

    /// Report something that is not an error, always, as Python's `logging` does a warning.
    pub fn warning(&self, message: &str) {
        (self.sink)(message);
    }
}

#[derive(Default)]
struct Registry {
    next_id: u64,
    /// Every open connection.
    open: HashMap<u64, Arc<TcpStream>>,
    /// Those past the connection limit check.
    admitted: HashSet<u64>,
}

struct Shared {
    engine: Arc<dyn Engine>,
    limits: Limits,
    log: Log,
    closing: AtomicBool,
    registry: Mutex<Registry>,
    /// Signalled when a connection ends.
    ended: Condvar,
}

impl Shared {
    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Count the connection towards the limit, or return false if the limit is reached.
    fn admit(&self, id: u64) -> bool {
        let mut registry = self.registry();
        if registry.admitted.len() >= self.limits.max_connections {
            return false;
        }
        registry.admitted.insert(id);
        true
    }

    /// Wait up to `timeout` for the connections to end, and return those that did not.
    fn wait_for(
        &self,
        mut connections: Vec<(u64, Arc<TcpStream>)>,
        timeout: Duration,
    ) -> Vec<(u64, Arc<TcpStream>)> {
        let (registry, _) = self
            .ended
            .wait_timeout_while(self.registry(), timeout, |registry| {
                connections
                    .iter()
                    .any(|(id, _)| registry.open.contains_key(id))
            })
            .unwrap_or_else(PoisonError::into_inner);
        connections.retain(|(id, _)| registry.open.contains_key(id));
        connections
    }
}

/// Forgets a connection when its thread ends, however it ends.
struct Registration {
    shared: Arc<Shared>,
    id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut registry = self.shared.registry();
        registry.open.remove(&self.id);
        registry.admitted.remove(&self.id);
        drop(registry);
        self.shared.ended.notify_all();
    }
}

/// Stops a Server's accept loop from another thread.
#[derive(Clone)]
pub struct ShutdownHandle {
    stop: Arc<AtomicBool>,
    address: SocketAddr,
}

impl ShutdownHandle {
    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        // Wakes the accept loop.
        let _ = TcpStream::connect_timeout(&self.address, Duration::from_secs(1));
    }
}

/// A Postgres-compatible server for an open Database, which the caller must close.
pub struct Server {
    listener: Option<TcpListener>,
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    shared: Arc<Shared>,
}

impl Server {
    /// Listen on `127.0.0.1`; `port` 0 picks a free port.
    pub fn bind(engine: Arc<dyn Engine>, port: u16, limits: Limits, log: Log) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
        let address = listener.local_addr()?;
        let shared = Shared {
            engine,
            limits,
            log,
            closing: AtomicBool::new(false),
            registry: Mutex::default(),
            ended: Condvar::new(),
        };
        Ok(Self {
            listener: Some(listener),
            address,
            stop: Arc::default(),
            shared: Arc::new(shared),
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle {
            stop: self.stop.clone(),
            address: self.address,
        }
    }

    /// The number of connections whose threads are running.
    pub fn open_connections(&self) -> usize {
        self.shared.registry().open.len()
    }

    /// Accept connections until a [`ShutdownHandle`] stops the loop.
    pub fn serve_forever(&self) {
        let Some(listener) = &self.listener else {
            return;
        };
        while !self.stop.load(Ordering::SeqCst) {
            let accepted = listener.accept();
            if self.stop.load(Ordering::SeqCst) {
                break;
            }
            match accepted {
                Ok((stream, peer)) => self.start_connection(stream, peer),
                // Such as too many open files; do not spin while it lasts.
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        }
    }

    fn start_connection(&self, stream: TcpStream, peer: SocketAddr) {
        let limits = self.shared.limits;
        let stream = Arc::new(stream);
        let id = {
            let mut registry = self.shared.registry();
            if registry.open.len() >= limits.max_connections + limits.extra_connections {
                let _ = stream.shutdown(Shutdown::Write);
                return;
            }
            registry.next_id += 1;
            let id = registry.next_id;
            registry.open.insert(id, stream.clone());
            id
        };
        let registration = Registration {
            shared: self.shared.clone(),
            id,
        };
        // Not joined when the process ends, so a statement still running after the close timeout
        // cannot keep it alive. If no thread can start, dropping the closure forgets the
        // connection.
        let _ = std::thread::Builder::new().spawn(move || {
            Connection::new(
                registration.shared.clone(),
                registration.id,
                stream.clone(),
                peer,
            )
            .run();
            let _ = stream.shutdown(Shutdown::Write);
        });
    }

    /// Stop listening and close every connection.
    ///
    /// A statement in progress may finish and send its reply first, within a time limit.
    pub fn close(&mut self) {
        if self.listener.take().is_none() {
            return;
        }
        self.shared.closing.store(true, Ordering::SeqCst);
        let connections: Vec<_> = self
            .shared
            .registry()
            .open
            .iter()
            .map(|(id, s)| (*id, s.clone()))
            .collect();
        // Ends the wait for the client's next message, but lets replies through.
        for (_, stream) in &connections {
            let _ = stream.shutdown(Shutdown::Read);
        }
        // Whoever is left may be blocked sending to a client that does not read.
        let late = self
            .shared
            .wait_for(connections, self.shared.limits.close_timeout);
        for (_, stream) in &late {
            let _ = stream.shutdown(Shutdown::Write);
        }
        self.shared.wait_for(late, Duration::from_secs(1));
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.close();
    }
}

/// Why a value from a client could not be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// Text that Postgres cannot hold, with Python's reason.
    Encoding(&'static str),
    /// A number that its type cannot hold.
    OutOfRange,
    Malformed,
}

/// The type a parameter of this OID has in pipedb, or `None` if it is not supported.
fn param_type(oid: u32) -> Option<ColumnType> {
    Some(match oid {
        INT8_OID | INT2_OID | INT4_OID | OID_OID => ColumnType::Int,
        FLOAT8_OID | FLOAT4_OID | NUMERIC_OID => ColumnType::Float,
        TEXT_OID | NAME_OID | BPCHAR_OID | VARCHAR_OID => ColumnType::Str,
        BOOL_OID => ColumnType::Bool,
        _ => return None,
    })
}

/// The Postgres text format for values.
pub struct TextFormat;

impl TextFormat {
    /// `None` is sent as NULL.
    pub fn encode(value: &Value) -> Option<Vec<u8>> {
        Some(match value {
            Value::Null => return None,
            Value::Bool(value) => (if *value { "t" } else { "f" }).into(),
            Value::Int(value) => value.to_string().into_bytes(),
            Value::Float(value) => {
                let text = PyFloat(*value).to_string();
                // Postgres prints 2.0 as 2.
                text.strip_suffix(".0").unwrap_or(&text).into()
            }
            Value::Str(value) => value.clone().into_bytes(),
        })
    }

    /// Return a value of a supported parameter type.
    pub fn decode(data: &[u8], oid: u32) -> std::result::Result<Value, DecodeError> {
        let text = std::str::from_utf8(data)
            .map_err(|error| DecodeError::Encoding(Self::utf8_reason(data, error)))?;
        // Clients read text as C strings, which end at a NUL.
        if text.contains('\0') {
            return Err(DecodeError::Encoding("NUL in text"));
        }
        match param_type(oid).ok_or(DecodeError::Malformed)? {
            ColumnType::Str => return Ok(Value::Str(text.into())),
            ColumnType::Bool => return Self::decode_bool(text),
            ColumnType::Int | ColumnType::Float => {}
        }
        if !text.is_ascii() || text.contains('_') {
            return Err(DecodeError::Malformed); // Python accepts these in numbers
        }
        match oid {
            NUMERIC_OID => Self::decode_numeric(text),
            INT8_OID => Self::decode_int(text, i64::MIN.into(), i64::MAX.into()),
            INT2_OID => Self::decode_int(text, i16::MIN.into(), i16::MAX.into()),
            INT4_OID => Self::decode_int(text, i32::MIN.into(), i32::MAX.into()),
            OID_OID => Self::decode_int(text, 0, u32::MAX.into()),
            _ => Self::decode_float(text),
        }
    }

    /// The reason CPython's UTF-8 decoder gives.
    fn utf8_reason(data: &[u8], error: std::str::Utf8Error) -> &'static str {
        if error.error_len().is_none() {
            "unexpected end of data"
        } else if matches!(data[error.valid_up_to()], 0x80..=0xc1 | 0xf5..) {
            "invalid start byte"
        } else {
            "invalid continuation byte"
        }
    }

    /// What Python's `str.isspace` accepts.
    fn is_space(ch: char) -> bool {
        ch.is_whitespace() || ('\x1c'..='\x1f').contains(&ch)
    }

    /// Postgres also accepts any unambiguous prefix of the words.
    fn decode_bool(text: &str) -> std::result::Result<Value, DecodeError> {
        match text.trim_matches(Self::is_space).to_lowercase().as_str() {
            "t" | "tr" | "tru" | "true" | "y" | "ye" | "yes" | "on" | "1" => Ok(Value::Bool(true)),
            "f" | "fa" | "fal" | "fals" | "false" | "n" | "no" | "of" | "off" | "0" => {
                Ok(Value::Bool(false))
            }
            _ => Err(DecodeError::Malformed),
        }
    }

    /// The whitespace that Python's `int()` and `float()` skip around an ASCII number.
    fn trim_number(text: &str) -> &str {
        text.trim_matches(|c| matches!(c, ' ' | '\t'..='\r'))
    }

    fn decode_int(text: &str, min: i128, max: i128) -> std::result::Result<Value, DecodeError> {
        let text = Self::trim_number(text);
        let (negative, digits) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        // Python refuses to convert more than 4300 digits.
        if digits.is_empty() || digits.len() > 4300 || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(DecodeError::Malformed);
        }
        let digits = digits.trim_start_matches('0');
        let magnitude: i128 = match digits.len() {
            0 => 0,
            1..=30 => digits.parse().map_err(|_| DecodeError::OutOfRange)?,
            _ => return Err(DecodeError::OutOfRange),
        };
        let number = if negative { -magnitude } else { magnitude };
        if !(min..=max).contains(&number) {
            return Err(DecodeError::OutOfRange);
        }
        Ok(Value::Int(number as i64))
    }

    /// An int for a whole number in the int64 range, which a float could round; else a float.
    fn decode_numeric(text: &str) -> std::result::Result<Value, DecodeError> {
        match Self::whole_number(text.trim_matches(Self::is_space))? {
            Some(number) => Ok(Value::Int(number)),
            None => Self::decode_float(text),
        }
    }

    /// The value of a decimal literal if it is a whole number in the int64 range.
    fn whole_number(text: &str) -> std::result::Result<Option<i64>, DecodeError> {
        let (negative, rest) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match rest.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, Some(exponent)),
            None => (rest, None),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = [whole, fraction].concat();
        let all_digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if digits.is_empty() || !all_digits(&digits) {
            return Ok(None); // not a finite decimal, so the float rules decide
        }
        let mut written: i128 = 0;
        if let Some(exponent) = exponent {
            let unsigned = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            if unsigned.is_empty() || !all_digits(unsigned) {
                return Ok(None);
            }
            if unsigned.trim_start_matches('0').len() > 19 {
                return Err(DecodeError::Malformed);
            }
            written = exponent.parse().map_err(|_| DecodeError::Malformed)?;
        }
        written -= fraction.len() as i128;
        let leading = digits.trim_start_matches('0');
        // Python's Decimal refuses exponents beyond these.
        if written + leading.len().max(1) as i128 - 1 > 999_999_999_999_999_999
            || written < -1_999_999_999_999_999_997
        {
            return Err(DecodeError::Malformed);
        }
        let significant = leading.trim_end_matches('0');
        if significant.is_empty() {
            return Ok(Some(0));
        }
        let scale = written + (leading.len() - significant.len()) as i128;
        if scale < 0 || significant.len() as i128 + scale > 19 {
            return Ok(None);
        }
        let magnitude: i128 = significant.parse().map_err(|_| DecodeError::Malformed)?;
        let magnitude = magnitude * 10_i128.pow(scale as u32);
        Ok(i64::try_from(if negative { -magnitude } else { magnitude }).ok())
    }

    fn decode_float(text: &str) -> std::result::Result<Value, DecodeError> {
        let number: f64 = Self::trim_number(text)
            .parse()
            .map_err(|_| DecodeError::Malformed)?;
        if number.is_infinite() && !text.to_ascii_lowercase().contains("inf") {
            return Err(DecodeError::OutOfRange);
        }
        Ok(Value::Float(number))
    }
}

/// The Postgres binary format for values.
pub struct BinaryFormat;

impl BinaryFormat {
    pub fn encode(value: &Value) -> Option<Vec<u8>> {
        Some(match value {
            Value::Int(value) => value.to_be_bytes().into(),
            Value::Float(value) => value.to_be_bytes().into(),
            Value::Bool(value) => vec![u8::from(*value)],
            // Text is the same in both formats.
            Value::Null | Value::Str(_) => return TextFormat::encode(value),
        })
    }

    /// Numeric is not supported.
    pub fn supports(oid: u32) -> bool {
        oid != NUMERIC_OID && param_type(oid).is_some()
    }

    /// Return a value of a type that `supports` accepts.
    pub fn decode(data: &[u8], oid: u32) -> std::result::Result<Value, DecodeError> {
        fn array<const N: usize>(data: &[u8]) -> std::result::Result<[u8; N], DecodeError> {
            data.try_into().map_err(|_| DecodeError::Malformed)
        }
        Ok(match oid {
            INT8_OID => Value::Int(i64::from_be_bytes(array(data)?)),
            INT2_OID => Value::Int(i16::from_be_bytes(array(data)?).into()),
            INT4_OID => Value::Int(i32::from_be_bytes(array(data)?).into()),
            OID_OID => Value::Int(u32::from_be_bytes(array(data)?).into()),
            FLOAT8_OID => Value::Float(f64::from_be_bytes(array(data)?)),
            FLOAT4_OID => Value::Float(f32::from_be_bytes(array(data)?).into()),
            BOOL_OID => Value::Bool(array::<1>(data)? != [0]),
            _ => return TextFormat::decode(data, oid),
        })
    }
}

/// A prepared statement: SQL with the types of its parameters and output columns.
struct Prepared {
    sql: String,
    param_oids: Vec<u32>,
    /// The types the SQL needs. A client may declare others, and more parameters than it uses.
    inferred_types: Vec<ColumnType>,
    columns: Vec<(String, ColumnType)>,
}

/// A prepared statement with its parameter values; `result` is set by the first Execute.
struct Portal {
    prepared: Rc<Prepared>,
    params: Vec<Value>,
    formats: Vec<i16>, // one per output column
    result: Option<QueryResult>,
    exhausted: bool,
}

/// How a request, or the connection, failed.
enum Failure {
    /// For a reason that only exists in the wire protocol.
    Refused(ErrorResponse),
    Engine(Error),
    Protocol(ProtocolError),
    /// The client's socket failed or reached its end. Never a storage error.
    Disconnected(String),
}

impl Failure {
    fn refused(sqlstate: &str, message: impl Into<String>) -> Self {
        Self::Refused(ErrorResponse::of(sqlstate, message, "ERROR"))
    }

    fn io(error: io::Error) -> Self {
        Self::Disconnected(os_error_message(&error))
    }

    /// True if the connection cannot go on: a closed Database fails every statement.
    fn ends_connection(&self) -> bool {
        match self {
            Self::Disconnected(_) => true,
            Self::Engine(error) => error.code == Code::Locked,
            Self::Refused(_) | Self::Protocol(_) => false,
        }
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Engine(error)
    }
}

/// Reads one message from the front of a buffer.
type Decoder<T> = fn(&[u8]) -> std::result::Result<Option<(T, usize)>, ProtocolError>;

/// One client connection, from its startup message until either side closes it.
struct Connection {
    shared: Arc<Shared>,
    id: u64,
    stream: Arc<TcpStream>,
    peer: SocketAddr,
    received: Vec<u8>,
    chunk: Vec<u8>,
    unsent: Vec<u8>,
    // Both are keyed by name; the unnamed statement and portal have the name "".
    prepared: HashMap<String, Rc<Prepared>>,
    portals: HashMap<String, Portal>,
    in_block: bool, // between BEGIN and COMMIT or ROLLBACK
    session: Session,
    sql: String,       // the SQL being handled, for the log
    sql_offset: usize, // where that SQL starts in its message
}

impl Connection {
    fn new(shared: Arc<Shared>, id: u64, stream: Arc<TcpStream>, peer: SocketAddr) -> Self {
        Self {
            shared,
            id,
            stream,
            peer,
            received: Vec::new(),
            chunk: vec![0; BUFFER_SIZE],
            unsent: Vec::new(),
            prepared: HashMap::new(),
            portals: HashMap::new(),
            in_block: false,
            session: Session::default(),
            sql: String::new(),
            sql_offset: 0,
        }
    }

    fn closing(&self) -> bool {
        self.shared.closing.load(Ordering::SeqCst)
    }

    fn run(&mut self) {
        let outcome =
            match self.converse() {
                // The Database closed, so no statement can work again.
                Err(Failure::Engine(error)) => {
                    let response = self.describe_error(&error, "FATAL");
                    self.send_fatal(response)
                }
                Err(Failure::Disconnected(_)) if self.closing() => self.send_fatal(
                    ErrorResponse::of(ADMIN_SHUTDOWN, "The server is shutting down", "FATAL"),
                ),
                outcome => outcome,
            };
        if let Err(Failure::Disconnected(why)) = outcome {
            let peer = self.peer;
            self.shared.log.debug(|| {
                format!(
                    "Client ('{}', {}) disconnected: {why}",
                    peer.ip(),
                    peer.port()
                )
            });
        }
    }

    fn converse(&mut self) -> std::result::Result<(), Failure> {
        self.set_up_socket().map_err(Failure::io)?;
        if self.start()? {
            self.serve()?;
        }
        Ok(())
    }

    fn set_up_socket(&self) -> io::Result<()> {
        self.set_timeouts(Some(self.shared.limits.startup_timeout))?;
        self.stream.set_nodelay(true)
    }

    fn set_timeouts(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.stream.set_read_timeout(timeout)?;
        self.stream.set_write_timeout(timeout)
    }

    /// Run the startup phase; return false if the connection must close.
    fn start(&mut self) -> std::result::Result<bool, Failure> {
        let (parameters, minor_version) = loop {
            let message = match self.read(StartupPhaseMessage::decode)? {
                Ok(message) => message,
                Err(error) => {
                    self.send_fatal(Self::protocol_response(error, "FATAL"))?;
                    return Ok(false);
                }
            };
            match message {
                StartupPhaseMessage::SslRequest | StartupPhaseMessage::GssEncRequest => {
                    self.unsent.push(b'N');
                    self.flush()?;
                }
                // No BackendKeyData is sent, so there is nothing a client could cancel.
                StartupPhaseMessage::CancelRequest { .. } => return Ok(false),
                StartupPhaseMessage::Startup {
                    parameters,
                    minor_version,
                } => {
                    break (parameters, minor_version);
                }
            }
        };

        if !self.shared.admit(self.id) {
            let response = ErrorResponse::of(TOO_MANY_CONNECTIONS, "Too many connections", "FATAL");
            self.send_fatal(response)?;
            return Ok(false);
        }
        let names: HashMap<&str, &str> = parameters
            .iter()
            .map(|(n, v)| (n.as_str(), v.as_str()))
            .collect();
        let user = names
            .get("user")
            .copied()
            .filter(|u| !u.is_empty())
            .unwrap_or(USER_NAME);
        // As in Postgres, the database name defaults to the user name.
        let database = names
            .get("database")
            .copied()
            .filter(|d| !d.is_empty())
            .unwrap_or(user);
        self.session = Session {
            database: database.into(),
            user: user.into(),
        };
        let encoding = names.get("client_encoding").copied().unwrap_or("UTF8");
        if !Self::is_utf8(encoding) {
            let message = Self::encoding_message(encoding);
            self.send_fatal(ErrorResponse::of(FEATURE_NOT_SUPPORTED, message, "FATAL"))?;
            return Ok(false);
        }

        let options: Vec<String> = parameters
            .iter()
            .map(|(name, _)| name)
            .filter(|name| name.starts_with("_pq_."))
            .cloned()
            .collect();
        if minor_version > 0 || !options.is_empty() {
            self.send(&BackendMessage::NegotiateProtocolVersion {
                version: PROTOCOL_VERSION,
                unrecognized_options: options,
            })?;
        }
        self.send(&BackendMessage::AuthenticationOk)?;
        for name in PARAMETERS {
            if let Some((_, value)) = self.shared.engine.setting(name, &self.session) {
                self.send(&BackendMessage::ParameterStatus {
                    name: name.into(),
                    value,
                })?;
            }
        }
        self.send_ready()?;
        self.set_timeouts(None).map_err(Failure::io)?;
        Ok(true)
    }

    /// Answer messages until the client terminates or breaks the message framing.
    fn serve(&mut self) -> std::result::Result<(), Failure> {
        let mut skipping = false; // after an error in the extended protocol, until the next Sync
        loop {
            let (message_type, message) = match self.read(FrontendMessage::decode)? {
                Ok(message) => (message.type_byte(), Ok(message)),
                Err(error) => {
                    let Some(consumed) = error.consumed else {
                        return self.send_fatal(Self::protocol_response(error, "FATAL"));
                    };
                    let message_type = self.received[0];
                    self.received.drain(..consumed);
                    (message_type, Err(error))
                }
            };

            if message_type == FrontendMessage::TERMINATE {
                return Ok(());
            }
            if skipping && message_type != FrontendMessage::SYNC {
                continue;
            }

            let succeeded = match message {
                Ok(message) => self.answer(message)?,
                Err(error) => {
                    self.fail(Self::protocol_response(error, "ERROR"))?;
                    false
                }
            };

            if matches!(message_type, FrontendMessage::QUERY | FrontendMessage::SYNC) {
                skipping = false;
                self.send_ready()?;
            } else if !succeeded {
                skipping = true;
                self.flush()?;
            }
        }
    }

    /// Queue the replies to a message; return false if they end with an error.
    ///
    /// A failure that ends the connection is returned instead of sent.
    fn answer(&mut self, message: FrontendMessage) -> std::result::Result<bool, Failure> {
        self.sql.clear();
        self.sql_offset = 0;
        let name = message.name();
        // A bug must cost one request, not the connection.
        let outcome = catch_unwind(AssertUnwindSafe(|| self.dispatch(message)));
        let unexpected = match outcome {
            Ok(Ok(())) => return Ok(true),
            Ok(Err(failure)) if failure.ends_connection() => return Err(failure),
            Ok(Err(Failure::Refused(response))) => {
                self.fail(response)?;
                return Ok(false);
            }
            Ok(Err(Failure::Protocol(error))) => {
                self.fail(Self::protocol_response(error, "ERROR"))?;
                return Ok(false);
            }
            Ok(Err(Failure::Engine(error))) if error.code != Code::Internal => {
                let response = self.describe_error(&error, "ERROR");
                self.fail(response)?;
                return Ok(false);
            }
            Ok(Err(Failure::Engine(error))) => error.message,
            Ok(Err(Failure::Disconnected(why))) => return Err(Failure::Disconnected(why)),
            Err(panic) => panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("panic")
                .to_owned(),
        };
        self.shared
            .log
            .error(&format!("{name} failed: {}\n{unexpected}", self.sql));
        self.fail(ErrorResponse::of(
            INTERNAL_ERROR,
            "Internal error; see the server log",
            "ERROR",
        ))?;
        Ok(false)
    }

    fn dispatch(&mut self, message: FrontendMessage) -> std::result::Result<(), Failure> {
        match message {
            FrontendMessage::Query { sql } => self.handle_query(&sql),
            FrontendMessage::Parse(parse) => self.handle_parse(parse),
            FrontendMessage::Bind(bind) => self.handle_bind(bind),
            FrontendMessage::Describe { kind, name } => self.handle_describe(kind, &name),
            FrontendMessage::Execute { portal, max_rows } => self.handle_execute(portal, max_rows),
            FrontendMessage::Close { kind, name } => self.handle_close(kind, &name),
            FrontendMessage::Flush => self.flush(),
            FrontendMessage::Sync | FrontendMessage::Terminate => Ok(()),
        }
    }

    fn fail(&mut self, response: ErrorResponse) -> std::result::Result<(), Failure> {
        // In Postgres an error aborts the transaction, and no portal outlives that.
        self.portals.clear();
        self.send(&BackendMessage::ErrorResponse(response))
    }

    /// Run each statement and send its rows. An error skips the rest.
    fn handle_query(&mut self, sql: &str) -> std::result::Result<(), Failure> {
        self.shared.log.debug(|| format!("Query: {sql}"));
        self.prepared.remove("");
        self.portals.remove("");
        let engine = self.shared.engine.clone();
        let mut empty = true;
        for (offset, statement) in engine.split_statements(sql) {
            self.sql_offset = offset;
            self.sql = statement.into();
            if engine.is_empty(statement)? {
                continue;
            }
            empty = false;
            if self.closing() {
                // Only a started statement may finish.
                return Err(Failure::Disconnected("server is closing".into()));
            }
            let mut result = engine.execute(statement, &[], &self.session, &self.shared.log)?;
            if !result.columns.is_empty() {
                self.send_columns(&result.columns, &[])?;
            }
            self.send_result(&mut result, &[], 0)?;
            if !self.in_block {
                self.portals.clear(); // a later BEGIN must not keep the portals of an ended block
            }
        }
        if empty {
            self.send(&BackendMessage::EmptyQueryResponse)?;
        }
        Ok(())
    }

    /// Make a prepared statement, checking its SQL against the Tables that exist now.
    fn handle_parse(&mut self, message: Parse) -> std::result::Result<(), Failure> {
        let Parse {
            statement,
            query: sql,
            param_types,
        } = message;
        self.sql.clone_from(&sql);
        self.shared.log.debug(|| format!("Parse: {sql}"));
        if statement.is_empty() {
            self.prepared.remove("");
        } else if self.prepared.contains_key(&statement) {
            return Err(Failure::refused(
                DUPLICATE_STATEMENT,
                format!("Prepared statement {} already exists", PyRepr(&statement)),
            ));
        }

        let engine = &self.shared.engine;
        let description = if engine.is_empty(&sql)? {
            Description::default()
        } else {
            engine.describe(&sql)?
        };
        let mut oids: Vec<u32> = description
            .param_types
            .iter()
            .map(|&t| type_oid(t))
            .collect();
        oids.resize(oids.len().max(param_types.len()), TEXT_OID);
        for (index, &oid) in param_types.iter().enumerate() {
            if UNSPECIFIED_OIDS.contains(&oid) {
                continue;
            }
            if param_type(oid).is_none() {
                return Err(Failure::refused(
                    FEATURE_NOT_SUPPORTED,
                    format!("Parameter ${} has unsupported type OID {oid}", index + 1),
                ));
            }
            oids[index] = oid;
        }
        let prepared = Prepared {
            sql,
            param_oids: oids,
            inferred_types: description.param_types,
            columns: description.columns,
        };
        self.prepared.insert(statement, Rc::new(prepared));
        self.send(&BackendMessage::ParseComplete)
    }

    /// Make a portal from a prepared statement and its parameter values.
    fn handle_bind(&mut self, message: Bind) -> std::result::Result<(), Failure> {
        let prepared = self.find_prepared(&message.statement)?;
        self.sql.clone_from(&prepared.sql);
        if !message.portal.is_empty() && self.portals.contains_key(&message.portal) {
            return Err(Failure::refused(
                DUPLICATE_PORTAL,
                format!("Portal {} already exists", PyRepr(&message.portal)),
            ));
        }
        let (takes, got) = (prepared.param_oids.len(), message.params.len());
        if got != takes {
            return Err(Failure::refused(
                PROTOCOL_VIOLATION,
                format!("Statement takes {takes} parameters, got {got}"),
            ));
        }
        let (columns, formats) = (prepared.columns.len(), message.result_formats.len());
        if columns > 0 && ![0, 1, columns].contains(&formats) {
            return Err(Failure::refused(
                PROTOCOL_VIOLATION,
                format!(
                    "Bind message has {formats} result formats but the statement returns \
                     {columns} columns"
                ),
            ));
        }

        let param_formats = Self::expand_formats(&message.param_formats, got);
        let values = message
            .params
            .iter()
            .zip(&prepared.param_oids)
            .zip(param_formats)
            .enumerate()
            .map(|(index, ((data, &oid), format))| {
                Self::decode_param(index + 1, data.as_deref(), oid, format)
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        // Stops at the last parameter that the SQL uses.
        let params = values
            .into_iter()
            .zip(&prepared.inferred_types)
            .map(|(value, &needed)| Self::to_needed_type(value, needed))
            .collect();
        let formats = Self::expand_formats(&message.result_formats, columns);
        let portal = Portal {
            prepared,
            params,
            formats,
            result: None,
            exhausted: false,
        };
        self.portals.insert(message.portal, portal);
        self.send(&BackendMessage::BindComplete)
    }

    fn handle_describe(&mut self, kind: Target, name: &str) -> std::result::Result<(), Failure> {
        let (prepared, formats) = match kind {
            Target::Statement => {
                let prepared = self.find_prepared(name)?;
                self.send(&BackendMessage::ParameterDescription(
                    prepared.param_oids.clone(),
                ))?;
                (prepared, Vec::new()) // formats are not known until Bind
            }
            Target::Portal => {
                let portal = self
                    .portals
                    .get(name)
                    .ok_or_else(|| Self::no_portal(name))?;
                (portal.prepared.clone(), portal.formats.clone())
            }
        };
        self.sql.clone_from(&prepared.sql);
        if prepared.columns.is_empty() {
            self.send(&BackendMessage::NoData)
        } else {
            self.send_columns(&prepared.columns, &formats)
        }
    }

    /// Run a portal, or go on with one that stopped at an earlier `max_rows`.
    fn handle_execute(&mut self, name: String, max_rows: i32) -> std::result::Result<(), Failure> {
        // Taken out while it runs. An error clears every portal, so it need not go back then.
        let mut portal = self
            .portals
            .remove(&name)
            .ok_or_else(|| Self::no_portal(&name))?;
        self.sql.clone_from(&portal.prepared.sql);
        if self.shared.engine.is_empty(&portal.prepared.sql)? {
            self.portals.insert(name, portal);
            return self.send(&BackendMessage::EmptyQueryResponse);
        }
        let result = match &mut portal.result {
            None => {
                self.shared
                    .log
                    .debug(|| format!("Execute: {}", portal.prepared.sql));
                portal.result.insert(self.shared.engine.execute(
                    &portal.prepared.sql,
                    &portal.params,
                    &self.session,
                    &self.shared.log,
                )?)
            }
            // Running it again would repeat an INSERT.
            Some(result) if result.columns.is_empty() => {
                return Err(Failure::refused(
                    OBJECT_NOT_READY,
                    format!("Portal {} has already run", PyRepr(&name)),
                ));
            }
            Some(result) => result,
        };
        if portal.exhausted {
            // Its rows may not be read again once they have ended.
            let mut done = QueryResult::new(
                result.tag().map(str::to_owned),
                result.columns.clone(),
                Box::new(std::iter::empty()),
            );
            self.send_result(&mut done, &portal.formats, max_rows)?;
        } else {
            portal.exhausted = !self.send_result(result, &portal.formats, max_rows)?;
        }
        self.portals.insert(name, portal);
        Ok(())
    }

    /// Forget a statement or portal. As in Postgres, a statement's portals stay open.
    fn handle_close(&mut self, kind: Target, name: &str) -> std::result::Result<(), Failure> {
        match kind {
            Target::Statement => drop(self.prepared.remove(name)),
            Target::Portal => drop(self.portals.remove(name)),
        }
        self.send(&BackendMessage::CloseComplete)
    }

    fn find_prepared(&self, name: &str) -> std::result::Result<Rc<Prepared>, Failure> {
        self.prepared.get(name).cloned().ok_or_else(|| {
            Failure::refused(
                INVALID_STATEMENT_NAME,
                format!("Prepared statement {} does not exist", PyRepr(name)),
            )
        })
    }

    fn no_portal(name: &str) -> Failure {
        let message = format!("Portal {} does not exist", PyRepr(name));
        Failure::refused(INVALID_PORTAL_NAME, message)
    }

    /// One format code per value: none given means text, and a single one is for all.
    fn expand_formats(formats: &[i16], count: usize) -> Vec<i16> {
        if formats.len() == count {
            formats.to_vec()
        } else {
            vec![formats.first().copied().unwrap_or(TEXT_FORMAT); count]
        }
    }

    fn send_columns(
        &mut self,
        columns: &[(String, ColumnType)],
        formats: &[i16],
    ) -> std::result::Result<(), Failure> {
        let fields = columns
            .iter()
            .zip(Self::expand_formats(formats, columns.len()))
            .map(|((name, column_type), format)| FieldDescription {
                format,
                ..FieldDescription::for_column(name.clone(), *column_type)
            })
            .collect();
        self.send(&BackendMessage::RowDescription(fields))
    }

    /// Send the rows left in `result`, at most `max_rows` of them unless it is 0 or less.
    /// Returns true if the limit stopped it.
    fn send_result(
        &mut self,
        result: &mut QueryResult,
        formats: &[i16],
        max_rows: i32,
    ) -> std::result::Result<bool, Failure> {
        let formats = Self::expand_formats(formats, result.columns.len());
        let limit = usize::try_from(max_rows).ok().filter(|&rows| rows > 0);
        let mut count = 0;
        while limit != Some(count) {
            let Some(row) = result.next() else { break };
            let row = row?;
            if row.len() != formats.len() {
                let message = "A row does not have one value per column";
                return Err(Error::new(Code::Internal, message).into());
            }
            let values = row
                .iter()
                .zip(&formats)
                .map(|(value, &format)| match format {
                    BINARY_FORMAT => BinaryFormat::encode(value),
                    _ => TextFormat::encode(value),
                })
                .collect();
            self.send(&BackendMessage::DataRow(values))?;
            count += 1;
        }
        if limit == Some(count) {
            self.send(&BackendMessage::PortalSuspended)?;
            return Ok(true);
        }

        let tag = match result.tag() {
            Some(tag) if !tag.starts_with("SELECT ") => tag.to_owned(),
            _ => format!("SELECT {count}"), // the rows of this Execute, not of the whole portal
        };
        match tag.as_str() {
            "SET" => self.check_encoding()?,
            "BEGIN" => self.in_block = true,
            "COMMIT" | "ROLLBACK" => self.in_block = false,
            _ if tag.starts_with("DEALLOCATE") => self.deallocate()?,
            _ => {}
        }
        self.send(&BackendMessage::CommandComplete(tag))?;
        Ok(false)
    }

    /// Drop the prepared statements that a `DEALLOCATE` names. ALL keeps the unnamed one.
    fn deallocate(&mut self) -> std::result::Result<(), Failure> {
        match self.shared.engine.statement_info(&self.sql)? {
            StatementInfo::Deallocate(None) => self.prepared.retain(|name, _| name.is_empty()),
            StatementInfo::Deallocate(Some(name)) => {
                self.find_prepared(&name)?;
                self.prepared.remove(&name);
            }
            _ => {}
        }
        Ok(())
    }

    fn to_needed_type(value: Value, needed: ColumnType) -> Value {
        const LIMIT: f64 = 9_223_372_036_854_775_808.0; // 2^63
        match value {
            // A whole float becomes an int where the SQL needs one, as an INSERT in Postgres does.
            Value::Float(number)
                if needed == ColumnType::Int
                    && number.fract() == 0.0
                    && (-LIMIT..LIMIT).contains(&number) =>
            {
                Value::Int(number as i64)
            }
            value => value,
        }
    }

    fn decode_param(
        number: usize,
        data: Option<&[u8]>,
        oid: u32,
        format: i16,
    ) -> std::result::Result<Value, Failure> {
        let Some(data) = data else {
            let message = format!("Parameter ${number} is NULL: not supported");
            return Err(Failure::refused(FEATURE_NOT_SUPPORTED, message));
        };
        let binary = format == BINARY_FORMAT;
        if binary && !BinaryFormat::supports(oid) {
            return Err(Failure::refused(
                FEATURE_NOT_SUPPORTED,
                format!("Parameter ${number} has no binary format for type OID {oid}"),
            ));
        }
        let decoded = if binary {
            BinaryFormat::decode(data, oid)
        } else {
            TextFormat::decode(data, oid)
        };
        decoded.map_err(|error| match error {
            DecodeError::Encoding(reason) => Failure::refused(
                CHARACTER_NOT_IN_REPERTOIRE,
                format!("Parameter ${number} is not valid text: {reason}"),
            ),
            DecodeError::OutOfRange => Failure::refused(
                NUMERIC_VALUE_OUT_OF_RANGE,
                format!("Parameter ${number} is out of range for its type"),
            ),
            DecodeError::Malformed => {
                let sqlstate = if binary {
                    INVALID_BINARY_REPRESENTATION
                } else {
                    INVALID_TEXT_REPRESENTATION
                };
                let type_name = match param_type(oid) {
                    Some(ColumnType::Int) => "int",
                    Some(ColumnType::Float) => "float",
                    Some(ColumnType::Bool) => "bool",
                    Some(ColumnType::Str) | None => "str",
                };
                Failure::refused(
                    sqlstate,
                    format!("Parameter ${number} is not a valid {type_name}"),
                )
            }
        })
    }

    fn is_utf8(encoding: &str) -> bool {
        // Postgres ignores case and punctuation in encoding names. SQL_ASCII means "do not
        // convert", so its clients send and receive the UTF-8 bytes as they are.
        let name: String = encoding.chars().filter(|c| c.is_alphanumeric()).collect();
        ["utf8", "unicode", "sqlascii"].contains(&name.to_lowercase().as_str())
    }

    fn encoding_message(encoding: &str) -> String {
        format!(
            "Client encoding {} is not supported; use UTF8",
            PyRepr(encoding)
        )
    }

    /// Reject a `SET client_encoding` that the Server would not follow.
    fn check_encoding(&self) -> std::result::Result<(), Failure> {
        if let StatementInfo::SetClientEncoding(value) =
            self.shared.engine.statement_info(&self.sql)?
            && !Self::is_utf8(&value)
            && value != "default"
        {
            let message = format!("{} at position 0", Self::encoding_message(&value));
            let mut error = Error::new(Code::SqlUnsupported, message);
            error.position = Some(0);
            return Err(error.into());
        }
        Ok(())
    }

    /// Return the next message, or the error in it. A message with an error stays in the buffer.
    fn read<T>(
        &mut self,
        decode: Decoder<T>,
    ) -> std::result::Result<std::result::Result<T, ProtocolError>, Failure> {
        if self.closing() {
            // Do not start on messages already received.
            return Err(Failure::Disconnected("server is closing".into()));
        }
        loop {
            match decode(&self.received) {
                Ok(Some((message, consumed))) => {
                    self.received.drain(..consumed);
                    return Ok(Ok(message));
                }
                Ok(None) => {}
                Err(error) => return Ok(Err(error)),
            }
            match (&*self.stream).read(&mut self.chunk) {
                Ok(0) => return Err(Failure::Disconnected("end of stream".into())),
                Ok(size) => self.received.extend_from_slice(&self.chunk[..size]),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(Failure::io(error)),
            }
        }
    }

    /// Queue a message, so that small ones share a packet.
    fn send(&mut self, message: &BackendMessage) -> std::result::Result<(), Failure> {
        message
            .encode_into(&mut self.unsent)
            .map_err(Failure::Protocol)?;
        if self.unsent.len() >= BUFFER_SIZE {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> std::result::Result<(), Failure> {
        (&*self.stream)
            .write_all(&self.unsent)
            .map_err(Failure::io)?;
        self.unsent.clear();
        Ok(())
    }

    fn send_ready(&mut self) -> std::result::Result<(), Failure> {
        // BEGIN opens no transaction, but it keeps portals open so that a client can read one in
        // several batches. Report the block, or drivers would skip the COMMIT that ends it.
        if !self.in_block {
            self.portals.clear();
        }
        let status = if self.in_block {
            Status::Block
        } else {
            Status::Idle
        };
        self.send(&BackendMessage::ReadyForQuery(status))?;
        self.flush()
    }

    fn protocol_response(error: ProtocolError, severity: &str) -> ErrorResponse {
        ErrorResponse::of(PROTOCOL_VIOLATION, error.message, severity)
    }

    /// Describe a pipedb error, pointing at its place in the SQL if it has one.
    fn describe_error(&self, error: &Error, severity: &str) -> ErrorResponse {
        let sqlstate = sqlstate(error.code);
        let Some(position) = error.position else {
            return ErrorResponse::of(sqlstate, error.message.clone(), severity);
        };
        // The error's position counts from 0 in its statement, but the P field counts from 1 in
        // the whole message.
        let suffix = format!(" at position {position}");
        let reason = error
            .message
            .strip_suffix(&suffix)
            .unwrap_or(&error.message);
        let mut response = ErrorResponse::of(sqlstate, reason, severity);
        response
            .fields
            .push(('P', (self.sql_offset + position + 1).to_string()));
        response
    }

    /// Send an error before the connection closes, giving the client a chance to read it.
    ///
    /// Closing a socket with unread data resets the connection, which can discard the error, so
    /// first read what the client is still sending.
    fn send_fatal(&mut self, response: ErrorResponse) -> std::result::Result<(), Failure> {
        self.send(&BackendMessage::ErrorResponse(response))?;
        self.flush()?;
        let deadline = Instant::now() + self.shared.limits.drain_timeout;
        let _ = self.stream.shutdown(Shutdown::Write);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() || self.stream.set_read_timeout(Some(remaining)).is_err() {
                break;
            }
            if !matches!((&*self.stream).read(&mut self.chunk), Ok(size) if size > 0) {
                break;
            }
        }
        Ok(())
    }
}
