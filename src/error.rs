//! The errors pipedb reports: a code, a message and, for a failed CSV insert, what it committed.
//!
//! A failure with no code of its own, such as an operating system error, has [`Code::Internal`].
//! Its message is worded as Python words the matching exception, `OSError`, `ValueError` or
//! `KeyError`, because clients see it.

use std::io;
use std::path::Path;

use crate::core::python::PyRepr;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    Internal,
    Locked,
    TableExists,
    TableNotFound,
    StreamExists,
    SchemaInvalid,
    ValueInvalid,
    DataCorrupt,
    PartWriteFailed,
    ParamCount,
    SqlSyntax,
    SqlUnsupported,
}

impl Code {
    pub fn as_str(self) -> &'static str {
        match self {
            Code::Internal => "PIPEDB_ERROR",
            Code::Locked => "LOCKED",
            Code::TableExists => "TABLE_EXISTS",
            Code::TableNotFound => "TABLE_NOT_FOUND",
            Code::StreamExists => "STREAM_EXISTS",
            Code::SchemaInvalid => "SCHEMA_INVALID",
            Code::ValueInvalid => "VALUE_INVALID",
            Code::DataCorrupt => "DATA_CORRUPT",
            Code::PartWriteFailed => "PART_WRITE_FAILED",
            Code::ParamCount => "PARAM_COUNT",
            Code::SqlSyntax => "SQL_SYNTAX",
            Code::SqlUnsupported => "SQL_UNSUPPORTED",
        }
    }
}

/// Set when a CSV insert fails part way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvFailure {
    pub op_ids: Vec<u64>,
    pub chunk: usize,
    pub row: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct Error {
    pub code: Code,
    /// The full message, including " at position N" for SQL errors.
    pub message: String,
    /// Character (not byte) offset in the SQL text.
    pub position: Option<usize>,
    pub csv: Option<CsvFailure>,
}

impl Error {
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            position: None,
            csv: None,
        }
    }

    pub fn locked(message: impl Into<String>) -> Self {
        Self::new(Code::Locked, message)
    }

    pub fn table_exists(message: impl Into<String>) -> Self {
        Self::new(Code::TableExists, message)
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(Code::TableNotFound, message)
    }

    pub fn stream_exists(message: impl Into<String>) -> Self {
        Self::new(Code::StreamExists, message)
    }

    pub fn schema(message: impl Into<String>) -> Self {
        Self::new(Code::SchemaInvalid, message)
    }

    pub fn validation(message: impl Into<String>) -> Self {
        Self::new(Code::ValueInvalid, message)
    }

    pub fn corruption(message: impl Into<String>) -> Self {
        Self::new(Code::DataCorrupt, message)
    }

    /// A failure with no code of its own.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(Code::Internal, message)
    }

    /// A missing key, worded as Python's `KeyError`: the `repr` of the key.
    pub fn key(key: &str) -> Self {
        Self::internal(PyRepr(key).to_string())
    }

    /// An operating system error, worded as Python's `OSError`.
    pub fn os(error: &io::Error, path: Option<&Path>) -> Self {
        let text = error.to_string();
        let Some(errno) = error.raw_os_error() else {
            return Self::internal(text);
        };
        let suffix = format!(" (os error {errno})");
        let reason = text.strip_suffix(&suffix).unwrap_or(&text);
        Self::internal(match path {
            Some(path) => {
                let path = path.to_string_lossy();
                format!("[Errno {errno}] {reason}: {}", PyRepr(&path))
            }
            None => format!("[Errno {errno}] {reason}"),
        })
    }
}

/// The same text as Python's `str()` of the exception.
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.code {
            Code::Internal => f.write_str(&self.message),
            code => write!(f, "[{}] {}", code.as_str(), self.message),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::os(&error, None)
    }
}

/// Turn an `io::Result` into a pipedb [`Result`], naming the path the operation was on.
pub(crate) trait IoContext<T> {
    fn at(self, path: &Path) -> Result<T>;
    fn unnamed(self) -> Result<T>;
}

impl<T> IoContext<T> for io::Result<T> {
    fn at(self, path: &Path) -> Result<T> {
        self.map_err(|error| Error::os(&error, Some(path)))
    }

    fn unnamed(self) -> Result<T> {
        self.map_err(|error| Error::os(&error, None))
    }
}
