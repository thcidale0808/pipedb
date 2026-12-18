//! Owned by task 1. Mirrors `pipedb/errors.py`.

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    Internal,
    Locked,
    TableExists,
    TableNotFound,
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
        Self { code, message: message.into(), position: None, csv: None }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.code.as_str(), self.message)
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::new(Code::Internal, error.to_string())
    }
}
