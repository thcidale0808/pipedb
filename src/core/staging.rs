//! Staging Tables: where ingested records are durable before they are checked.
//!
//! A Staging Table keeps each record as the text it arrived as, so it can hold one that does not
//! fit the target Table. A Stream checks the records on their way to the target. Those that do not
//! fit go to another Table, with the reason.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::core::database::TableDef;
use crate::core::python::PyRepr;
use crate::core::stream::StreamDef;
use crate::error::{Code, Error, Result};
use crate::types::{ColumnType, Row, Value};

/// A column's name and the name of its type.
type NamedColumn = (String, String);

type Columns = &'static [(&'static str, ColumnType)];

/// Sorted by the time, as the Part Registry keeps the first and last Sort Key of each Part, and
/// a record can be big.
const STAGED: Columns = &[
    ("received_at", ColumnType::Int),
    ("record", ColumnType::Str),
];
const REJECTED: Columns = &[
    ("staged_id", ColumnType::Int),
    ("received_at", ColumnType::Int),
    ("reason", ColumnType::Str),
    ("record", ColumnType::Str),
];

/// The names of what one ingestion target uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Staging {
    stream: String,
    staged: String,
    rejected: String,
}

impl Staging {
    pub(crate) fn new(target: &str) -> Self {
        Self {
            stream: format!("ingest_{target}"),
            staged: format!("ingest_{target}_staged"),
            rejected: format!("ingest_{target}_rejected"),
        }
    }

    /// The Staging Table.
    pub fn staged(&self) -> &str {
        &self.staged
    }

    /// The Table of the rejected records.
    pub fn rejected(&self) -> &str {
        &self.rejected
    }

    /// The name, columns and Sort Key of each Table.
    pub(crate) fn tables(&self) -> [(&str, Vec<NamedColumn>, &'static str); 2] {
        let columns = |columns: Columns| {
            let named = |&(name, kind): &(&str, ColumnType)| (name.into(), kind.name().into());
            columns.iter().map(named).collect()
        };
        [
            (&self.staged, columns(STAGED), "received_at"),
            (&self.rejected, columns(REJECTED), "staged_id"),
        ]
    }

    /// The Stream that delivers into `table`.
    pub(crate) fn stream(&self, table: &str) -> StreamDef {
        StreamDef::from_staging(&self.stream, table, &self.staged, &self.rejected)
    }

    /// Fail unless the Tables have the columns that a Stream from a Staging Table needs.
    pub(crate) fn check_columns(staged: &TableDef, rejected: &TableDef) -> Result<()> {
        for (table, columns) in [(staged, STAGED), (rejected, REJECTED)] {
            let own = table.columns.iter().map(|(name, kind)| (&**name, *kind));
            if !own.eq(columns.iter().copied()) {
                let message = format!(
                    "Table {} is not one that ingestion can use, as it has other columns",
                    PyRepr(&table.name)
                );
                return Err(Error::schema(message));
            }
        }
        Ok(())
    }

    /// The staged row of a record that arrives now.
    pub(crate) fn row(record: String) -> Row {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let millis = i64::try_from(now.as_millis()).unwrap_or(i64::MAX);
        vec![Value::Int(millis), Value::Str(record)]
    }
}

/// A record that does not fit the target Table.
pub(crate) struct Rejection {
    /// The Operation that staged it.
    pub staged_id: u64,
    received_at: Value,
    reason: String,
    record: Value,
}

impl Rejection {
    pub fn into_row(self) -> Row {
        // Operation IDs count up from 1.
        let staged_id = i64::try_from(self.staged_id).unwrap_or(i64::MAX);
        vec![
            Value::Int(staged_id),
            self.received_at,
            Value::Str(self.reason),
            self.record,
        ]
    }
}

/// What becomes of the records of one batch.
pub(crate) struct Outcome {
    /// Rows of the target Table.
    pub valid: Vec<Row>,
    pub rejected: Vec<Rejection>,
}

impl Outcome {
    /// Sort the staged rows of each Operation by whether `map` makes a row of the record. Any
    /// error but an invalid value says nothing about the record, and is returned.
    pub fn of(
        staged: impl Iterator<Item = (u64, Vec<Row>)>,
        map: impl Fn(&str) -> Result<Row>,
    ) -> Result<Self> {
        let mut outcome = Self {
            valid: Vec::new(),
            rejected: Vec::new(),
        };
        for (staged_id, rows) in staged {
            for row in rows {
                let Ok([received_at, Value::Str(record)]) = <[Value; 2]>::try_from(row) else {
                    let message = format!("Operation {staged_id} staged a row without a record");
                    return Err(Error::corruption(message));
                };
                match map(&record) {
                    Ok(row) => outcome.valid.push(row),
                    Err(error) if error.code == Code::ValueInvalid => {
                        outcome.rejected.push(Rejection {
                            staged_id,
                            received_at,
                            reason: error.message,
                            record: Value::Str(record),
                        });
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(outcome)
    }
}
