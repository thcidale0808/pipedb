//! Owned by task 2. Signatures are the seam for tasks 3 and 4.

use crate::core::database::Database;
use crate::error::{Code, Error, Result};
use crate::pg::catalog::Session;
use crate::types::{ColumnType, Row, Value};

pub type Columns = Vec<(String, ColumnType)>;
pub type Rows = Box<dyn Iterator<Item = Result<Row>> + Send>;

/// The result of one statement. After a failed row, every later read fails the same way.
pub struct QueryResult {
    pub columns: Columns,
    tag: Option<String>,
    rows: Rows,
    count: usize,
    error: Option<Error>,
}

impl QueryResult {
    /// A `None` tag becomes `SELECT n` once the last row has been read.
    pub fn new(tag: Option<String>, columns: Columns, rows: Rows) -> Self {
        Self {
            columns,
            tag,
            rows,
            count: 0,
            error: None,
        }
    }

    pub fn tag(&self) -> Option<&str> {
        self.tag.as_deref()
    }
}

impl Iterator for QueryResult {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(error) = &self.error {
            return Some(Err(error.clone()));
        }
        match self.rows.next() {
            Some(Ok(row)) => {
                self.count += 1;
                Some(Ok(row))
            }
            Some(Err(error)) => {
                self.error = Some(error.clone());
                Some(Err(error))
            }
            None => {
                let count = self.count;
                self.tag.get_or_insert_with(|| format!("SELECT {count}"));
                None
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Description {
    pub param_types: Vec<ColumnType>,
    pub columns: Columns,
}

impl Database {
    pub fn execute(
        &self,
        _sql: &str,
        _params: &[Value],
        _session: &Session,
    ) -> Result<QueryResult> {
        Err(Error::new(
            Code::Internal,
            "task 2: execute is not ported yet",
        ))
    }

    pub fn describe(&self, _sql: &str) -> Result<Description> {
        Err(Error::new(
            Code::Internal,
            "task 2: describe is not ported yet",
        ))
    }
}
