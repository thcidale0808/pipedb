//! What the runner needs of each Stream Engine.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::core::python::PyRepr;
use crate::error::{Error, Result};
use crate::pg::server::Log;

/// Where a record is in its source, and its value.
pub(crate) struct Record {
    /// Always 0 in a source without partitions.
    pub partition: i32,
    /// Counts up in each partition. A source without offsets of its own numbers its records.
    pub offset: i64,
    pub value: Option<Vec<u8>>,
}

/// The offset to resume from in each partition: the one after the last record read.
pub(crate) type Offsets = BTreeMap<i32, i64>;

pub(crate) enum Polled {
    Record(Record),
    /// Nothing arrived in time.
    Nothing,
    /// The source starts again after the last offsets committed. Records read since then come
    /// again, so those not yet inserted must be dropped.
    Restarted,
}

/// A place that one Stream reads records from, which keeps the Stream's offsets.
pub(crate) trait Source {
    /// The next record, if one arrives within `timeout`. Fails only where reading on could pass
    /// over a record; the source itself retries after any other error.
    fn poll(&mut self, timeout: Duration) -> Result<Polled>;

    /// Commit, and wait for the broker to have done so.
    fn commit(&mut self, offsets: &Offsets) -> Result<()>;

    /// Whether the source may send no more until what was read is committed, so that a batch must
    /// not wait for others once nothing arrives.
    fn waits_for_commit(&self) -> bool {
        false
    }

    /// Go on without a record that does not fit the Table, for `error`, if the source keeps it
    /// where it is however far the Stream goes on. Returns false if the Stream has to stop.
    fn skip(&mut self, _record: &Record, _error: &Error) -> bool {
        false
    }

    /// Called often while the runner is too busy to poll.
    fn keep_alive(&mut self) {}

    /// Where a record is, for the log.
    fn place(&self, record: &Record) -> String;
}

/// Logs what goes wrong with a broker, once for each kind of error until a record arrives again,
/// as the same error repeats for as long as a broker is away.
pub(crate) struct Reports {
    stream: String,
    log: Arc<Log>,
    seen: Mutex<Vec<String>>,
}

impl Reports {
    pub fn new(stream: &str, log: Arc<Log>) -> Self {
        Self {
            stream: PyRepr(stream).to_string(),
            log,
            seen: Mutex::default(),
        }
    }

    pub fn report(&self, kind: String, message: &str) {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        if !seen.contains(&kind) {
            seen.push(kind);
            self.log
                .warning(&format!("Stream {}: {message}", self.stream));
        }
    }

    /// Log a message whatever was logged before.
    pub fn log(&self, message: &str) {
        self.log
            .warning(&format!("Stream {} {message}", self.stream));
    }

    pub fn recovered(&self) {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}
