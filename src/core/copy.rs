//! What a Stream from one Table into another has copied, and what it copies next.
//!
//! The Operation Log is the ordered list of changes. An insert takes its Operation ID and commits
//! under one hold of the operation lock, so whoever takes the lock sees every insert up to the
//! last one finished, in the order they committed. A merge is another kind of Operation, and
//! keeps the Parts it replaces, so an insert is read from its own Part however often it was merged.
//!
//! The Operation that inserts a batch names the Stream and the last Operation copied. The rows
//! and the progress therefore commit in one record, and nothing else has to be saved.

use std::collections::HashMap;

use serde_json::{Value as Json, json};

use crate::core::database::{PartEntry, TableDef};
use crate::core::jsonl::Record;
use crate::core::python::PyJson;
use crate::core::stream::StreamDef;
use crate::core::system::{Folded, SystemTables};
use crate::error::{Error, Result};

/// A batch takes whole inserts, and no more once it has this many rows.
const BATCH_ROWS: u64 = 10_000;
/// The most Operations looked at under one hold of the operation lock.
const SCANNED_OPERATIONS: usize = 10_000;

/// The next inserts to copy.
pub(crate) struct CopyBatch {
    /// The Table they are read from.
    pub source: TableDef,
    /// The last Operation copied before this batch, and the last one in it.
    after: u64,
    through: u64,
    /// The Part each insert wrote, with its Operation ID, in the order they committed.
    parts: Vec<(u64, PartEntry)>,
    /// Whether there may be more to copy after it.
    pub more: bool,
}

impl CopyBatch {
    pub fn parts(&self) -> impl Iterator<Item = &PartEntry> {
        self.parts.iter().map(|(_, part)| part)
    }

    /// Leave the inserts after the first `count` to the next batch.
    pub fn keep(&mut self, count: usize) {
        if count < self.parts.len() {
            self.parts.truncate(count);
            self.through = self.parts.last().map_or(self.after, |(op_id, _)| *op_id);
            self.more = true;
        }
    }

    /// What the Operation that inserts this batch has as its `source`.
    pub fn identity(&self, stream: &str) -> Json {
        json!({"kind": "stream", "stream": stream, "after": self.after, "through": self.through})
    }
}

pub(crate) enum Next {
    Batch(CopyBatch),
    /// Nothing in the Operations looked at, but there are more.
    Again,
    Nothing,
}

/// How far one Stream is.
#[derive(Clone, Copy)]
struct Cursor {
    /// The last Operation copied, which is saved with the rows.
    copied: u64,
    /// The last Operation known to need no copy, at or after `copied`. It is not saved.
    seen: u64,
}

/// The cursors of the Streams that have run since the Database was opened, by Stream name.
#[derive(Default)]
pub(crate) struct CopyProgress(HashMap<String, Cursor>);

impl CopyProgress {
    /// Read the progress from the Operation Log again, after a batch that may have committed.
    pub fn forget(&mut self, stream: &str) {
        self.0.remove(stream);
    }

    /// Whether `batch` still comes next. It does not if another runner has copied it.
    pub fn expects(&self, stream: &str, batch: &CopyBatch) -> bool {
        self.0
            .get(stream)
            .is_some_and(|cursor| cursor.copied == batch.after)
    }

    pub fn copied(&mut self, stream: &str, batch: &CopyBatch) {
        if let Some(cursor) = self.0.get_mut(stream) {
            cursor.copied = batch.through;
            cursor.seen = cursor.seen.max(batch.through);
        }
    }

    /// The inserts to copy next. `start` is the last Operation before the Stream was created.
    pub fn next(
        &mut self,
        system: &mut SystemTables,
        stream: &StreamDef,
        start: u64,
    ) -> Result<Next> {
        let cursor = match self.0.get(&stream.name) {
            Some(cursor) => *cursor,
            None => {
                let copied = Self::restore(system, &stream.name, start)?;
                let seen = copied;
                *self
                    .0
                    .entry(stream.name.clone())
                    .or_insert(Cursor { copied, seen })
            }
        };
        let found = Inserts::find(system.log.records()?, &stream.source, cursor.seen);
        if !found.unfinished.is_empty() {
            // No insert is running, as this holds the operation lock. These failed, and so did
            // marking them failed.
            for op_id in found.unfinished {
                Self::fail(system, op_id)?;
            }
            return Ok(Next::Again);
        }
        if found.committed.is_empty() {
            if let Some(cursor) = self.0.get_mut(&stream.name) {
                cursor.seen = found.seen;
            }
            return Ok(if found.more {
                Next::Again
            } else {
                Next::Nothing
            });
        }
        let parts = Self::parts(system.parts.records()?, &found.committed)?;
        Ok(Next::Batch(CopyBatch {
            source: TableDef::find(system, &stream.source)?,
            after: cursor.copied,
            through: parts.last().map_or(cursor.copied, |(op_id, _)| *op_id),
            more: found.more || parts.len() < found.committed.len(),
            parts,
        }))
    }

    /// The last Operation that a committed batch of the Stream copied, or `start` without one.
    fn restore(system: &mut SystemTables, stream: &str, start: u64) -> Result<u64> {
        let mut copied = start;
        let mut unfinished = Vec::new();
        for (op_id, operation) in Inserts::since(system.log.records()?, start) {
            let Some(source) = operation.get("source").filter(|source| {
                source.get("kind") == Some(&json!("stream"))
                    && source.get("stream").and_then(Json::as_str) == Some(stream)
            }) else {
                continue;
            };
            if Inserts::status(operation) == Some("committed") {
                let through = source.get("through").and_then(|op| PyJson(op).unsigned());
                copied = copied.max(through.ok_or_else(|| {
                    Error::corruption(format!("Operation {op_id} does not say what it copied"))
                })?);
            } else {
                unfinished.push((op_id, Inserts::status(operation) == Some("failed")));
            }
        }
        if !unfinished.is_empty() {
            // The rows of a batch that failed may still show, and must not once it is copied again.
            let tracked = system.tracked_ops()?;
            for (op_id, failed) in unfinished {
                if !failed || tracked.contains(&op_id.to_string()) {
                    Self::fail(system, op_id)?;
                }
            }
        }
        Ok(copied)
    }

    /// Finish the cleanup of an insert that failed.
    fn fail(system: &mut SystemTables, op_id: u64) -> Result<()> {
        let records = system.log.records()?;
        let status = records.get(&op_id.to_string()).and_then(Inserts::status);
        if status != Some("failed") {
            system.log.set_status(op_id, "failed")?;
        }
        system.finish_failed(op_id)
    }

    /// The Parts of the first of these inserts, up to [`BATCH_ROWS`] but at least one.
    fn parts(records: &Folded, inserts: &[u64]) -> Result<Vec<(u64, PartEntry)>> {
        let op_id = |part: &Record| {
            let op_id = part.get("op_id").and_then(|op_id| PyJson(op_id).unsigned());
            op_id.unwrap_or(0)
        };
        // An Operation registers its Part under the lock hold that gave it its ID, so Parts are
        // in the order of their Operations.
        let first = inserts.first().copied().unwrap_or(0);
        let start = records.partition_point(|_, part| op_id(part) < first);
        let mut registered = records.iter().skip(start).peekable();
        let mut parts = Vec::new();
        let mut rows = 0u64;
        for &insert in inserts {
            while registered.next_if(|(_, p)| op_id(p) < insert).is_some() {}
            let Some((_, part)) = registered.next_if(|(_, p)| op_id(p) == insert) else {
                let message = format!("Operation {insert} has committed without a Part");
                return Err(Error::corruption(message));
            };
            let part = PartEntry::from_record(part)?;
            rows = rows.saturating_add(part.row_count);
            if rows > BATCH_ROWS && !parts.is_empty() {
                break;
            }
            parts.push((insert, part));
        }
        Ok(parts)
    }
}

/// The inserts into one Table among the Operations after some point.
struct Inserts {
    committed: Vec<u64>,
    /// Neither committed nor failed.
    unfinished: Vec<u64>,
    /// The last Operation looked at.
    seen: u64,
    more: bool,
}

impl Inserts {
    fn find(log: &Folded, table: &str, after: u64) -> Self {
        let mut found = Self {
            committed: Vec::new(),
            unfinished: Vec::new(),
            seen: after,
            more: false,
        };
        let mut operations = Self::since(log, after).peekable();
        for _ in 0..SCANNED_OPERATIONS {
            let Some((op_id, operation)) = operations.next() else {
                return found;
            };
            // It failed before it was logged, so the next Operation may get the same ID.
            if !operation.contains_key("operation") && operations.peek().is_none() {
                return found;
            }
            if operation.get("operation").and_then(Json::as_str) == Some("insert")
                && operation.get("table").and_then(Json::as_str) == Some(table)
            {
                match Self::status(operation) {
                    Some("committed") => found.committed.push(op_id),
                    Some("failed") => {}
                    _ => found.unfinished.push(op_id),
                }
            }
            found.seen = op_id;
        }
        found.more = operations.peek().is_some();
        found
    }

    /// The Operations after `after`. The log has them in the order of their IDs.
    fn since(log: &Folded, after: u64) -> impl Iterator<Item = (u64, &Record)> {
        let number = |op_id: &String| op_id.parse().unwrap_or(0);
        let start = log.partition_point(|op_id, _| number(op_id) <= after);
        log.iter()
            .skip(start)
            .map(move |(op_id, operation)| (number(op_id), operation))
    }

    fn status(operation: &Record) -> Option<&str> {
        operation.get("status").and_then(Json::as_str)
    }
}
