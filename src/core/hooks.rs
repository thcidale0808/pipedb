//! Points in the storage code where tests can observe, fail or interrupt an operation.
//!
//! A hook that returns an error fails the operation there, so that it cleans up. A hook that
//! panics or exits the process behaves like a crash.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use crate::error::Result;

#[derive(Debug, Clone, Copy)]
pub enum Step<'a> {
    /// About to read every record of a System Table.
    ReadRecords(&'a Path),
    /// About to read the records of a System Table from a byte offset.
    ReadSuffix(&'a Path, u64),
    /// About to find where the next record of a file will start.
    AppendOffset(&'a Path),
    /// About to append a record to a System Table.
    Append(&'a Path),
    ReadColumn(&'a Path),
    RecoveryStarted,
    OperationStarted,
    TableAdded,
    TableDirCreated(&'a Path),
    RecoveryPartAdded,
    PartAdded,
    ColumnWritten(&'a Path),
    PartWritten(&'a Path),
    PartActivated(&'a str, bool),
    /// A merged Part has replaced the Parts it was made from.
    PartsReplaced(&'a str),
    /// About to retire this many staged Parts, whose outcome is recorded.
    RetiringParts(usize),
    PartsRetired(usize),
    /// About to mark an Operation committed.
    Committing(u64),
    /// About to write the Root Object of a Database on S3, which commits what has changed.
    Publishing,
    /// The Root Object is written, and nobody has been told. An error here is a lost answer.
    Published,
    /// About to drop an Operation's recovery entry.
    ClearingRecovery(u64),
    /// A Stream's rows are durable, and it is about to commit their offsets.
    CommittingOffsets(&'a str),
    /// A Stream has asked for its offsets to be committed, and the broker has answered.
    OffsetsCommitted(&'a str),
    /// A Stream from a Table has read its next rows, and is about to insert them.
    CopyingBatch(&'a str),
    /// A Stream from a Table has committed rows.
    BatchCopied(&'a str),
}

impl Step<'_> {
    /// The name the crash tests give a point to crash at.
    pub fn name(&self) -> &'static str {
        match self {
            Self::ReadRecords(_) => "jsonl.read",
            Self::ReadSuffix(..) => "jsonl.read_suffix",
            Self::AppendOffset(_) => "jsonl.append_offset",
            Self::Append(_) => "jsonl.append",
            Self::ReadColumn(_) => "read_column",
            Self::RecoveryStarted => "recovery.start",
            Self::OperationStarted => "log.start",
            Self::TableAdded => "catalog.add_table",
            Self::TableDirCreated(_) => "mkdir",
            Self::RecoveryPartAdded => "recovery.add_part",
            Self::PartAdded => "parts.add_part",
            Self::ColumnWritten(_) => "write_column",
            Self::PartWritten(_) => "Part.write",
            Self::PartActivated(_, true) => "parts.set_active",
            Self::PartActivated(_, false) => "parts.set_inactive",
            Self::PartsReplaced(_) => "parts.replace",
            Self::RetiringParts(_) => "parts.retire",
            Self::PartsRetired(_) => "parts.retired",
            Self::Committing(_) => "log.commit",
            Self::Publishing => "s3.publish",
            Self::Published => "s3.published",
            Self::ClearingRecovery(_) => "recovery.clear",
            Self::CommittingOffsets(_) => "stream.commit",
            Self::OffsetsCommitted(_) => "stream.committed",
            Self::CopyingBatch(_) => "stream.copy",
            Self::BatchCopied(_) => "stream.copied",
        }
    }
}

type Hook = dyn Fn(&Step<'_>) -> Result<()> + Send + Sync;

/// The hook to run at each [`Step`], which by default does nothing.
#[derive(Clone, Default)]
pub struct Hooks(Option<Arc<Hook>>);

impl Hooks {
    pub fn new(hook: impl Fn(&Step<'_>) -> Result<()> + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(hook)))
    }

    pub(crate) fn hit(&self, step: Step<'_>) -> Result<()> {
        self.0.as_ref().map_or(Ok(()), |hook| hook(&step))
    }
}

impl fmt::Debug for Hooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "Hooks(set)"
        } else {
            "Hooks(none)"
        })
    }
}
