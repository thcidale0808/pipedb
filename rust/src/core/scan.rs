//! Owned by task 1. Mirrors `pipedb/core/scan.py`.

use std::path::Path;

use crate::core::database::{PartEntry, TableDef};
use crate::error::Result;
use crate::types::Row;

/// Called after each Part is read, with the bytes of the column files read.
pub type OnRead = Box<dyn FnMut(u64) + Send>;

/// Rows of a snapshot in Sort Key order, read lazily.
pub struct SnapshotScan {}

impl SnapshotScan {
    pub fn new(
        _data_dir: &Path,
        _table: &TableDef,
        _parts: Vec<PartEntry>,
        _columns: Option<&[String]>,
        _on_read: Option<OnRead>,
    ) -> Result<Self> {
        todo!("task 1")
    }
}

impl Iterator for SnapshotScan {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        todo!("task 1")
    }
}
