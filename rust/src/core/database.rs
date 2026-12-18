//! Owned by task 1. Signatures are the seam for tasks 2 to 4.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::core::scan::SnapshotScan;
use crate::error::{Code, Error, Result};
use crate::types::{ColumnType, Row, Value};

#[derive(Debug, Clone)]
pub struct TableDef {
    pub name: String,
    pub columns: Vec<(String, ColumnType)>,
    pub sort_key: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct PartStats {
    pub min: Row,
    pub max: Row,
}

#[derive(Debug, Clone)]
pub struct PartEntry {
    pub part_id: String,
    /// Relative to the data directory.
    pub path: String,
    pub row_count: u64,
    pub stats: Option<PartStats>,
}

/// What a query planner reads. Tests can supply their own.
pub trait Catalog {
    fn committed_tables(&self) -> Result<Vec<TableDef>>;
    /// Fails with `TABLE_NOT_FOUND`.
    fn table(&self, name: &str) -> Result<TableDef>;
    /// In Part ID order.
    fn active_parts(&self, table: &str) -> Result<Vec<PartEntry>>;
}

/// Lets lazy rows fail with `LOCKED` once their Database closes.
#[derive(Debug, Clone)]
pub struct OpenGuard {
    data_dir: PathBuf,
    closed: Arc<AtomicBool>,
}

impl OpenGuard {
    pub fn check(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            let message = format!("Database is closed: {}", self.data_dir.display());
            return Err(Error::new(Code::Locked, message));
        }
        Ok(())
    }
}

/// Shared between connection threads, so it must stay `Send + Sync`.
pub struct Database {
    data_dir: PathBuf,
    closed: Arc<AtomicBool>,
    operation_lock: Mutex<()>,
}

impl Database {
    pub fn open(_path: &Path) -> Result<Self> {
        todo!("task 1")
    }

    pub fn create_table(
        &self,
        _name: &str,
        _columns: &[(String, String)],
        _sort_key: &[String],
    ) -> Result<u64> {
        todo!("task 1")
    }

    pub fn insert_from_statement(
        &self,
        _table: &str,
        _columns: &[String],
        _rows: &[Vec<Value>],
    ) -> Result<u64> {
        todo!("task 1")
    }

    pub fn insert_from_file(
        &self,
        _table: &str,
        _path: &Path,
        _chunk_size: usize,
    ) -> Result<Vec<u64>> {
        todo!("task 1")
    }

    pub fn scan(&self, _table: &str, _columns: Option<&[String]>) -> Result<SnapshotScan> {
        todo!("task 1")
    }

    /// Run `f` under the operation lock, failing if the Database is closed.
    pub fn with_catalog<R>(&self, _f: impl FnOnce(&dyn Catalog) -> Result<R>) -> Result<R> {
        todo!("task 1")
    }

    pub fn open_guard(&self) -> OpenGuard {
        OpenGuard { data_dir: self.data_dir.clone(), closed: self.closed.clone() }
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn close(&self) {
        let _lock = self.operation_lock.lock();
        todo!("task 1: release the directory lock and set closed")
    }
}
