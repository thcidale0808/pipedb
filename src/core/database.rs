//! The Database: a data directory opened under its lock, where Tables are created, rows are
//! inserted and scans start.

use std::cell::RefCell;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::core::create::TableCreation;
use crate::core::hooks::Hooks;
use crate::core::insert::Insertion;
use crate::core::lock::DirLock;
use crate::core::merge::{self, MergeOperation, PartFiles, PartMerge, PartPin};
use crate::core::python::{PyPath, PyRepr};
use crate::core::scan::SnapshotScan;
use crate::core::stream::{StreamDef, StreamEngine, StreamStore};
use crate::core::system::SystemTables;
use crate::error::{Code, Error, Result};
use crate::types::{ColumnType, Identifier, Input, Row, Value};

#[derive(Debug, Clone)]
pub struct TableDef {
    pub name: String,
    pub columns: Vec<(String, ColumnType)>,
    pub sort_key: Vec<String>,
    /// The Operation that created the Table, which gives it its `pg_class` OID.
    pub op_id: u64,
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
    /// Keeps the Part's files, should a merge replace it while a scan may still read them.
    pub(crate) pin: Option<PartPin>,
}

/// What a query planner reads. Tests can supply their own.
pub trait Catalog {
    fn committed_tables(&self) -> Result<Vec<TableDef>>;
    /// Fails with `TABLE_NOT_FOUND`.
    fn table(&self, name: &str) -> Result<TableDef>;
    /// In Snapshot order, which orders rows with equal Sort Keys.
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

/// What is told of each Stream.
type StreamListener = Box<dyn Fn(StreamDef) + Send>;

/// What an Operation needs exclusive access to.
struct State {
    system: SystemTables,
    files: PartFiles,
    lock: DirLock,
    stream_listener: Option<StreamListener>,
}

/// The [`Catalog`] over the System Tables of a Database whose operation lock is held.
struct SystemCatalog<'a>(RefCell<(&'a mut SystemTables, &'a mut PartFiles)>);

impl<'a> SystemCatalog<'a> {
    fn new(state: &'a mut State) -> Self {
        Self(RefCell::new((&mut state.system, &mut state.files)))
    }
}

impl Catalog for SystemCatalog<'_> {
    fn committed_tables(&self) -> Result<Vec<TableDef>> {
        let records = self.0.borrow_mut().0.committed_tables()?;
        records
            .iter()
            .map(|record| {
                // Python's `pg_class` rows need it, where an insert or a scan does not.
                if !record.contains_key("op_id") {
                    return Err(Error::key("op_id"));
                }
                TableDef::from_record(record)
            })
            .collect()
    }

    fn table(&self, name: &str) -> Result<TableDef> {
        TableDef::find(self.0.borrow_mut().0, name)
    }

    fn active_parts(&self, table: &str) -> Result<Vec<PartEntry>> {
        let (system, files) = &mut *self.0.borrow_mut();
        let records = system.active_parts(table)?;
        records
            .iter()
            .map(|record| {
                let mut part = PartEntry::from_record(record)?;
                part.pin = Some(files.pin(&part.part_id));
                Ok(part)
            })
            .collect()
    }
}

/// Shared between connection threads, so it must stay `Send + Sync`.
pub struct Database {
    data_dir: PathBuf,
    closed: Arc<AtomicBool>,
    /// The operation lock, over what Operations change.
    state: Mutex<State>,
    /// Held for the whole of a merge, so that one runs at a time.
    merging: Mutex<()>,
    hooks: Hooks,
}

impl Database {
    /// Create the data directory if needed, lock it, and recover its System Tables.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with(path, Hooks::default())
    }

    /// [`Database::open`] with hooks for tests.
    pub fn open_with(path: &Path, hooks: Hooks) -> Result<Self> {
        let data_dir = PyPath(path).absolute()?;
        PyPath(&data_dir).mkdir_parents(true)?;
        let mut lock = DirLock::new(&data_dir);
        lock.acquire()?;
        let mut system = SystemTables::bootstrap_with(&data_dir, hooks.clone())?;
        system.recover()?;
        Ok(Self {
            data_dir,
            closed: Arc::default(),
            merging: Mutex::default(),
            state: Mutex::new(State {
                system,
                files: PartFiles::default(),
                lock,
                stream_listener: None,
            }),
            hooks,
        })
    }

    fn lock_state(&self) -> MutexGuard<'_, State> {
        // A panic leaves the files as a crash would, which the System Tables allow for.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take the operation lock of a Database that is still open.
    fn open_state(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.lock_state();
        self.open_guard().check()?;
        Ok(state)
    }

    /// Run `action` on the System Tables under the operation lock.
    pub fn with_system<T>(&self, action: impl FnOnce(&mut SystemTables) -> Result<T>) -> Result<T> {
        action(&mut self.open_state()?.system)
    }

    /// Create a Table and return its Operation ID.
    pub fn create_table(
        &self,
        name: &str,
        columns: &[(String, String)],
        sort_key: &[String],
    ) -> Result<u64> {
        let mut state = self.open_state()?;
        TableCreation {
            data_dir: &self.data_dir,
            system: &mut state.system,
            hooks: &self.hooks,
        }
        .create(name, columns, sort_key)
    }

    /// Save a Stream. Only a [`StreamRunner`](crate::stream::runner::StreamRunner), which
    /// `pipedb serve` starts, reads from it.
    pub fn create_stream(&self, stream: &StreamDef) -> Result<()> {
        Identifier(&stream.name).validate()?;
        stream.validate()?;
        let mut state = self.open_state()?;
        TableDef::find(&mut state.system, &stream.table)?;
        let store = StreamStore(&self.data_dir);
        let StreamEngine::Kafka(kafka) = &stream.engine;
        for existing in store.list()? {
            if existing.name == stream.name {
                let name = PyRepr(&stream.name);
                return Err(Error::stream_exists(format!(
                    "Stream {name} already exists"
                )));
            }
            let StreamEngine::Kafka(other) = &existing.engine;
            if other.group_id == kafka.group_id {
                let (group, name) = (PyRepr(&kafka.group_id), PyRepr(&existing.name));
                let message = format!("Consumer group {group} is already used by Stream {name}");
                return Err(Error::schema(message));
            }
        }
        store.add(stream)?;
        if let Some(listener) = &state.stream_listener {
            listener(stream.clone());
        }
        Ok(())
    }

    /// The saved Streams, in the order they were created.
    pub fn streams(&self) -> Result<Vec<StreamDef>> {
        let _state = self.open_state()?;
        StreamStore(&self.data_dir).list()
    }

    /// Tell `listener` of every saved Stream now, and of each one created later, so that it hears
    /// of each exactly once. It runs under the operation lock, so it must not use this Database.
    pub fn watch_streams(&self, listener: impl Fn(StreamDef) + Send + 'static) -> Result<()> {
        let mut state = self.open_state()?;
        for stream in StreamStore(&self.data_dir).list()? {
            listener(stream);
        }
        state.stream_listener = Some(Box::new(listener));
        Ok(())
    }

    /// Insert rows as one Part and return the Operation ID.
    pub fn insert_from_statement(
        &self,
        table: &str,
        columns: &[String],
        rows: &[Vec<Value>],
    ) -> Result<u64> {
        let rows: Vec<Input> = rows
            .iter()
            .map(|row| Input::List(row.iter().map(Input::from).collect()))
            .collect();
        self.insert_inputs(table, columns, &rows)
    }

    /// [`Database::insert_from_statement`] for values of any type, such as integers outside the
    /// int64 range.
    pub fn insert_inputs(&self, table: &str, columns: &[String], rows: &[Input]) -> Result<u64> {
        let mut state = self.open_state()?;
        self.insertion(&mut state)
            .from_statement(table, columns, rows)
    }

    /// Insert a CSV file as one Part per Chunk and return the Operation IDs.
    pub fn insert_from_file(
        &self,
        table: &str,
        path: &Path,
        chunk_size: usize,
    ) -> Result<Vec<u64>> {
        let mut state = self.open_state()?;
        self.insertion(&mut state)
            .from_file(table, path, chunk_size)
    }

    fn insertion<'a>(&'a self, state: &'a mut State) -> Insertion<'a> {
        Insertion {
            data_dir: &self.data_dir,
            system: &mut state.system,
            hooks: &self.hooks,
        }
    }

    /// Capture the Active Parts and return their rows lazily in Sort Key order.
    pub fn scan(&self, table: &str, columns: Option<&[String]>) -> Result<SnapshotScan> {
        let (definition, parts) = {
            let mut state = self.open_state()?;
            let definition = TableDef::find_for_scan(&mut state.system, table)?;
            (
                definition,
                SystemCatalog::new(&mut state).active_parts(table)?,
            )
        };
        let scan = SnapshotScan::new(&self.data_dir, &definition, parts, columns, None)?;
        Ok(scan
            .with_hooks(self.hooks.clone())
            .guarded(self.open_guard()))
    }

    /// Run `f` under the operation lock, failing if the Database is closed.
    pub fn with_catalog<R>(&self, f: impl FnOnce(&dyn Catalog) -> Result<R>) -> Result<R> {
        let mut state = self.open_state()?;
        f(&SystemCatalog::new(&mut state))
    }

    /// Replace a run of the Table's Active Parts with one Part holding the same rows, and return
    /// the merge's Operation ID. `choose` picks the run from the Parts in Snapshot order, under
    /// the operation lock, so it must not use this Database. Nothing is done, and `None`
    /// returned, unless it picks at least two.
    ///
    /// One merge runs at a time. Inserts and queries go on while it reads and writes. A query
    /// sees either the replaced Parts or the merged one, and the replaced files are deleted once
    /// no scan can still read them.
    pub fn merge(
        &self,
        table: &str,
        choose: impl FnOnce(&[PartEntry]) -> Option<Range<usize>>,
    ) -> Result<Option<u64>> {
        // A panic leaves the files as a crash would, as for the operation lock.
        let _merging = self.merging.lock().unwrap_or_else(PoisonError::into_inner);
        let (definition, inputs) = {
            let mut state = self.open_state()?;
            let State { system, files, .. } = &mut *state;
            files.delete_discarded(&self.data_dir, system)?;
            let definition = TableDef::find(system, table)?;
            let records = system.active_parts(table)?;
            let parts = records.iter().map(PartEntry::from_record);
            let parts = parts.collect::<Result<Vec<_>>>()?;
            let inputs = match choose(&parts).and_then(|run| parts.get(run)) {
                Some(inputs) if inputs.len() > 1 => inputs.to_vec(),
                _ => return Ok(None),
            };
            merge::check_committed(system, &inputs)?;
            (definition, inputs)
        };

        let merge = PartMerge {
            data_dir: &self.data_dir,
            table: &definition,
            hooks: &self.hooks,
        };
        let rows = merge.read(&inputs)?;
        let operation = MergeOperation::start(
            &mut self.open_state()?.system,
            &self.data_dir,
            table,
            &inputs,
        )?;
        let written = merge.write(operation.path(), rows);

        // The Database cannot have closed, which waits for this merge.
        let mut state = self.lock_state();
        let State { system, files, .. } = &mut *state;
        let published = written.and_then(|stats| operation.publish(system, &stats));
        if let Err(error) = published {
            operation.abandon(system, &self.data_dir);
            return Err(error);
        }
        files.retire(&self.data_dir, table, &inputs);
        files.delete_unused();
        Ok(Some(operation.op_id()))
    }

    pub fn open_guard(&self) -> OpenGuard {
        OpenGuard {
            data_dir: self.data_dir.clone(),
            closed: self.closed.clone(),
        }
    }

    /// The hooks this Database was opened with, for the readers of the SQL engine.
    pub(crate) fn hooks(&self) -> Hooks {
        self.hooks.clone()
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Release the data directory lock, once any merge has finished.
    pub fn close(&self) {
        let _merging = self.merging.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.lock_state();
        state.stream_listener = None;
        state.lock.release();
        self.closed.store(true, Ordering::SeqCst);
    }
}

impl Drop for Database {
    /// A Database that goes out of scope is closed, so its unfinished scans fail as they do
    /// after [`Database::close`].
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_a_database_ends_its_unfinished_scans() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path()).unwrap();
        let guard = db.open_guard();
        assert!(guard.check().is_ok());
        drop(db);
        assert_eq!(guard.check().unwrap_err().code, crate::error::Code::Locked);
        Database::open(dir.path()).unwrap();
    }

    #[test]
    fn can_be_shared_between_connection_threads() {
        fn shared<T: Send + Sync>() {}
        fn sent<T: Send>() {}
        shared::<Database>();
        sent::<SnapshotScan>();
    }
}
