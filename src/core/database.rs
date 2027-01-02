//! The Database: opened by one process at a time, where Tables are created, rows are inserted and
//! scans start.

use std::cell::RefCell;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use serde_json::json;

use crate::core::copy::{CopyBatch, CopyProgress, Next};
use crate::core::create::TableCreation;
use crate::core::hooks::Hooks;
use crate::core::insert::Insertion;
use crate::core::lock::DirLock;
use crate::core::merge::{self, MergeOperation, PartMerge};
use crate::core::python::{PyPath, PyRepr};
use crate::core::remote::bucket::Bucket;
use crate::core::remote::files::PartFiles;
use crate::core::remote::hybrid::HybridClaim;
use crate::core::remote::owner::{FullClaim, Ownership};
use crate::core::remote::{S3Options, Storage};
use crate::core::scan::SnapshotScan;
use crate::core::staging::{Outcome, Rejection, Staging};
use crate::core::stream::{StreamDef, StreamEngine};
use crate::core::system::{Commit, SystemTables};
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
    /// Relative to the data directory, or to the prefix on S3.
    pub path: String,
    pub row_count: u64,
    pub stats: Option<PartStats>,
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
    storage: Arc<Storage>,
    closed: Arc<AtomicBool>,
    owner: Option<Arc<Ownership>>,
}

impl OpenGuard {
    pub fn check(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            let message = format!("Database is closed: {}", self.storage);
            return Err(Error::new(Code::Locked, message));
        }
        self.owner.as_ref().map_or(Ok(()), |owner| owner.check())
    }
}

/// A batch that a Stream copies between Tables reads no further Part once it holds this many bytes.
const COPY_BYTES: usize = 16 * 1024 * 1024;

/// What is told of each Stream.
type StreamListener = Box<dyn Fn(StreamDef) + Send>;

/// What an Operation needs exclusive access to.
struct State {
    system: SystemTables,
    /// None if there is no data directory.
    lock: Option<DirLock>,
    stream_listener: Option<StreamListener>,
    copies: CopyProgress,
}

/// The [`Catalog`] over the System Tables of a Database whose operation lock is held.
struct SystemCatalog<'a>(RefCell<&'a mut SystemTables>);

impl Catalog for SystemCatalog<'_> {
    fn committed_tables(&self) -> Result<Vec<TableDef>> {
        let records = self.0.borrow_mut().committed_tables()?;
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
        TableDef::find(&mut self.0.borrow_mut(), name)
    }

    fn active_parts(&self, table: &str) -> Result<Vec<PartEntry>> {
        let records = self.0.borrow_mut().active_parts(table)?;
        records.iter().map(PartEntry::from_record).collect()
    }
}

/// Shared between connection threads, so it must stay `Send + Sync`.
pub struct Database {
    storage: Arc<Storage>,
    files: PartFiles,
    /// Set if any of the data is on S3.
    owner: Option<Arc<Ownership>>,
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
        Self::open_storage_with(&Storage::Local(path.to_owned()), hooks)
    }

    /// Open the Database in `storage`, or create it, and recover its System Tables.
    ///
    /// Fails before it writes anything if a Database is there that has another
    /// [`Storage`], and with `LOCKED` if another process has it open. If the last process to use
    /// a Database on S3 did not close it, this waits until its lease has ended.
    pub fn open_storage(storage: &Storage) -> Result<Self> {
        Self::open_storage_with(storage, Hooks::default())
    }

    /// [`Database::open_storage`] with hooks for tests.
    pub fn open_storage_with(storage: &Storage, hooks: Hooks) -> Result<Self> {
        match storage {
            Storage::Local(path) => Self::open_local(path, hooks),
            Storage::Hybrid(path, options) => {
                options.validate()?;
                // What the directory says is checked before the first request.
                HybridClaim::read(&PyPath(path).absolute()?, options)?;
                Self::open_hybrid(path, options, Bucket::connect(options)?, hooks)
            }
            Storage::S3(options) => {
                options.validate()?;
                Self::open_s3(options, Bucket::connect(options)?, hooks)
            }
        }
    }

    fn open_local(path: &Path, hooks: Hooks) -> Result<Self> {
        let data_dir = PyPath(path).absolute()?;
        HybridClaim::check_local(&data_dir)?;
        let lock = Self::lock_directory(&data_dir)?;
        HybridClaim::check_local(&data_dir)?;
        let mut system = SystemTables::bootstrap_with(&data_dir, hooks.clone())?;
        system.recover()?;
        let files = PartFiles::local(&data_dir);
        let storage = Storage::Local(data_dir);
        Ok(Self::opened(
            storage,
            files,
            system,
            Some(lock),
            None,
            hooks,
        ))
    }

    pub(crate) fn open_hybrid(
        path: &Path,
        options: &S3Options,
        bucket: Bucket,
        hooks: Hooks,
    ) -> Result<Self> {
        let data_dir = PyPath(path).absolute()?;
        let claim = HybridClaim::read(&data_dir, options)?;
        Ownership::inspect(&bucket, &claim)?;
        // Nothing has been written before this.
        let lock = Self::lock_directory(&data_dir)?;
        let claim = HybridClaim::read(&data_dir, options)?;
        let owner = Ownership::acquire(Arc::new(bucket), claim, options.lease, hooks.clone())?;
        let open = || -> Result<SystemTables> {
            HybridClaim::claimed(&data_dir, owner.epoch())?;
            let commit = Commit::Confirm(owner.clone());
            let mut system = SystemTables::bootstrap_local(&data_dir, commit, hooks.clone())?;
            system.recover()?;
            Ok(system)
        };
        let system = open().inspect_err(|_| owner.release())?;
        let files = PartFiles::s3(owner.bucket().clone(), owner.epoch());
        let storage = Storage::Hybrid(data_dir, options.clone());
        Ok(Self::opened(
            storage,
            files,
            system,
            Some(lock),
            Some(owner),
            hooks,
        ))
    }

    pub(crate) fn open_s3(options: &S3Options, bucket: Bucket, hooks: Hooks) -> Result<Self> {
        let bucket = Arc::new(bucket);
        let owner = Ownership::acquire(bucket, FullClaim, options.lease, hooks.clone())?;
        let open = || -> Result<SystemTables> {
            let mut system = SystemTables::bootstrap_published(&owner, hooks.clone())?;
            system.recover()?;
            owner.publish()?;
            Ok(system)
        };
        let system = open().inspect_err(|_| owner.release())?;
        let files = PartFiles::s3(owner.bucket().clone(), owner.epoch());
        let storage = Storage::S3(options.clone());
        Ok(Self::opened(
            storage,
            files,
            system,
            None,
            Some(owner),
            hooks,
        ))
    }

    fn lock_directory(data_dir: &Path) -> Result<DirLock> {
        PyPath(data_dir).mkdir_parents(true)?;
        let mut lock = DirLock::new(data_dir);
        lock.acquire()?;
        Ok(lock)
    }

    fn opened(
        storage: Storage,
        files: PartFiles,
        system: SystemTables,
        lock: Option<DirLock>,
        owner: Option<Arc<Ownership>>,
        hooks: Hooks,
    ) -> Self {
        Self {
            storage: Arc::new(storage),
            files,
            owner,
            closed: Arc::default(),
            merging: Mutex::default(),
            state: Mutex::new(State {
                system,
                lock,
                stream_listener: None,
                copies: CopyProgress::default(),
            }),
            hooks,
        }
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
            files: &self.files,
            system: &mut state.system,
            hooks: &self.hooks,
        }
        .create(name, columns, sort_key)
    }

    /// Save a Stream. Only a [`StreamRunner`](crate::stream::runner::StreamRunner), which
    /// `pipedb serve` starts, reads from it. A Stream from a Table copies what is inserted from
    /// now on, whatever start `stream` gives.
    pub fn create_stream(&self, stream: &StreamDef) -> Result<()> {
        self.save_stream(stream, false)
    }

    /// [`Database::create_stream`], unless that Stream is already saved, which keeps its progress.
    /// Fails if the name belongs to a Stream with another definition.
    pub fn ensure_stream(&self, stream: &StreamDef) -> Result<()> {
        self.save_stream(stream, true)
    }

    fn save_stream(&self, stream: &StreamDef, may_exist: bool) -> Result<()> {
        Identifier(&stream.name).validate()?;
        stream.validate()?;
        let mut state = self.open_state()?;
        let table = TableDef::find(&mut state.system, &stream.table)?;
        let mut stream = stream.clone();
        let saved = state.system.streams().list()?;
        if stream.engine.reads_table() {
            let source = TableDef::find(&mut state.system, &stream.source)?;
            // Inserts commit under this lock, so each has either committed or gets a later ID.
            stream = stream.starting_after(state.system.next_op_id()?.saturating_sub(1));
            if let StreamEngine::Staged(options) = &stream.engine {
                let rejected = TableDef::find(&mut state.system, &options.rejected)?;
                Staging::check_columns(&source, &rejected)?;
            } else if source.columns != table.columns {
                let (source, table) = (PyRepr(&source.name), PyRepr(&table.name));
                let message = format!(
                    "Table {source} and Table {table} must have the same columns and types, in \
                     the same order"
                );
                return Err(Error::schema(message));
            }
        }
        let identity = stream.identity();
        for existing in &saved {
            if existing.name == stream.name {
                if may_exist && existing.matches(&stream) {
                    return Ok(());
                }
                let name = PyRepr(&stream.name);
                return Err(Error::stream_exists(format!(
                    "Stream {name} already exists"
                )));
            }
            if let Some(identity) = &identity
                && existing.identity().as_ref() == Some(identity)
            {
                let (used, name) = (PyRepr(&identity.name), PyRepr(&existing.name));
                let message = format!("{} {used} is already used by Stream {name}", identity.kind);
                return Err(Error::schema(message));
            }
        }
        Self::reject_cycle(&stream, &saved)?;
        state.system.streams().add(&stream)?;
        if let Some(listener) = &state.stream_listener {
            listener(stream);
        }
        Ok(())
    }

    /// Fail if `stream` would bring the rows of a Table back to it.
    fn reject_cycle(stream: &StreamDef, saved: &[StreamDef]) -> Result<()> {
        if !stream.engine.reads_table() {
            return Ok(());
        }
        let mut reached = vec![stream.table.as_str()];
        let mut next = 0;
        while let Some(&table) = reached.get(next) {
            if table == stream.source {
                let (from, into) = (PyRepr(&stream.table), PyRepr(&stream.source));
                let message = format!(
                    "Stream {} would make a cycle: Streams already copy Table {from} into \
                     Table {into}",
                    PyRepr(&stream.name)
                );
                return Err(Error::schema(message));
            }
            for other in saved {
                if other.engine.reads_table()
                    && other.source == table
                    && !reached.contains(&other.table.as_str())
                {
                    reached.push(&other.table);
                }
            }
            next += 1;
        }
        Ok(())
    }

    /// What a Stream from a Table copies next, taken under the operation lock.
    pub(crate) fn next_copy(&self, stream: &StreamDef, start: u64) -> Result<Next> {
        let state = &mut *self.open_state()?;
        state.copies.next(&mut state.system, stream, start)
    }

    /// Read the rows of each Part of `batch` without any lock. Inserts that would make it too big
    /// are left to the next one.
    pub(crate) fn read_copy(&self, batch: &mut CopyBatch) -> Result<Vec<Vec<Row>>> {
        let reader = PartMerge {
            files: &self.files,
            table: &batch.source,
            hooks: &self.hooks,
        };
        let (mut rows, mut bytes) = (Vec::new(), 0);
        for part in batch.parts() {
            let read = reader.read(std::slice::from_ref(part))?;
            bytes += read.iter().flatten().map(Value::size).sum::<usize>();
            rows.push(read);
            if bytes >= COPY_BYTES {
                break;
            }
        }
        batch.keep(rows.len());
        Ok(rows)
    }

    /// Insert the rows of `batch` as one Part, whose Operation also saves that they are copied.
    /// After an error, [`Database::next_copy`] tells whether they were.
    pub(crate) fn commit_copy(
        &self,
        stream: &StreamDef,
        batch: &CopyBatch,
        rows: Vec<Row>,
    ) -> Result<()> {
        let state = &mut *self.open_state()?;
        if !state.copies.expects(&stream.name, batch) {
            return Ok(());
        }
        let inserted =
            self.insertion(state)
                .insert_rows(&stream.table, rows, batch.identity(&stream.name));
        match inserted {
            Ok(_) => state.copies.copied(&stream.name, batch),
            Err(_) => state.copies.forget(&stream.name),
        }
        inserted.map(|_| ())
    }

    /// Record what became of a staged `batch`: the rejected records first, then the valid rows,
    /// each as one Part, and only then retire the staged Parts. After an error,
    /// [`Database::next_copy`] tells how much of it was recorded.
    pub(crate) fn commit_staged(
        &self,
        stream: &StreamDef,
        rejected_table: &str,
        batch: &CopyBatch,
        outcome: Outcome,
    ) -> Result<()> {
        let state = &mut *self.open_state()?;
        if !state.copies.expects(&stream.name, batch) {
            return Ok(());
        }
        let recorded = self.record_outcome(state, stream, rejected_table, batch, outcome);
        match recorded {
            Ok(()) => state.copies.copied(&stream.name, batch),
            Err(_) => state.copies.forget(&stream.name),
        }
        recorded?;
        let retired = CopyProgress::retire(&mut state.system, batch);
        if retired.is_err() {
            // Restoring the progress retires them.
            state.copies.forget(&stream.name);
        }
        retired
    }

    fn record_outcome(
        &self,
        state: &mut State,
        stream: &StreamDef,
        rejected_table: &str,
        batch: &CopyBatch,
        outcome: Outcome,
    ) -> Result<()> {
        let Outcome { valid, rejected } = outcome;
        let rejected: Vec<Row> = rejected
            .into_iter()
            .filter(|rejection| batch.records_rejections_of(rejection.staged_id))
            .map(Rejection::into_row)
            .collect();
        if !rejected.is_empty() {
            let source = batch.rejected_identity(&stream.name, valid.is_empty());
            self.insertion(state)
                .insert_rows(rejected_table, rejected, source)?;
        }
        if !valid.is_empty() {
            let source = batch.identity(&stream.name);
            self.insertion(state)
                .insert_rows(&stream.table, valid, source)?;
        }
        Ok(())
    }

    /// Create what the ingestion target `name` needs to deliver into `table`, unless it is there
    /// already: its Staging Table, the Table of its rejected records, and the Stream between them.
    pub fn ensure_ingestion(&self, name: &str, table: &str) -> Result<Staging> {
        Identifier(name).validate()?;
        // Before anything is created for a Table that does not exist.
        self.with_catalog(|catalog| catalog.table(table))?;
        let staging = Staging::new(name);
        for (table, columns, sort_key) in staging.tables() {
            match self.create_table(table, &columns, &[sort_key.to_owned()]) {
                Err(error) if error.code == Code::TableExists => {}
                created => drop(created?),
            }
        }
        self.ensure_stream(&staging.stream(table))?;
        Ok(staging)
    }

    /// Save one record, the text of a JSON object, durably in a Staging Table, and return its
    /// Operation ID.
    pub fn stage(&self, staging: &Staging, record: String) -> Result<u64> {
        let mut state = self.open_state()?;
        self.insertion(&mut state).insert_rows(
            staging.staged(),
            vec![Staging::row(record)],
            json!({"kind": "ingest"}),
        )
    }

    /// The saved Streams, in the order they were created.
    pub fn streams(&self) -> Result<Vec<StreamDef>> {
        self.open_state()?.system.streams().list()
    }

    /// Tell `listener` of every saved Stream now, and of each one created later, so that it hears
    /// of each exactly once. It runs under the operation lock, so it must not use this Database.
    pub fn watch_streams(&self, listener: impl Fn(StreamDef) + Send + 'static) -> Result<()> {
        let mut state = self.open_state()?;
        for stream in state.system.streams().list()? {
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
            files: &self.files,
            system: &mut state.system,
            hooks: &self.hooks,
        }
    }

    /// Capture the Active Parts and return their rows lazily in Sort Key order.
    pub fn scan(&self, table: &str, columns: Option<&[String]>) -> Result<SnapshotScan> {
        let (definition, untyped, parts) = self.with_system(|system| {
            let (definition, untyped) = TableDef::find_for_scan(system, table)?;
            let parts = SystemCatalog(RefCell::new(system)).active_parts(table)?;
            Ok((definition, untyped, parts))
        })?;
        let scan = SnapshotScan::new(&self.files, &definition, parts, columns, None)?;
        Ok(scan
            .untyped(&untyped)
            .with_hooks(self.hooks.clone())
            .guarded(self.open_guard()))
    }

    /// Run `f` under the operation lock, failing if the Database is closed.
    pub fn with_catalog<R>(&self, f: impl FnOnce(&dyn Catalog) -> Result<R>) -> Result<R> {
        let mut state = self.open_state()?;
        f(&SystemCatalog(RefCell::new(&mut state.system)))
    }

    /// Replace a run of the Table's Active Parts with one Part holding the same rows, and return
    /// the merge's Operation ID. `choose` picks the run from the Parts in Snapshot order, under
    /// the operation lock, so it must not use this Database. Nothing is done, and `None`
    /// returned, unless it picks at least two. A Staging Table is never merged.
    ///
    /// One merge runs at a time. Inserts and queries go on while it reads and writes. A query
    /// sees either the replaced Parts or the merged one. The replaced Parts stay on disk,
    /// no longer Active.
    pub fn merge(
        &self,
        table: &str,
        choose: impl FnOnce(&[PartEntry]) -> Option<Range<usize>>,
    ) -> Result<Option<u64>> {
        // A panic leaves the files as a crash would, as for the operation lock.
        let _merging = self.merging.lock().unwrap_or_else(PoisonError::into_inner);
        let Some((definition, inputs)) = self.merge_inputs(table, choose)? else {
            return Ok(None);
        };
        self.apply_merge(&definition, &inputs).map(Some)
    }

    /// The Table and the Parts of it that `choose` picks to merge, taken under the operation
    /// lock.
    fn merge_inputs(
        &self,
        table: &str,
        choose: impl FnOnce(&[PartEntry]) -> Option<Range<usize>>,
    ) -> Result<Option<(TableDef, Vec<PartEntry>)>> {
        let mut state = self.open_state()?;
        let definition = TableDef::find(&mut state.system, table)?;
        let parts = SystemCatalog(RefCell::new(&mut state.system)).active_parts(table)?;
        let inputs = match choose(&parts).and_then(|run| parts.get(run)) {
            Some(inputs) if inputs.len() > 1 => inputs.to_vec(),
            _ => return Ok(None),
        };
        // A merged Part could hold both delivered and undelivered records, and so never be retired.
        let staged = |stream: &StreamDef| {
            matches!(stream.engine, StreamEngine::Staged(_)) && stream.source == table
        };
        if state.system.streams().list()?.iter().any(staged) {
            return Ok(None);
        }
        merge::check_committed(&mut state.system, &inputs)?;
        Ok(Some((definition, inputs)))
    }

    /// Write the rows of `inputs` as one Part, publish it in their place, and return the
    /// Operation ID. The caller holds `merging`.
    fn apply_merge(&self, table: &TableDef, inputs: &[PartEntry]) -> Result<u64> {
        let merge = PartMerge {
            files: &self.files,
            table,
            hooks: &self.hooks,
        };
        let rows = merge.read(inputs)?;
        let operation =
            MergeOperation::start(&mut self.open_state()?.system, &self.files, table, inputs)?;
        let written = merge.write(operation.path(), rows);

        // The Database cannot have closed, which waits for this merge.
        let system = &mut self.lock_state().system;
        let published = written.and_then(|stats| operation.publish(system, &stats));
        if let Err(error) = published {
            operation.abandon(system, &self.files, table);
            return Err(error);
        }
        Ok(operation.op_id())
    }

    pub fn open_guard(&self) -> OpenGuard {
        OpenGuard {
            storage: self.storage.clone(),
            closed: self.closed.clone(),
            owner: self.owner.clone(),
        }
    }

    /// Fail with `LOCKED` if another process may have this Database by now. One on S3 can be
    /// taken over from a process that was silent for too long, such as a suspended one.
    pub(crate) fn confirm_ownership(&self) -> Result<()> {
        self.owner.as_ref().map_or(Ok(()), |owner| owner.confirm())
    }

    /// Call `listener` with the reason if another process takes this Database over, after which
    /// every use of it fails with `LOCKED`. That only happens to one on S3.
    pub fn when_lost(&self, listener: impl FnOnce(&str) + Send + 'static) {
        if let Some(owner) = &self.owner {
            owner.when_lost(Box::new(listener));
        }
    }

    /// The hooks this Database was opened with, for the readers of the SQL engine.
    pub(crate) fn hooks(&self) -> Hooks {
        self.hooks.clone()
    }

    #[cfg(test)]
    pub(crate) fn stop_renewing(&self) {
        if let Some(owner) = &self.owner {
            owner.stop_renewing();
        }
    }

    pub(crate) fn files(&self) -> &PartFiles {
        &self.files
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Let other processes open the Database, once any merge has finished.
    pub fn close(&self) {
        let _merging = self.merging.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = self.lock_state();
        state.stream_listener = None;
        // The data directory last, which protects what a hybrid Database still writes there.
        if let Some(owner) = &self.owner {
            owner.release();
        }
        if let Some(lock) = &mut state.lock {
            lock.release();
        }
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
