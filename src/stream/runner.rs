//! Run every saved Stream, each on its own thread, while queries keep running.
//!
//! A Stream inserts its records in batches, one Part each, and commits their offsets only after
//! the Part is committed. A crash in between inserts the batch again. A record that does not fit
//! the Table stops the Stream before it: its offset is never committed, so it is not skipped.
//!
//! An SQS queue has no offsets: committing deletes the messages. A malformed one stays in the
//! queue while the Stream goes on, as deleting the others does not touch it.
//!
//! A Stream from another Table has no offsets to commit: each batch commits its rows and how far
//! the Stream is together, so nothing is inserted twice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::core::copy::Next;
use crate::core::database::Database;
use crate::core::hooks::Step;
use crate::core::python::PyRepr;
use crate::core::staging::Outcome;
use crate::core::stream::{StreamDef, StreamEngine};
use crate::error::{Code, Error, Result};
use crate::pg::server::Log;
use crate::stream::kafka::KafkaSource;
use crate::stream::rabbitmq::RabbitMqSource;
use crate::stream::record::RowMapper;
use crate::stream::source::{Offsets, Polled, Record, Source};
use crate::stream::sqs::SqsSource;
use crate::types::Row;

/// A batch is inserted once it holds this many rows or bytes of records, or is this old.
const BATCH_ROWS: usize = 10_000;
const BATCH_BYTES: usize = 16 * 1024 * 1024;
const BATCH_AGE: Duration = Duration::from_secs(1);

/// How long a Stream waits for a record before it looks whether to stop, and how often one from a
/// Table looks for new rows.
const POLL: Duration = Duration::from_millis(100);

/// The wait before a failed insert is tried again, which doubles up to the longest.
const RETRY: Duration = Duration::from_secs(1);
const LONGEST_RETRY: Duration = Duration::from_secs(30);

struct Shared {
    db: Arc<Database>,
    log: Arc<Log>,
    stop: AtomicBool,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

/// The running Streams of a Database. Dropping it stops them.
pub struct StreamRunner {
    shared: Arc<Shared>,
}

impl StreamRunner {
    /// Start every saved Stream, and each one created from now on.
    pub fn start(db: Arc<Database>, log: Log) -> Result<Self> {
        Self::start_where(db, log, |_| true)
    }

    /// [`StreamRunner::start`], but leave staged records where they are. A later runner delivers
    /// them.
    pub fn start_without_staged(db: Arc<Database>, log: Log) -> Result<Self> {
        Self::start_where(db, log, |stream| {
            !matches!(stream.engine, StreamEngine::Staged(_))
        })
    }

    fn start_where(db: Arc<Database>, log: Log, runs: fn(&StreamDef) -> bool) -> Result<Self> {
        let shared = Arc::new(Shared {
            db: db.clone(),
            log: Arc::new(log),
            stop: AtomicBool::new(false),
            threads: Mutex::default(),
        });
        // The Database keeps the listener, so a strong reference would keep it alive for ever.
        let listener = Arc::downgrade(&shared);
        db.watch_streams(move |stream| {
            if let Some(shared) = listener.upgrade().filter(|_| runs(&stream)) {
                Worker { shared, stream }.spawn();
            }
        })?;
        Ok(Self { shared })
    }

    /// Stop every Stream and wait for it. Records not yet inserted are read again next time.
    pub fn shutdown(&self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        let threads = std::mem::take(&mut *self.shared.threads());
        for thread in threads {
            // A thread that panicked has already ended.
            let _ = thread.join();
        }
    }
}

impl Drop for StreamRunner {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl Shared {
    fn threads(&self) -> std::sync::MutexGuard<'_, Vec<JoinHandle<()>>> {
        self.threads.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
}

/// The records read since the last commit, as rows.
#[derive(Default)]
struct Batch {
    rows: Vec<Row>,
    bytes: usize,
    offsets: Offsets,
    started: Option<Instant>,
}

impl Batch {
    fn push(&mut self, record: &Record, row: Row) {
        self.started.get_or_insert_with(Instant::now);
        self.rows.push(row);
        self.bytes += record.value.as_ref().map_or(0, Vec::len);
        self.offsets.insert(record.partition, record.offset + 1);
    }

    fn is_due(&self) -> bool {
        self.rows.len() >= BATCH_ROWS
            || self.bytes >= BATCH_BYTES
            || self
                .started
                .is_some_and(|started| started.elapsed() >= BATCH_AGE)
    }
}

/// One running Stream.
struct Worker {
    shared: Arc<Shared>,
    stream: StreamDef,
}

impl Worker {
    fn spawn(self) {
        let shared = self.shared.clone();
        let mut threads = shared.threads();
        if shared.stopping() {
            return;
        }
        let name = PyRepr(&self.stream.name).to_string();
        let spawned = thread::Builder::new()
            .name(format!("stream-{}", self.stream.name))
            .spawn(move || self.run());
        match spawned {
            Ok(thread) => threads.push(thread),
            Err(error) => shared
                .log
                .warning(&format!("Stream {name} could not start: {error}")),
        }
    }

    fn run(&self) {
        let ended = match &self.stream.engine {
            StreamEngine::Table(options) => self.copy_table(options.start, None),
            StreamEngine::Staged(options) => {
                self.copy_table(options.start, Some(&options.rejected))
            }
            StreamEngine::Kafka(_) | StreamEngine::RabbitMq(_) | StreamEngine::Sqs(_) => {
                self.consume()
            }
        };
        if let Err(error) = ended {
            // A closed Database is a shutdown, not a fault of the Stream.
            if error.code != Code::Locked {
                self.warn(&format!(
                    "stopped, and reads no more until the Server restarts: {error}"
                ));
            }
        }
    }

    fn warn(&self, message: &str) {
        let name = PyRepr(&self.stream.name);
        self.shared.log.warning(&format!("Stream {name} {message}"));
    }

    fn consume(&self) -> Result<()> {
        let table = self
            .shared
            .db
            .with_catalog(|catalog| catalog.table(&self.stream.table))?;
        let columns: Vec<String> = table.columns.iter().map(|(name, _)| name.clone()).collect();
        let mapper = RowMapper::new(table);
        let mut source = self.subscribe()?;
        let source = source.as_mut();
        let mut batch = Batch::default();
        while !self.shared.stopping() {
            let record = match source.poll(POLL) {
                Ok(Polled::Record(record)) => Some(record),
                Ok(Polled::Nothing) => None,
                Ok(Polled::Restarted) => {
                    batch = Batch::default();
                    None
                }
                Err(error) => {
                    self.store(source, &columns, &mut batch)?;
                    return Err(error);
                }
            };
            let idle = record.is_none() && source.waits_for_commit();
            if let Some(record) = record {
                match mapper.map(record.value.as_deref()) {
                    Ok(row) => batch.push(&record, row),
                    Err(error) if source.skip(&record, &error) => {}
                    Err(error) => {
                        // What came before it is good.
                        self.store(source, &columns, &mut batch)?;
                        let place = source.place(&record);
                        let message = format!("bad record {place}: {}", error.message);
                        return Err(Error::validation(message));
                    }
                }
            }
            if idle || batch.is_due() {
                self.store(source, &columns, &mut batch)?;
            }
        }
        Ok(())
    }

    /// Start reading from the source, and log from where and as whom.
    fn subscribe(&self) -> Result<Box<dyn Source>> {
        let StreamDef {
            name,
            table,
            source,
            engine,
        } = &self.stream;
        let log = self.shared.log.clone();
        let (from, opened): (_, Box<dyn Source>) = match engine {
            StreamEngine::Kafka(options) => (
                "Kafka topic",
                Box::new(KafkaSource::subscribe(name, source, options, log)?),
            ),
            StreamEngine::RabbitMq(options) => (
                "RabbitMQ stream",
                Box::new(RabbitMqSource::new(name, source, options, log)),
            ),
            StreamEngine::Sqs(options) => (
                "SQS queue",
                Box::new(SqsSource::new(name, source, options, log)?),
            ),
            StreamEngine::Table(_) | StreamEngine::Staged(_) => {
                return Err(Error::internal("A Table is not read as a broker is"));
            }
        };
        let identity = match (engine, self.stream.identity()) {
            // The source already says which queue it is.
            (StreamEngine::Sqs(_), _) | (_, None) => String::new(),
            (_, Some(identity)) => {
                let kind = identity.kind.to_lowercase();
                format!(" as {kind} {}", PyRepr(&identity.name))
            }
        };
        self.warn(&format!(
            "reads {from} {} into Table {}{identity}",
            PyRepr(source),
            PyRepr(table),
        ));
        Ok(opened)
    }

    /// Insert the batch as one Part, then commit its offsets. A failed insert is tried again
    /// until it works or the Stream is stopped.
    fn store(&self, source: &mut dyn Source, columns: &[String], batch: &mut Batch) -> Result<()> {
        if batch.rows.is_empty() {
            return Ok(());
        }
        let db = &self.shared.db;
        let mut wait = RETRY;
        loop {
            match db.insert_from_statement(&self.stream.table, columns, &batch.rows) {
                Ok(_) => break,
                Err(error) if error.code == Code::Locked => return Err(error),
                Err(error) => {
                    let seconds = wait.as_secs();
                    self.warn(&format!(
                        "could not insert, and tries again in {seconds} s: {error}"
                    ));
                }
            }
            if !self.pause(wait, || source.keep_alive()) {
                return Ok(());
            }
            wait = (wait * 2).min(LONGEST_RETRY);
        }
        db.hooks().hit(Step::CommittingOffsets(&self.stream.name))?;
        // The rows are in. A later commit covers these offsets, or a restart inserts them again.
        // A process that has lost the Database must not move offsets that another one goes by.
        let committed = db
            .confirm_ownership()
            .and_then(|()| source.commit(&batch.offsets));
        if let Err(error) = committed {
            if error.code == Code::Locked {
                return Err(error);
            }
            self.warn(&format!("could not commit its offsets: {error}"));
        }
        db.hooks().hit(Step::OffsetsCommitted(&self.stream.name))?;
        *batch = Batch::default();
        Ok(())
    }

    /// Wait before trying again, calling `meanwhile` often. Returns false if the Stream is stopped.
    fn pause(&self, wait: Duration, mut meanwhile: impl FnMut()) -> bool {
        let until = Instant::now() + wait;
        while Instant::now() < until {
            if self.shared.stopping() {
                return false;
            }
            meanwhile();
            thread::sleep(POLL);
        }
        true
    }

    /// Copy what is inserted into the source Table until the Stream is stopped. A batch that
    /// fails is tried again until it works. With a Table for `rejected` records, the source is a
    /// Staging Table.
    fn copy_table(&self, start: u64, rejected: Option<&str>) -> Result<()> {
        let (source, table) = (PyRepr(&self.stream.source), PyRepr(&self.stream.table));
        self.warn(&format!("copies Table {source} into Table {table}"));
        let mut wait = RETRY;
        while !self.shared.stopping() {
            match self.copy_batch(start, rejected) {
                Ok(more) => {
                    wait = RETRY;
                    if !more {
                        thread::sleep(POLL);
                    }
                }
                Err(error) if error.code == Code::Locked => return Err(error),
                Err(error) => {
                    let seconds = wait.as_secs();
                    self.warn(&format!(
                        "could not copy, and tries again in {seconds} s: {error}"
                    ));
                    self.pause(wait, || ());
                    wait = (wait * 2).min(LONGEST_RETRY);
                }
            }
        }
        Ok(())
    }

    /// Copy one batch, if there is one, and say whether to look for more at once. The operation
    /// lock is held only to choose the batch and to insert it.
    fn copy_batch(&self, start: u64, rejected: Option<&str>) -> Result<bool> {
        let db = &self.shared.db;
        let mut batch = match db.next_copy(&self.stream, start)? {
            Next::Batch(batch) => batch,
            Next::Again => return Ok(true),
            Next::Nothing => return Ok(false),
        };
        let rows = db.read_copy(&mut batch)?;
        match rejected {
            None => {
                let rows = rows.into_iter().flatten().collect();
                db.hooks().hit(Step::CopyingBatch(&self.stream.name))?;
                db.commit_copy(&self.stream, &batch, rows)?;
            }
            Some(rejected) => {
                let table = db.with_catalog(|catalog| catalog.table(&self.stream.table))?;
                let mapper = RowMapper::new(table);
                let outcome = Outcome::of(batch.with_operations(rows), |record| {
                    mapper.map(Some(record.as_bytes()))
                })?;
                db.hooks().hit(Step::CopyingBatch(&self.stream.name))?;
                db.commit_staged(&self.stream, rejected, &batch, outcome)?;
            }
        }
        db.hooks().hit(Step::BatchCopied(&self.stream.name))?;
        Ok(batch.more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::hooks::Hooks;
    use crate::core::remote::tests::Shared as Bucket;
    use crate::pg::catalog::Session;
    use crate::types::Value;

    /// Remembers the offsets that were committed to it.
    #[derive(Default)]
    struct Committed(Vec<Offsets>);

    impl Source for Committed {
        fn poll(&mut self, _wait: Duration) -> Result<Polled> {
            Ok(Polled::Nothing)
        }

        fn commit(&mut self, offsets: &Offsets) -> Result<()> {
            self.0.push(offsets.clone());
            Ok(())
        }

        fn place(&self, _record: &Record) -> String {
            String::new()
        }
    }

    fn worker(db: Database) -> Worker {
        let sql = "CREATE TABLE t (id BIGINT) ORDER BY (id)";
        db.execute(sql, &[], &Session::default()).unwrap();
        Worker {
            shared: Arc::new(super::Shared {
                db: Arc::new(db),
                log: Arc::new(Log::new(false, |_| ())),
                stop: AtomicBool::new(false),
                threads: Mutex::default(),
            }),
            stream: StreamDef::from_table("s", "t", "unused"),
        }
    }

    fn batch(id: i64) -> Batch {
        Batch {
            rows: vec![vec![Value::Int(id)]],
            offsets: Offsets::from([(0, id + 1)]),
            ..Batch::default()
        }
    }

    fn ids(db: &Database) -> Vec<Row> {
        db.scan("t", None).unwrap().collect::<Result<_>>().unwrap()
    }

    #[test]
    fn offsets_wait_for_an_insert_that_is_durable() {
        let bucket = Bucket::new();
        let failures = Arc::new(Mutex::new(0));
        let left = failures.clone();
        let hooks = Hooks::new(move |step| {
            let mut left = left.lock().unwrap();
            if matches!(step, Step::Publishing) && *left > 0 {
                *left -= 1;
                return Err(Error::internal("S3 is away"));
            }
            Ok(())
        });
        let worker = worker(bucket.open(hooks).unwrap());
        let mut source = Committed::default();
        *failures.lock().unwrap() = 1000;
        worker.shared.stop.store(true, Ordering::SeqCst);
        let columns = ["id".to_owned()];
        // It gives up only because it is to stop.
        worker.store(&mut source, &columns, &mut batch(1)).unwrap();
        assert!(source.0.is_empty());
        assert!(ids(&worker.shared.db).is_empty());

        *failures.lock().unwrap() = 0;
        worker.store(&mut source, &columns, &mut batch(1)).unwrap();
        assert_eq!(source.0, [Offsets::from([(0, 2)])]);
        assert_eq!(ids(&worker.shared.db).len(), 1);
    }

    /// A process that is suspended between its insert and the commit of its offsets, until another
    /// one has the Database.
    #[test]
    fn a_process_that_lost_the_database_commits_no_offsets() {
        let bucket = Bucket::new();
        let other = bucket.clone();
        let taken = Arc::new(Mutex::new(None));
        let take = taken.clone();
        let old: Arc<Mutex<Option<Arc<Database>>>> = Arc::default();
        let suspended = old.clone();
        let hooks = Hooks::new(move |step| {
            if matches!(step, Step::CommittingOffsets(_))
                && let Some(old) = suspended.lock().unwrap().take()
            {
                old.stop_renewing();
                *take.lock().unwrap() = Some(other.open(Hooks::default()).unwrap());
            }
            Ok(())
        });
        let worker = worker(bucket.open(hooks).unwrap());
        *old.lock().unwrap() = Some(worker.shared.db.clone());
        let mut source = Committed::default();
        let columns = ["id".to_owned()];
        for id in [1, 2] {
            let error = worker
                .store(&mut source, &columns, &mut batch(id))
                .unwrap_err();
            assert_eq!(error.code, Code::Locked);
        }
        assert!(source.0.is_empty());
        // The first insert was durable, and the second one never happened.
        let taken = taken.lock().unwrap();
        assert_eq!(ids(taken.as_ref().unwrap()), [[Value::Int(1)]]);
    }
}
