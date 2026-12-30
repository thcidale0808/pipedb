//! Run every saved Stream, each on its own thread, while queries keep running.
//!
//! A Stream inserts its records in batches, one Part each, and commits their offsets only after
//! the Part is committed. A crash in between inserts the batch again. A record that does not fit
//! the Table stops the Stream before it: its offset is never committed, so it is not skipped.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::core::database::Database;
use crate::core::hooks::Step;
use crate::core::python::PyRepr;
use crate::core::stream::{StreamDef, StreamEngine};
use crate::error::{Code, Error, Result};
use crate::pg::server::Log;
use crate::stream::kafka::KafkaSource;
use crate::stream::rabbitmq::RabbitMqSource;
use crate::stream::record::RowMapper;
use crate::stream::source::{Offsets, Polled, Record, Source};
use crate::types::Row;

/// A batch is inserted once it holds this many rows or bytes of records, or is this old.
const BATCH_ROWS: usize = 10_000;
const BATCH_BYTES: usize = 16 * 1024 * 1024;
const BATCH_AGE: Duration = Duration::from_secs(1);

/// How long a Stream waits for a record before it looks whether to stop.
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
        let shared = Arc::new(Shared {
            db: db.clone(),
            log: Arc::new(log),
            stop: AtomicBool::new(false),
            threads: Mutex::default(),
        });
        // The Database keeps the listener, so a strong reference would keep it alive for ever.
        let listener = Arc::downgrade(&shared);
        db.watch_streams(move |stream| {
            if let Some(shared) = listener.upgrade() {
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
        if let Err(error) = self.consume() {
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
            if let Some(record) = record {
                match mapper.map(record.value.as_deref()) {
                    Ok(row) => batch.push(&record, row),
                    Err(error) => {
                        // What came before it is good.
                        self.store(source, &columns, &mut batch)?;
                        let place = source.place(&record);
                        let message = format!("bad record {place}: {}", error.message);
                        return Err(Error::validation(message));
                    }
                }
            }
            if batch.is_due() {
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
        };
        let identity = engine.identity();
        self.warn(&format!(
            "reads {from} {} into Table {} as {} {}",
            PyRepr(source),
            PyRepr(table),
            identity.kind.to_lowercase(),
            PyRepr(identity.name),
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
            let until = Instant::now() + wait;
            while Instant::now() < until {
                if self.shared.stopping() {
                    return Ok(());
                }
                source.keep_alive();
                thread::sleep(POLL);
            }
            wait = (wait * 2).min(LONGEST_RETRY);
        }
        db.hooks().hit(Step::CommittingOffsets(&self.stream.name))?;
        // The rows are in. A later commit covers these offsets, or a restart inserts them again.
        if let Err(error) = source.commit(&batch.offsets) {
            self.warn(&format!("could not commit its offsets: {error}"));
        }
        db.hooks().hit(Step::OffsetsCommitted(&self.stream.name))?;
        *batch = Batch::default();
        Ok(())
    }
}
