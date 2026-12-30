//! Merge small Parts on one background thread while queries and inserts go on.
//!
//! The thread takes the Tables in turn and runs one merge at a time. A Table whose merge fails is
//! tried again later, waiting twice as long after each failure, and does not hold back the others.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::Value as Json;

use crate::core::database::Database;
use crate::core::merge::MergePolicy;
use crate::core::python::PyRepr;
use crate::error::Result;
use crate::pg::server::Log;

/// How long the thread waits when it finds nothing to merge.
const PAUSE: Duration = Duration::from_secs(1);
/// The longest wait before a failed merge is tried again.
const LONGEST_RETRY: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Stop {
    requested: Mutex<bool>,
    changed: Condvar,
}

impl Stop {
    fn request(&self) {
        *self
            .requested
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = true;
        self.changed.notify_all();
    }

    fn requested(&self) -> bool {
        *self
            .requested
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Return after `time`, or as soon as a stop is requested.
    fn wait(&self, time: Duration) {
        let requested = self
            .requested
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let _ = self
            .changed
            .wait_timeout_while(requested, time, |requested| !*requested);
    }
}

/// The background merges of a Database. Dropping it stops them.
pub struct MergeRunner {
    stop: Arc<Stop>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl MergeRunner {
    /// Start merging with the default [`MergePolicy`].
    pub fn start(db: Arc<Database>, log: Log) -> Result<Self> {
        Self::start_with(db, log, MergePolicy::default(), PAUSE)
    }

    /// [`MergeRunner::start`] with the policy and the wait of a test. `pause` is also the wait
    /// before the first retry of a failed merge.
    pub fn start_with(
        db: Arc<Database>,
        log: Log,
        policy: MergePolicy,
        pause: Duration,
    ) -> Result<Self> {
        let stop = Arc::new(Stop::default());
        let worker = Worker {
            db,
            log,
            policy,
            pause,
            stop: stop.clone(),
            failures: HashMap::new(),
        };
        let thread = thread::Builder::new()
            .name("merge".into())
            .spawn(move || worker.run())?;
        Ok(Self {
            stop,
            thread: Mutex::new(Some(thread)),
        })
    }

    /// Stop merging, once any running merge has finished.
    pub fn shutdown(&self) {
        self.stop.request();
        let mut running = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(thread) = running.take() {
            // A thread that panicked has already ended.
            let _ = thread.join();
        }
    }
}

impl Drop for MergeRunner {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// When to try again what failed.
struct Failure {
    until: Instant,
    delay: Duration,
}

struct Worker {
    db: Arc<Database>,
    log: Log,
    policy: MergePolicy,
    pause: Duration,
    stop: Arc<Stop>,
    /// By Table name. The empty name, which no Table has, is for listing the Tables.
    failures: HashMap<String, Failure>,
}

impl Worker {
    fn run(mut self) {
        while !self.stop.requested() {
            if !self.pass() {
                self.stop.wait(self.pause);
            }
        }
    }

    /// Try one merge in each Table, and say whether any Table was merged.
    fn pass(&mut self) -> bool {
        let mut merged = false;
        for table in self.tables() {
            if self.stop.requested() {
                break;
            }
            if self.waiting(&table) {
                continue;
            }
            let policy = self.policy;
            match self.db.merge(&table, |parts| policy.select(parts)) {
                Ok(op_id) => {
                    self.failures.remove(&table);
                    merged |= op_id.is_some();
                }
                Err(error) => {
                    let what = format!("merge Parts of Table {}", PyRepr(&table));
                    self.failed(table, &what, &error.to_string());
                }
            }
        }
        merged
    }

    fn tables(&mut self) -> Vec<String> {
        if self.waiting("") {
            return Vec::new();
        }
        match self.db.with_system(|system| system.committed_tables()) {
            Ok(records) => {
                self.failures.remove("");
                records
                    .iter()
                    .filter_map(|record| record.get("table").and_then(Json::as_str))
                    .map(str::to_owned)
                    .collect()
            }
            Err(error) => {
                self.failed(
                    String::new(),
                    "list the Tables to merge",
                    &error.to_string(),
                );
                Vec::new()
            }
        }
    }

    fn waiting(&self, table: &str) -> bool {
        let failure = self.failures.get(table);
        failure.is_some_and(|failure| Instant::now() < failure.until)
    }

    fn failed(&mut self, table: String, what: &str, error: &str) {
        let delay = self.failures.get(&table).map_or(self.pause, |failure| {
            failure.delay.saturating_mul(2).min(LONGEST_RETRY)
        });
        let seconds = delay.as_secs_f64();
        self.log.warning(&format!(
            "Could not {what}, trying again in {seconds} s: {error}"
        ));
        let until = Instant::now() + delay;
        self.failures.insert(table, Failure { until, delay });
    }
}
