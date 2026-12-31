//! Owning a Database on S3, and publishing what its owner changed.
//!
//! The owner replaces the Root Object only if it is still the one that it wrote last. Whoever
//! takes the Database over replaces it too, and from then on every write of the old owner fails.
//! No clock is trusted for that. The lease only says when another process may take over: once it
//! has watched the Root Object for that long without a change.
//!
//! When all state is on S3, the System Tables are kept in memory and every write of the Root
//! Object holds all of them. What this process publishes therefore only ever grows, so a write
//! whose answer was lost is made good by the next one, whether it took effect or not.

use std::fmt;
use std::fs::File;
use std::io::Read as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use indexmap::IndexMap;

use crate::core::hooks::{Hooks, Step};
use crate::core::remote::bucket::{Bucket, Refused};
use crate::core::remote::root::{Mode, Owner, Root, Segment, State, StoredFile};
use crate::error::{Error, Result};

/// Once the Root Object holds this many bytes of records, they move to segments.
const TAIL_BYTES: usize = 64 * 1024;
/// A file with fewer bytes than this in the Root Object keeps them there.
const SEGMENT_BYTES: usize = 8 * 1024;
/// Segments are joined while the joined one is no bigger than this.
const JOINED_BYTES: usize = 8 * 1024 * 1024;
/// The wait before a write without an answer is tried again.
const RETRY: Duration = Duration::from_millis(200);

/// What a way to open a Database has to say about the Root Object.
pub(crate) trait Claimant {
    /// Fail if this configuration does not fit what is there, which is None in an empty prefix.
    fn check(&self, root: Option<&Found>) -> Result<()>;
    /// Get ready to write a Root Object with this `token`, and return the Database's ID.
    fn prepare(&mut self, root: Option<&Found>, token: &str) -> Result<String>;
    const MODE: Mode;
}

/// A Root Object as it was read.
pub(crate) struct Found {
    root: Root,
    tag: String,
}

impl Found {
    fn read(bucket: &Bucket) -> Result<Option<Self>> {
        let Some((data, tag)) = bucket.read_root(Root::NAME)? else {
            return Ok(None);
        };
        let root = Root::parse(bucket.url(), &data)?;
        Ok(Some(Self { root, tag }))
    }

    pub fn database(&self) -> &str {
        &self.root.database
    }

    pub fn epoch(&self) -> u64 {
        self.root.epoch
    }

    pub fn token(&self) -> &str {
        &self.root.owner.token
    }

    fn locked(&self, bucket: &Bucket) -> Error {
        let (url, name) = (bucket.url(), &self.root.owner.name);
        Error::locked(format!("{url} is already open in {name}"))
    }
}

/// Opens a Database whose state is all on S3.
pub(crate) struct FullClaim;

impl Claimant for FullClaim {
    const MODE: Mode = Mode::Full;

    fn check(&self, _root: Option<&Found>) -> Result<()> {
        Ok(())
    }

    fn prepare(&mut self, root: Option<&Found>, _token: &str) -> Result<String> {
        root.map_or_else(random_id, |found| Ok(found.root.database.clone()))
    }
}

/// 128 random bits.
pub(crate) fn random_id() -> Result<String> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// A System Table in memory.
#[derive(Default)]
struct Table {
    /// All of its complete lines.
    bytes: Vec<u8>,
    /// The objects that already hold the start of it.
    segments: Vec<Segment>,
    /// How much they hold.
    stored: usize,
}

impl Table {
    fn load(bucket: &Bucket, name: &str, file: &StoredFile) -> Result<Self> {
        let mut bytes = Vec::new();
        for segment in &file.segments {
            let damaged = |problem: &str| {
                let (url, key) = (bucket.url(), &segment.key);
                Error::corruption(format!("{url}/{key}: {problem} segment of {name}"))
            };
            let data = bucket
                .get(&segment.key)?
                .ok_or_else(|| damaged("missing"))?;
            if data.len() != segment.bytes || data.last() != Some(&b'\n') {
                return Err(damaged("damaged"));
            }
            bytes.extend(data);
        }
        let stored = bytes.len();
        bytes.extend(file.tail.as_bytes());
        Ok(Self {
            bytes,
            segments: file.segments.clone(),
            stored,
        })
    }

    fn tail(&self) -> &[u8] {
        &self.bytes[self.stored..]
    }

    fn to_stored(&self) -> StoredFile {
        StoredFile {
            segments: self.segments.clone(),
            tail: String::from_utf8_lossy(self.tail()).into_owned(),
        }
    }
}

/// The System Tables in memory.
#[derive(Default)]
struct Journal {
    tables: IndexMap<String, Table>,
    recovery: Vec<u8>,
    /// Segments that the System Tables no longer need, once that is published.
    obsolete: Vec<String>,
}

impl Journal {
    fn load(bucket: &Bucket, state: &State) -> Result<Self> {
        let tables = state
            .files
            .iter()
            .map(|(name, file)| Ok((name.clone(), Table::load(bucket, name, file)?)))
            .collect::<Result<_>>()?;
        Ok(Self {
            tables,
            recovery: state.recovery.clone().into_bytes(),
            obsolete: Vec::new(),
        })
    }

    fn to_state(&self) -> State {
        let files = self.tables.iter();
        State {
            files: files
                .map(|(name, table)| (name.clone(), table.to_stored()))
                .collect(),
            recovery: String::from_utf8_lossy(&self.recovery).into_owned(),
        }
    }

    /// Move records out of the Root Object if it holds many. A segment is joined with those
    /// before it that are not bigger, so that there are few and each byte is written few times.
    fn spill(&mut self, bucket: &Bucket, epoch: u64) -> Result<()> {
        let tails: usize = self.tables.values().map(|table| table.tail().len()).sum();
        if tails < TAIL_BYTES {
            return Ok(());
        }
        for (name, table) in &mut self.tables {
            if table.tail().len() < SEGMENT_BYTES {
                continue;
            }
            let end = table.bytes.len();
            let (mut start, mut kept) = (table.stored, table.segments.len());
            while let Some(last) = kept.checked_sub(1).map(|last| &table.segments[last]) {
                let bytes = end - start;
                if last.bytes > bytes || last.bytes + bytes > JOINED_BYTES {
                    break;
                }
                start -= last.bytes;
                kept -= 1;
            }
            // The epoch keeps it apart from what a process that lost the Database writes.
            let key = format!("_system/{name}/{start:012}-{end:012}-{epoch}");
            bucket.create(&key, table.bytes[start..end].to_vec())?;
            let joined = table.segments.drain(kept..).map(|segment| segment.key);
            self.obsolete.extend(joined);
            let bytes = end - start;
            table.segments.push(Segment { key, bytes });
            table.stored = end;
        }
        Ok(())
    }
}

struct Held {
    /// The Root Object as this process wrote it last, without its state.
    root: Root,
    tag: String,
    /// When the last write that succeeded was sent, by two clocks: the first one may stand still
    /// while the machine sleeps, and the second one may be set.
    confirmed: (Instant, SystemTime),
    /// None for a hybrid Database.
    journal: Option<Journal>,
    released: bool,
}

/// Told once that another process has the Database.
type LossListener = Box<dyn FnOnce(&str) + Send>;

#[derive(Default)]
struct Loss {
    message: OnceLock<String>,
    listener: Mutex<Option<LossListener>>,
}

/// The ownership of a Database on S3, renewed by a thread of its own until it is released or lost.
pub(crate) struct Ownership {
    bucket: Arc<Bucket>,
    epoch: u64,
    lease: Duration,
    held: Mutex<Held>,
    loss: Loss,
    stop: (Mutex<bool>, Condvar),
    renewing: Mutex<Option<JoinHandle<()>>>,
    closed: AtomicBool,
    hooks: Hooks,
}

impl fmt::Debug for Ownership {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Ownership({}, {})", self.bucket.url(), self.epoch)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic leaves what a crash would, which the next opening recovers from.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Ownership {
    /// Read the Root Object and fail if `claimant` cannot open what is there. Writes nothing.
    pub fn inspect<C: Claimant>(bucket: &Bucket, claimant: &C) -> Result<Option<Found>> {
        let mut found = Found::read(bucket)?;
        if found.is_none()
            && let Some(other) = bucket.names()?.first()
        {
            // It may have been created in between.
            found = Found::read(bucket)?;
            if found.is_none() {
                let (url, name) = (bucket.url(), Root::NAME);
                return Err(Error::validation(format!(
                    "{url} is not a Database, but not empty either: it has no {name}, and has \
                     {other}"
                )));
            }
        }
        if let Some(found) = &found {
            found.root.check_mode(bucket.url(), C::MODE)?;
        }
        claimant.check(found.as_ref())?;
        Ok(found)
    }

    /// Take the Database, or create it. Fails with `LOCKED` if another process has it. If that
    /// process seems to have crashed, this first waits for its lease to end.
    pub fn acquire<C: Claimant>(
        bucket: Arc<Bucket>,
        mut claimant: C,
        lease: Duration,
        hooks: Hooks,
    ) -> Result<Arc<Self>> {
        let found = Self::wait_for_lease(&bucket, &claimant)?;
        let token = random_id()?;
        let database = claimant.prepare(found.as_ref(), &token)?;
        let (epoch, sequence, state, tag) = match found {
            Some(Found { root, tag }) => (root.epoch, root.sequence, root.state, Some(tag)),
            None => {
                let state = (C::MODE == Mode::Full).then(State::default);
                (0, 0, state, None)
            }
        };
        let host = rustix::system::uname();
        let host = host.nodename().to_string_lossy();
        let root = Root {
            mode: C::MODE,
            database,
            epoch: epoch + 1,
            sequence: sequence + 1,
            owner: Owner {
                token,
                name: format!("process {} on {host}", std::process::id()),
                lease,
                active: true,
            },
            state,
        };
        let confirmed = (Instant::now(), SystemTime::now());
        let tag = Self::claim(&bucket, &root, tag)?;
        // Only now can nobody delete the segments any more.
        let journal = match &root.state {
            None => None,
            Some(state) => match Journal::load(&bucket, state) {
                Ok(journal) => Some(journal),
                Err(error) => {
                    // Let the next one try at once.
                    let mut root = root;
                    root.sequence += 1;
                    root.owner.active = false;
                    let _ = bucket.write_root(Root::NAME, root.to_bytes(), Some(&tag));
                    return Err(error);
                }
            },
        };
        let ownership = Arc::new(Self {
            bucket,
            epoch: root.epoch,
            lease,
            held: Mutex::new(Held {
                root: Root {
                    state: None,
                    ..root
                },
                tag,
                confirmed,
                journal,
                released: false,
            }),
            loss: Loss::default(),
            stop: Default::default(),
            renewing: Mutex::default(),
            closed: AtomicBool::new(false),
            hooks,
        });
        let renewing = ownership.clone();
        let thread = thread::Builder::new()
            .name("s3-owner".into())
            .spawn(move || renewing.renew())?;
        *lock(&ownership.renewing) = Some(thread);
        Ok(ownership)
    }

    /// The Root Object once its owner, if it has one, has been silent for its lease.
    fn wait_for_lease<C: Claimant>(bucket: &Bucket, claimant: &C) -> Result<Option<Found>> {
        let mut found = Self::inspect(bucket, claimant)?;
        let Some(first) = found.as_ref().filter(|found| found.root.owner.active) else {
            return Ok(found);
        };
        let (tag, lease) = (first.tag.clone(), first.root.owner.lease);
        let started = Instant::now();
        let pause = (lease / 10).min(Duration::from_millis(500));
        loop {
            thread::sleep(pause);
            // Before the read, so that the owner had all of its lease.
            let waited = started.elapsed();
            found = Self::inspect(bucket, claimant)?;
            match &found {
                Some(now) if now.root.owner.active && now.tag != tag => {
                    return Err(now.locked(bucket));
                }
                Some(now) if now.root.owner.active && waited < lease => {}
                _ => return Ok(found),
            }
        }
    }

    /// Write the first Root Object of this owner over the one with `tag`, and return its ETag.
    fn claim(bucket: &Bucket, root: &Root, tag: Option<String>) -> Result<String> {
        let deadline = Instant::now() + root.owner.lease;
        loop {
            let problem = match bucket.write_root(Root::NAME, root.to_bytes(), tag.as_deref()) {
                Ok(tag) => return Ok(tag),
                Err(Refused::Conflict) => match Found::read(bucket)? {
                    // The answer to an earlier try was lost.
                    Some(now) if now.root.owner.token == root.owner.token => return Ok(now.tag),
                    Some(now) => return Err(now.locked(bucket)),
                    None => "another process is creating it".to_owned(),
                },
                Err(Refused::Denied(problem)) => return Err(Self::unwritten(bucket, &problem)),
                Err(Refused::Unknown(problem)) => problem,
            };
            if Instant::now() >= deadline {
                return Err(Self::unwritten(bucket, &problem));
            }
            thread::sleep(RETRY);
        }
    }

    fn unwritten(bucket: &Bucket, problem: &str) -> Error {
        let (url, name) = (bucket.url(), Root::NAME);
        Error::internal(format!("Could not write {url}/{name}: {problem}"))
    }

    pub fn bucket(&self) -> &Arc<Bucket> {
        &self.bucket
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Fail with `LOCKED` once this process is known to have lost the Database.
    pub fn check(&self) -> Result<()> {
        match self.loss.message.get() {
            Some(message) => Err(Error::locked(message)),
            None => Ok(()),
        }
    }

    /// Call `listener` when another process takes the Database over.
    pub fn when_lost(&self, listener: LossListener) {
        *lock(&self.loss.listener) = Some(listener);
        self.report_loss();
    }

    fn report_loss(&self) {
        if let Some(message) = self.loss.message.get()
            && let Some(listener) = lock(&self.loss.listener).take()
        {
            listener(message);
        }
    }

    fn lose(&self, now: Option<&Found>) -> Error {
        let url = self.bucket.url();
        let message = match now {
            Some(now) => format!(
                "{url} was taken over by {}, so this process no longer uses it",
                now.root.owner.name
            ),
            None => format!("{url}/{} is gone", Root::NAME),
        };
        let message = self.loss.message.get_or_init(|| message).clone();
        self.report_loss();
        Error::locked(message)
    }

    /// Commit everything changed so far, and prove that this process still owns the Database.
    pub fn publish(&self) -> Result<()> {
        self.hooks.hit(Step::Publishing)?;
        let mut held = lock(&self.held);
        let before = held.tag.clone();
        self.write(&mut held, true, self.lease)?;
        if let Err(error) = self.hooks.hit(Step::Published) {
            // As if the answer had been lost: the write is done and this process cannot tell.
            held.tag = before;
            return Err(error);
        }
        Ok(())
    }

    /// Prove that this process still owned the Database a moment ago. Another may take it only
    /// after watching it for a whole lease, so a recent write is proof enough.
    pub fn confirm(&self) -> Result<()> {
        let mut held = lock(&self.held);
        self.check()?;
        if Self::age(&held) < self.lease / 2 {
            return Ok(());
        }
        self.write(&mut held, true, self.lease)
    }

    fn age(held: &Held) -> Duration {
        let (monotonic, wall) = held.confirmed;
        let wall = wall.elapsed().unwrap_or(Duration::MAX);
        monotonic.elapsed().max(wall)
    }

    /// Replace the Root Object, trying again for up to `patience` while there is no answer.
    ///
    /// After an error it may still have been written, or not. Either is good, because the next
    /// write holds everything this one does.
    fn write(&self, held: &mut Held, active: bool, patience: Duration) -> Result<()> {
        self.check()?;
        if held.released {
            let message = format!("Database is closed: {}", self.bucket.url());
            return Err(Error::locked(message));
        }
        if let Some(journal) = &mut held.journal {
            journal.spill(&self.bucket, self.epoch)?;
        }
        let state = held.journal.as_ref().map(Journal::to_state);
        let deadline = Instant::now() + patience;
        loop {
            held.root.sequence += 1;
            let mut root = held.root.clone();
            root.owner.active = active;
            root.state.clone_from(&state);
            let sent = (Instant::now(), SystemTime::now());
            let written = self
                .bucket
                .write_root(Root::NAME, root.to_bytes(), Some(&held.tag));
            let problem = match written {
                Ok(tag) => {
                    held.tag = tag;
                    held.confirmed = sent;
                    break;
                }
                Err(Refused::Conflict) => match Found::read(&self.bucket) {
                    // One of this process's own writes, whose answer was lost, took effect.
                    Ok(Some(now)) if now.root.owner.token == root.owner.token => {
                        held.tag = now.tag;
                        continue;
                    }
                    Ok(now) => return Err(self.lose(now.as_ref())),
                    Err(error) => error.message,
                },
                Err(Refused::Denied(problem)) => {
                    return Err(Self::unwritten(&self.bucket, &problem));
                }
                Err(Refused::Unknown(problem)) => problem,
            };
            if Instant::now() >= deadline {
                return Err(Self::unwritten(&self.bucket, &problem));
            }
            thread::sleep(RETRY);
        }
        if let Some(journal) = &mut held.journal {
            for key in std::mem::take(&mut journal.obsolete) {
                // What is left costs only space.
                let _ = self.bucket.delete(&key);
            }
        }
        Ok(())
    }

    /// Show others that this process is alive, and notice when it has lost the Database.
    fn renew(&self) {
        let interval = self.lease / 3;
        let (stop, changed) = &self.stop;
        loop {
            let stopped = lock(stop);
            let (stopped, _) = changed
                .wait_timeout_while(stopped, interval, |stopped| !*stopped)
                .unwrap_or_else(PoisonError::into_inner);
            if *stopped {
                return;
            }
            drop(stopped);
            let mut held = lock(&self.held);
            // An operation that failed is told of it. This one is tried again soon.
            let renewed = self.write(&mut held, true, Duration::ZERO);
            drop(held);
            if renewed.is_err() && self.check().is_err() {
                return;
            }
        }
    }

    pub(crate) fn stop_renewing(&self) {
        *lock(&self.stop.0) = true;
        self.stop.1.notify_all();
        if let Some(thread) = lock(&self.renewing).take() {
            // A thread that panicked has already ended.
            let _ = thread.join();
        }
    }

    /// Publish what is left and let others open the Database at once.
    pub fn release(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.stop_renewing();
        let mut held = lock(&self.held);
        // If this fails, the next process waits for the lease, as after a crash.
        let _ = self.write(&mut held, false, Duration::ZERO);
        held.released = true;
    }

    fn with_journal<T>(&self, action: impl FnOnce(&mut Journal) -> T) -> Result<T> {
        match &mut lock(&self.held).journal {
            Some(journal) => Ok(action(journal)),
            None => Err(Error::internal("A hybrid Database has its state on disk")),
        }
    }

    /// Add complete lines to a System Table, to be published later.
    pub fn append(&self, table: &str, lines: &[u8]) -> Result<()> {
        self.check()?;
        self.with_journal(|journal| {
            let table = journal.tables.entry(table.to_owned()).or_default();
            table.bytes.extend(lines);
        })
    }

    /// The bytes of a System Table from `offset` on. One that has none yet is empty.
    pub fn read(&self, table: &str, offset: u64) -> Result<Vec<u8>> {
        self.with_journal(|journal| {
            let table = journal.tables.get(table);
            let offset = usize::try_from(offset).unwrap_or(usize::MAX);
            let bytes = table.and_then(|table| table.bytes.get(offset..));
            bytes.unwrap_or_default().to_vec()
        })
    }

    pub fn length(&self, table: &str) -> Result<u64> {
        self.with_journal(|journal| {
            let table = journal.tables.get(table);
            table.map_or(0, |table| table.bytes.len() as u64)
        })
    }

    pub fn recovery(&self) -> Result<Vec<u8>> {
        self.with_journal(|journal| journal.recovery.clone())
    }

    /// Replace the recovery file, to be published later.
    pub fn set_recovery(&self, data: Vec<u8>) -> Result<()> {
        self.check()?;
        self.with_journal(|journal| journal.recovery = data)
    }
}
