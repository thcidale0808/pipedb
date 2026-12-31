//! A Server, its clients and the crashes that the Stream tests of every broker share.

use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::ops::Range;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use pipedb::error::Error;
use pipedb::pg::catalog::Session;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use pipedb::types::Value;

/// Longer than a killed member of a Kafka group takes to expire.
pub const DEADLINE: Duration = Duration::from_secs(60);

/// A name no other test or run uses, for what a test makes in a broker.
pub fn unique(name: &str) -> String {
    // Tests run at once, and the clock can read the same for two of them.
    static COUNT: AtomicUsize = AtomicUsize::new(0);
    let count = COUNT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    format!("{name}_{}_{count}", nanos.as_nanos())
}

pub fn until<T>(what: &str, mut ready: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(value) = ready() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Held while a process starts, which has the open files of this one for a moment, and with them
/// the lock of every open Database.
static STARTING: Mutex<()> = Mutex::new(());

pub fn spawn(command: &mut Command) -> Child {
    let _starting = STARTING.lock().unwrap_or_else(PoisonError::into_inner);
    command.spawn().unwrap()
}

/// Close a Database that is opened again, here or by another process, while other tests start
/// processes.
#[allow(dead_code)]
pub fn close(db: Database) {
    let _starting = STARTING.lock().unwrap_or_else(PoisonError::into_inner);
    drop(db);
}

/// `pipedb serve` on the Database in `dir`/data, killed when dropped.
pub struct Serving {
    child: Child,
    address: String,
    /// Where it accepts records, if it was started with `--ingest`.
    #[allow(dead_code)]
    pub api: Option<String>,
    log: Arc<Mutex<String>>,
}

impl Serving {
    pub fn start(dir: &Path) -> Self {
        Self::start_with(dir, &[])
    }

    /// [`Serving::start`] with more options.
    pub fn start_with(dir: &Path, options: &[&str]) -> Self {
        Self::launch(dir, options, &[])
    }

    /// [`Serving::start`] with more options and environment variables.
    pub fn launch(dir: &Path, options: &[&str], variables: &[(&str, &str)]) -> Self {
        Self::start_on(dir, &[&["data"], options].concat(), "data", variables)
    }

    /// `pipedb serve` with `args` in `dir`, which calls its Database `name`.
    pub fn start_on(dir: &Path, args: &[&str], name: &str, variables: &[(&str, &str)]) -> Self {
        let mut child = spawn(
            Command::new(env!("CARGO_BIN_EXE_pipedb"))
                .args(["serve", "--port", "0"])
                .args(args)
                .current_dir(dir)
                .envs(variables.iter().copied())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        );
        let log = Arc::new(Mutex::new(String::new()));
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let lines = log.clone();
        thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                let mut lines = lines.lock().unwrap();
                lines.push_str(&line);
                lines.push('\n');
            }
        });
        let mut banner = String::new();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        stdout.read_line(&mut banner).unwrap();
        let api = args.contains(&"--ingest").then(|| {
            let mut line = String::new();
            stdout.read_line(&mut line).unwrap();
            let address = line.strip_prefix("Accepting records on http://");
            let address = address.and_then(|rest| rest.split_whitespace().next());
            address
                .unwrap_or_else(|| panic!("{line:?} {}", log.lock().unwrap()))
                .to_owned()
        });
        let address = banner
            .strip_prefix(&format!("Serving {name} on "))
            .and_then(|rest| rest.strip_suffix(" (Ctrl-C stops)\n"))
            .unwrap_or_else(|| panic!("{banner:?} {}", log.lock().unwrap()))
            .to_string();
        Self {
            child,
            address,
            api,
            log,
        }
    }

    /// Stop as a crash does, without any chance to clean up.
    pub fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    /// Stop as Ctrl-C does, and return how long that took.
    #[allow(dead_code)]
    pub fn interrupt(mut self) -> Duration {
        let started = Instant::now();
        let id = self.child.id();
        let sent = spawn(Command::new("sh").args(["-c", &format!("kill -INT {id}")])).wait();
        assert!(sent.unwrap().success());
        let status = until("the Server to stop", || self.child.try_wait().unwrap());
        assert!(status.success(), "{status}");
        started.elapsed()
    }

    /// Send a signal, such as `SIGSTOP`.
    #[allow(dead_code)] // only the S3 tests use it
    pub fn signal(&self, signal: i32) {
        // SAFETY: it only sends a signal to a child that has not been waited for.
        let sent = unsafe { libc::kill(self.child.id() as i32, signal) };
        assert_eq!(sent, 0);
    }

    /// Wait for the process to end by itself, and return its exit code.
    #[allow(dead_code)] // only the S3 tests use it
    pub fn exit_code(&mut self) -> Option<i32> {
        self.child.wait().unwrap().code()
    }

    pub fn client(&self) -> Client {
        Client::connect(&self.address)
    }

    pub fn logged(&self, text: &str) -> bool {
        self.log.lock().unwrap().contains(text)
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            eprintln!("Server log:\n{}", self.log.lock().unwrap());
        }
    }
}

/// A client of the simple query protocol.
pub struct Client(TcpStream);

impl Client {
    fn connect(address: &str) -> Self {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(DEADLINE)).unwrap();
        let mut client = Self(stream);
        let parameters = b"user\0pipedb\0\0";
        let mut startup = (8 + parameters.len() as u32).to_be_bytes().to_vec();
        startup.extend(196_608_u32.to_be_bytes());
        startup.extend(parameters);
        client.0.write_all(&startup).unwrap();
        client.answer().unwrap().unwrap();
        client
    }

    /// The rows of one statement as text, or the message of its error.
    pub fn query(&mut self, sql: &str) -> Result<Vec<Vec<String>>, String> {
        self.try_query(sql).unwrap()
    }

    /// [`Client::query`], failing if the Server goes away.
    pub fn try_query(&mut self, sql: &str) -> io::Result<Result<Vec<Vec<String>>, String>> {
        let mut message = vec![b'Q'];
        message.extend((sql.len() as u32 + 5).to_be_bytes());
        message.extend(sql.as_bytes());
        message.push(0);
        self.0.write_all(&message)?;
        self.answer()
    }

    /// Read messages up to `ReadyForQuery`.
    fn answer(&mut self) -> io::Result<Result<Vec<Vec<String>>, String>> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let mut header = [0; 5];
            self.0.read_exact(&mut header)?;
            let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0; length - 4];
            self.0.read_exact(&mut body)?;
            match header[0] {
                b'D' => rows.push(Self::row(&body)),
                b'E' => error = Some(String::from_utf8_lossy(&body).into_owned()),
                b'Z' => return Ok(error.map_or(Ok(rows), Err)),
                _ => {}
            }
        }
    }

    fn row(body: &[u8]) -> Vec<String> {
        let mut at = 2;
        (0..u16::from_be_bytes([body[0], body[1]]))
            .map(|_| {
                let length = i32::from_be_bytes(body[at..at + 4].try_into().unwrap()) as usize;
                at += 4 + length;
                String::from_utf8(body[at - length..at].to_vec()).unwrap()
            })
            .collect()
    }

    /// How many times each ID is in `table`, checking that each row is whole.
    pub fn ids(&mut self, table: &str) -> BTreeMap<i64, usize> {
        let mut ids = BTreeMap::new();
        for row in self
            .query(&format!("SELECT id, value FROM {table}"))
            .unwrap()
        {
            assert_eq!(row[1], format!("v{}", row[0]));
            *ids.entry(row[0].parse().unwrap()).or_default() += 1;
        }
        ids
    }

    /// Wait until every ID of `ids` is in `table`.
    pub fn wait_for(&mut self, table: &str, ids: Range<i64>) -> BTreeMap<i64, usize> {
        until(&format!("rows {ids:?}"), || {
            let found = self.ids(table);
            ids.clone()
                .all(|id| found.contains_key(&id))
                .then_some(found)
        })
    }

    /// Create `table`, and the Stream into it that `create_stream` asks for.
    pub fn create(&mut self, table: &str, create_stream: &str) {
        self.query(&create_table(table)).unwrap();
        self.query(create_stream).unwrap();
    }
}

pub fn each_once(ids: Range<i64>) -> BTreeMap<i64, usize> {
    ids.map(|id| (id, 1)).collect()
}

fn create_table(table: &str) -> String {
    format!("CREATE TABLE {table} (id BIGINT, value TEXT) ORDER BY (id)")
}

/// Save the Table `events` and a Stream in a new data directory, without reading any record.
pub fn saved_stream(data: &Path, create_stream: &str) {
    let db = Database::open(data).unwrap();
    for sql in [&create_table("events"), create_stream] {
        db.execute(sql, &[], &Session::default()).unwrap();
    }
}

/// Run queries of Table `events` while `send` sends the records with the IDs below `total`.
pub fn rows_appear_while_queried(
    server: &Serving,
    total: i64,
    send: impl FnOnce() + Send + 'static,
) {
    let sending = thread::spawn(send);
    let partial = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let mut client = server.client();
            let partial = partial.clone();
            thread::spawn(move || {
                let mut seen = 0;
                until("every row", || {
                    let ids = client.ids("events");
                    assert!(ids.values().all(|count| *count == 1), "{ids:?}");
                    assert!(ids.len() >= seen, "rows disappeared");
                    seen = ids.len();
                    if seen > 0 && seen < total as usize {
                        partial.fetch_add(1, Ordering::SeqCst);
                    }
                    (seen == total as usize).then_some(())
                });
            })
        })
        .collect();
    sending.join().unwrap();
    for reader in readers {
        reader.join().unwrap();
    }
    assert!(
        partial.load(Ordering::SeqCst) > 0,
        "no query saw a part of the rows"
    );
    assert_eq!(server.client().ids("events"), each_once(0..total));
}

/// What `crash_child` reads: the hook step to abort at, and the data directory.
const CRASH_AT: &str = "PIPEDB_TEST_CRASH_AT";
const CRASH_DIR: &str = "PIPEDB_TEST_CRASH_DIR";

/// What the test called `crash_child` does, in a process that the crash tests start, so that the
/// abort takes no test with it.
pub fn crash_child_process() {
    let (Ok(at), Ok(dir)) = (std::env::var(CRASH_AT), std::env::var(CRASH_DIR)) else {
        return;
    };
    let hooks = Hooks::new(move |step| {
        if step.name() == at {
            std::process::abort();
        }
        Ok(())
    });
    let db = Arc::new(Database::open_with(Path::new(&dir), hooks).unwrap());
    let _streams = StreamRunner::start(db, Log::stderr(false)).unwrap();
    thread::sleep(DEADLINE);
    panic!("the Stream never reached the step to crash at");
}

/// Run the saved Streams of `data` until the process aborts at `step`, and return the rows.
pub fn crash_at(step: &str, data: &Path) -> BTreeMap<i64, usize> {
    let mut child = spawn(
        Command::new(std::env::current_exe().unwrap())
            .args(["crash_child", "--exact", "--ignored", "--nocapture"])
            .env(CRASH_AT, step)
            .env(CRASH_DIR, data),
    );
    let status = child.wait().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGABRT), "{status}");
    let db = Database::open(data).unwrap();
    let ids = table_ids(&db);
    close(db);
    ids
}

/// How many times each ID is in `events`.
pub fn table_ids(db: &Database) -> BTreeMap<i64, usize> {
    let mut ids = BTreeMap::new();
    for row in db.scan("events", None).unwrap() {
        let row = row.unwrap();
        let Value::Int(id) = row[0] else {
            panic!("{row:?}")
        };
        *ids.entry(id).or_default() += 1;
    }
    ids
}

/// Fail the first insert of the saved Stream of `data`, whose source has the records 0 to 199.
pub fn failed_insert_is_tried_again(data: &Path, produce: impl Fn(Range<i64>)) {
    // The steps of each insert and offset commit, in order. The first insert fails.
    let steps = Arc::new(Mutex::new(Vec::new()));
    let seen = steps.clone();
    let hooks = Hooks::new(move |step| {
        let name = step.name();
        if !["log.commit", "stream.commit", "stream.committed"].contains(&name) {
            return Ok(());
        }
        let mut seen = seen.lock().unwrap();
        if seen.is_empty() {
            seen.push("failed insert");
            return Err(Error::internal("the disk is full"));
        }
        seen.push(name);
        Ok(())
    });
    let db = Arc::new(Database::open_with(data, hooks).unwrap());
    let streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
    until("the rows and their offsets", || {
        let count = |name| steps.lock().unwrap().iter().filter(|s| **s == name).count();
        let committed = count("stream.committed");
        (table_ids(&db).len() == 200 && committed > 0 && committed == count("log.commit"))
            .then_some(())
    });
    assert_eq!(table_ids(&db), each_once(0..200));
    // No offsets were committed until the insert had worked.
    assert_eq!(
        steps.lock().unwrap()[..4],
        [
            "failed insert",
            "log.commit",
            "stream.commit",
            "stream.committed"
        ]
    );
    streams.shutdown();
    db.close();

    let db = Arc::new(Database::open(data).unwrap());
    let _streams = StreamRunner::start(db.clone(), Log::stderr(false)).unwrap();
    produce(200..300);
    // A record read twice would be in the Table by the time a later one is.
    until("the new rows", || {
        (table_ids(&db).len() == 300).then_some(())
    });
    produce(300..400);
    until("the last rows", || {
        (table_ids(&db).len() == 400).then_some(())
    });
    assert_eq!(table_ids(&db), each_once(0..400));
}
