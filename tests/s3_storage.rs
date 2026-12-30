//! Databases in every Storage Mode, against a store that speaks the S3 protocol.
//!
//! `tests/s3_check.sh` starts one and runs these tests. They never reach AWS.

#[allow(dead_code)]
mod stream_harness;

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use object_store::aws::AmazonS3Builder;
use object_store::path::Path as Key;
use object_store::{ObjectStore as _, ObjectStoreExt as _};
use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use pipedb::core::remote::{S3Options, Storage};
use pipedb::error::{Code, Error, Result};
use pipedb::pg::catalog::Session;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use pipedb::types::{Row, Value};
use stream_harness::{Serving, unique, until};

const REGION: &str = "us-east-1";
/// Short, so that taking over from a crashed process does not take long.
const LEASE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Mode {
    Local,
    Hybrid,
    S3,
}

const MODES: [Mode; 3] = [Mode::Local, Mode::Hybrid, Mode::S3];

fn variable(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("set {name}, as tests/s3_check.sh does"))
}

/// One Database: a directory for its data directory, and a prefix that nothing else uses.
struct Place {
    mode: Mode,
    host: tempfile::TempDir,
    options: S3Options,
}

impl Place {
    fn new(mode: Mode) -> Self {
        // Threads that start together can read the same time.
        static COUNT: AtomicI64 = AtomicI64::new(0);
        let count = COUNT.fetch_add(1, Ordering::SeqCst);
        Self {
            mode,
            host: tempfile::tempdir().unwrap(),
            options: S3Options {
                endpoint: Some(variable("PIPEDB_S3_ENDPOINT")),
                lease: LEASE,
                ..S3Options::new(
                    variable("PIPEDB_S3_BUCKET"),
                    REGION,
                    format!("tests/{}_{count}", unique("db")),
                )
            },
        }
    }

    fn data_dir(&self) -> PathBuf {
        self.host.path().join("data")
    }

    fn storage(&self) -> Storage {
        match self.mode {
            Mode::Local => Storage::Local(self.data_dir()),
            Mode::Hybrid => Storage::Hybrid(self.data_dir(), self.options.clone()),
            Mode::S3 => Storage::S3(self.options.clone()),
        }
    }

    fn open(&self) -> Database {
        self.open_with(Hooks::default())
    }

    fn open_with(&self, hooks: Hooks) -> Database {
        open_soon(&self.storage(), hooks)
    }

    /// The same Database for another host. That one has only what is on S3, and for a hybrid
    /// Database a copy of the data directory.
    fn on_a_fresh_host(&self) -> Self {
        let host = tempfile::tempdir().unwrap();
        if self.mode != Mode::S3 {
            copy_dir(&self.data_dir(), &host.path().join("data"));
        }
        Self {
            mode: self.mode,
            host,
            options: self.options.clone(),
        }
    }

    /// The arguments of `pipedb serve` for it, and what the Server calls it.
    fn serve_args(&self) -> (Vec<String>, String) {
        let mut args = Vec::new();
        let mut name = "data".to_owned();
        if self.mode != Mode::S3 {
            args.push(name.clone());
        }
        if self.mode != Mode::Local {
            let mode = if self.mode == Mode::S3 {
                "s3"
            } else {
                "hybrid"
            };
            for (option, value) in [
                ("--storage", mode),
                ("--s3-bucket", &self.options.bucket),
                ("--s3-region", REGION),
                ("--s3-prefix", &self.options.prefix),
                ("--s3-endpoint", self.options.endpoint.as_ref().unwrap()),
            ] {
                args.extend([option.to_owned(), value.to_owned()]);
            }
        }
        if self.mode == Mode::S3 {
            name = format!("s3://{}/{}", self.options.bucket, self.options.prefix);
        }
        (args, name)
    }

    fn serve(&self) -> Serving {
        let (args, name) = self.serve_args();
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        Serving::start_on(self.host.path(), &args, &name, &[])
    }

    /// What a second `pipedb serve` says, which must fail.
    fn refused(&self) -> String {
        let output = Command::new(env!("CARGO_BIN_EXE_pipedb"))
            .args(["serve", "--port", "0"])
            .args(self.serve_args().0)
            .current_dir(self.host.path())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        String::from_utf8(output.stderr).unwrap()
    }

    /// The files below the data directory, relative to it.
    fn local_files(&self) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, files: &mut Vec<String>) {
            for entry in fs::read_dir(dir).into_iter().flatten() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(root, &path, files);
                } else {
                    let path = path.strip_prefix(root).unwrap();
                    files.push(path.to_str().unwrap().to_owned());
                }
            }
        }
        let mut files = Vec::new();
        walk(&self.data_dir(), &self.data_dir(), &mut files);
        files.sort();
        files
    }

    /// The objects below the prefix, relative to it, with their ETags.
    fn objects(&self) -> BTreeMap<String, String> {
        let prefix = Key::parse(&self.options.prefix).unwrap();
        block_on(async {
            let mut objects = BTreeMap::new();
            let mut below = vec![prefix.clone()];
            while let Some(next) = below.pop() {
                let page = store().list_with_delimiter(Some(&next)).await.unwrap();
                below.extend(page.common_prefixes);
                for object in page.objects {
                    let key = object.location.to_string();
                    let key = key[prefix.as_ref().len() + 1..].to_owned();
                    objects.insert(key, object.e_tag.unwrap());
                }
            }
            objects
        })
    }

    fn key(&self, name: &str) -> Key {
        Key::parse(format!("{}/{name}", self.options.prefix)).unwrap()
    }
}

fn block_on<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(work)
}

fn store() -> object_store::aws::AmazonS3 {
    AmazonS3Builder::from_env()
        .with_bucket_name(variable("PIPEDB_S3_BUCKET"))
        .with_region(REGION)
        .with_endpoint(variable("PIPEDB_S3_ENDPOINT"))
        .with_allow_http(true)
        .build()
        .unwrap()
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Run `check` once for each case, all at the same time.
fn at_once<T: Copy + Send + std::fmt::Debug>(cases: &[T], check: impl Fn(T) + Sync) {
    thread::scope(|scope| {
        for &case in cases {
            let check = &check;
            thread::Builder::new()
                .name(format!("{case:?}"))
                .spawn_scoped(scope, move || check(case))
                .unwrap();
        }
    });
}

/// Open a Database that nothing uses any more. A process that another test is starting has a copy
/// of every open file until it runs its program, so a data directory can stay locked for a moment
/// after it was closed.
fn open_soon(storage: &Storage, hooks: Hooks) -> Database {
    until("the data directory", || {
        match Database::open_storage_with(storage, hooks.clone()) {
            Err(error)
                if error
                    .message
                    .starts_with("Data directory is already locked") =>
            {
                None
            }
            opened => Some(opened.unwrap()),
        }
    })
}

fn try_run(db: &Database, sql: &str) -> Result<Vec<Row>> {
    db.execute(sql, &[], &Session::default())?.collect()
}

fn run(db: &Database, sql: &str) -> Vec<Row> {
    try_run(db, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn create(db: &Database, table: &str) {
    run(
        db,
        &format!("CREATE TABLE {table} (id BIGINT, value TEXT) ORDER BY (id)"),
    );
}

fn insert_sql(table: &str, rows: &[(i64, &str)]) -> String {
    let rows: Vec<String> = rows
        .iter()
        .map(|(id, value)| format!("({id}, '{value}')"))
        .collect();
    format!("INSERT INTO {table} (id, value) VALUES {}", rows.join(", "))
}

fn insert(db: &Database, table: &str, rows: &[(i64, &str)]) {
    run(db, &insert_sql(table, rows));
}

fn rows(db: &Database, table: &str) -> Vec<(i64, String)> {
    run(db, &format!("SELECT * FROM {table}"))
        .into_iter()
        .map(|row| match &row[..] {
            [Value::Int(id), Value::Str(value)] => (*id, value.clone()),
            row => panic!("{row:?}"),
        })
        .collect()
}

fn owned(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
    rows.iter().map(|(id, v)| (*id, (*v).to_owned())).collect()
}

fn merge_all(db: &Database, table: &str) -> Result<Option<u64>> {
    db.merge(table, |parts| Some(0..parts.len()))
}

// ---------------------------------------------------------------------------------------------
// Configuration

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_configuration_that_does_not_fit_is_refused_before_any_write() {
    at_once(&MODES, |is| {
        let place = Place::new(is);
        let db = place.open();
        create(&db, "t");
        insert(&db, "t", &[(1, "a")]);
        drop(db);
        let before = (place.local_files(), place.objects());

        let elsewhere = Place::new(is).options;
        let (data, options) = (place.data_dir(), place.options.clone());
        let other_prefix = S3Options {
            prefix: elsewhere.prefix.clone(),
            ..options.clone()
        };
        let fresh = place.host.path().join("fresh");
        let refused = match is {
            Mode::Local => vec![Storage::Hybrid(data, options)],
            Mode::Hybrid => vec![
                Storage::Local(data.clone()),
                Storage::S3(options.clone()),
                Storage::Hybrid(data.clone(), other_prefix),
                Storage::Hybrid(
                    data.clone(),
                    S3Options {
                        bucket: "another-bucket".into(),
                        ..options.clone()
                    },
                ),
                Storage::Hybrid(
                    data,
                    S3Options {
                        region: "eu-west-1".into(),
                        ..options.clone()
                    },
                ),
                Storage::Hybrid(fresh.clone(), options),
            ],
            Mode::S3 => vec![Storage::Hybrid(fresh.clone(), options)],
        };
        for storage in refused {
            let error = Database::open_storage(&storage).err().unwrap();
            assert_eq!(error.code, Code::ValueInvalid, "{is:?} {storage:?} {error}");
        }
        assert_eq!((place.local_files(), place.objects()), before, "{is:?}");
        assert!(!fresh.exists(), "{is:?}");
        let nothing = Place {
            mode: Mode::S3,
            host: tempfile::tempdir().unwrap(),
            options: elsewhere,
        };
        assert!(nothing.objects().is_empty(), "{is:?}");
        assert_eq!(rows(&place.open(), "t"), owned(&[(1, "a")]));
    });
}

/// S3 answers 403 for a missing object if the policy only allows listing one prefix.
#[test]
#[ignore = "needs credentials in the environment: tests/s3_check.sh"]
fn a_policy_for_one_prefix_is_enough_to_create_a_database() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (sender, asked) = std::sync::mpsc::channel();
    thread::spawn(move || {
        for mut client in listener.incoming().map_while(std::io::Result::ok) {
            let mut head = String::new();
            let mut reader = BufReader::new(client.try_clone().unwrap());
            while !head.ends_with("\r\n\r\n") && reader.read_line(&mut head).unwrap() > 0 {}
            let request = head.lines().next().unwrap_or_default().to_owned();
            let (status, body) = if request.contains("list-type=2") {
                let empty = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
                ("200 OK", empty)
            } else {
                ("403 Forbidden", "<Error><Code>AccessDenied</Code></Error>")
            };
            sender.send(request).unwrap();
            let length = body.len();
            let answer = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n{body}"
            );
            let _ = client.write_all(answer.as_bytes());
        }
    });
    let options = S3Options {
        endpoint: Some(endpoint),
        ..S3Options::new("my-bucket", REGION, "a/db")
    };
    let error = Database::open_storage(&Storage::S3(options)).err().unwrap();
    // It went on to create the Root Object, which this store does not allow either.
    assert!(
        error.message.starts_with("Could not write s3://"),
        "{error}"
    );
    let writes = asked
        .try_iter()
        .filter(|request| request.starts_with("PUT "));
    assert_eq!(writes.count(), 1);
}

// ---------------------------------------------------------------------------------------------
// Rows and where they are

/// The same statements in each mode, over Parts whose Sort Keys repeat.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn sql_gives_the_same_rows_in_the_same_order_in_every_mode() {
    let queries = [
        "SELECT * FROM t",
        "SELECT value FROM t WHERE id >= 2",
        "SELECT value, id FROM t WHERE value <> 'b1' ORDER BY value DESC LIMIT 7",
        "SELECT id FROM empty",
        "EXPLAIN SELECT value FROM t WHERE id = 3",
    ];
    let answers = Mutex::new(Vec::new());
    at_once(&MODES, |mode| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        create(&db, "empty");
        for part in 0..6 {
            let names: Vec<String> = (0..5).map(|row| format!("p{part}r{row}")).collect();
            let rows: Vec<(i64, &str)> = (0..5)
                .map(|row| ((row * 3 + part) % 4, names[row as usize].as_str()))
                .collect();
            insert(&db, "t", &rows);
        }
        insert(&db, "t", &[(3, "b1"), (3, "é🙂")]);
        let ask = |db: &Database| -> Vec<Vec<Row>> {
            queries.iter().map(|query| run(db, query)).collect()
        };
        let before = ask(&db);
        // With its keys in the order they were inserted, before and after a restart.
        drop(db);
        let place = place.on_a_fresh_host();
        let db = place.open();
        assert_eq!(ask(&db), before, "{mode:?}");
        answers.lock().unwrap().push(before);
        drop(db);
    });
    let answers = answers.into_inner().unwrap();
    assert_eq!(answers.len(), 3);
    assert_eq!(answers[0][0].len(), 32);
    assert!(answers.iter().all(|answer| *answer == answers[0]));
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn data_is_only_where_its_mode_says() {
    at_once(&MODES, |mode| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        create(&db, "u");
        insert(&db, "t", &[(1, "a")]);
        run(&db, "CREATE STREAM s INTO u FROM t");
        drop(db);
        let system = [
            "_system/catalog.jsonl",
            "_system/log.jsonl",
            "_system/parts.jsonl",
            "_system/recovery.json",
            "_system/streams.jsonl",
        ];
        let expected: Vec<&str> = match mode {
            Mode::Local => ["LOCK"]
                .into_iter()
                .chain(system)
                .chain([
                    "tables/t/parts/000000000001/id.col",
                    "tables/t/parts/000000000001/value.col",
                ])
                .collect(),
            Mode::Hybrid => {
                let mut files = vec!["LOCK"];
                files.extend(system);
                files.insert(5, "_system/storage.json");
                files
            }
            Mode::S3 => Vec::new(),
        };
        assert_eq!(place.local_files(), expected, "{mode:?}");
        let objects: Vec<String> = place.objects().into_keys().collect();
        let expected: &[&str] = match mode {
            Mode::Local => &[],
            _ => &[
                "pipedb.json",
                "tables/t/parts/000000000001-1/id.col",
                "tables/t/parts/000000000001-1/value.col",
            ],
        };
        assert_eq!(objects, expected, "{mode:?}");
        if mode == Mode::S3 {
            assert!(!place.data_dir().exists());
        }
    });
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn missing_and_damaged_objects_are_errors() {
    at_once(&[Mode::Hybrid, Mode::S3], |mode| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        insert(&db, "t", &[(1, "a")]);
        insert(&db, "t", &[(2, "b")]);
        let first = place.key("tables/t/parts/000000000001-1/value.col");
        block_on(store().put(&first, "damaged".into())).unwrap();
        let error = try_run(&db, "SELECT * FROM t").unwrap_err();
        assert_eq!(error.code, Code::DataCorrupt, "{mode:?} {error}");
        block_on(store().delete(&first)).unwrap();
        let error = try_run(&db, "SELECT * FROM t").unwrap_err();
        assert_eq!(error.code, Code::DataCorrupt, "{mode:?} {error}");
        assert!(error.message.contains(first.as_ref()), "{error}");
        // A merge does not lose the rows by leaving them out.
        assert_eq!(merge_all(&db, "t").unwrap_err().code, Code::DataCorrupt);
        // What does not need it can still be read.
        assert_eq!(run(&db, "SELECT id FROM t").len(), 2);
        drop(db);
        if mode == Mode::S3 {
            block_on(store().put(&place.key("pipedb.json"), "{}".into())).unwrap();
            let error = Database::open_storage(&place.storage()).err().unwrap();
            assert_eq!(error.code, Code::DataCorrupt, "{error}");
        }
    });
}

/// Enough Operations for the System Tables not to fit in the Root Object.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_long_history_is_recovered() {
    let place = Place::new(Mode::S3);
    let db = place.open();
    create(&db, "t");
    for id in 0..250 {
        insert(&db, "t", &[(id, "v")]);
    }
    let segments = place.objects();
    let segments = segments.keys().filter(|key| key.starts_with("_system/"));
    assert!(segments.count() >= 2);
    drop(db);
    let place = place.on_a_fresh_host();
    let ids: Vec<i64> = rows(&place.open(), "t").iter().map(|row| row.0).collect();
    assert_eq!(ids, (0..250).collect::<Vec<_>>());
}

// ---------------------------------------------------------------------------------------------
// Failures without a crash

/// Passes connections on to the store, until told to cut them or to swallow answers.
struct Proxy {
    address: SocketAddr,
    cut: Arc<AtomicBool>,
    /// Whether to swallow the answer to the next write of the Root Object.
    swallow: Arc<AtomicBool>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy = Self {
            address: listener.local_addr().unwrap(),
            cut: Arc::default(),
            swallow: Arc::default(),
        };
        let endpoint = variable("PIPEDB_S3_ENDPOINT");
        let upstream = endpoint.strip_prefix("http://").unwrap().to_owned();
        let (cut, swallow) = (proxy.cut.clone(), proxy.swallow.clone());
        thread::spawn(move || {
            for client in listener.incoming().map_while(std::io::Result::ok) {
                if cut.load(Ordering::SeqCst) {
                    continue;
                }
                let server = TcpStream::connect(&upstream).unwrap();
                Self::pass(client, server, cut.clone(), swallow.clone());
            }
        });
        proxy
    }

    fn pass(client: TcpStream, server: TcpStream, cut: Arc<AtomicBool>, swallow: Arc<AtomicBool>) {
        let swallowing = Arc::new(AtomicBool::new(false));
        let (mut from, mut to) = (client.try_clone().unwrap(), server.try_clone().unwrap());
        let (closed, muted) = (cut.clone(), swallowing.clone());
        thread::spawn(move || {
            let mut data = vec![0; 1 << 16];
            while let Ok(size @ 1..) = from.read(&mut data) {
                let head = String::from_utf8_lossy(&data[..size.min(300)]).into_owned();
                let root = head.starts_with("PUT ") && head.contains("/pipedb.json ");
                if root && swallow.swap(false, Ordering::SeqCst) {
                    muted.store(true, Ordering::SeqCst);
                }
                if closed.load(Ordering::SeqCst) || to.write_all(&data[..size]).is_err() {
                    break;
                }
            }
            let _ = to.shutdown(Shutdown::Both);
            let _ = from.shutdown(Shutdown::Both);
        });
        let (mut from, mut to) = (server, client);
        thread::spawn(move || {
            let mut data = vec![0; 1 << 16];
            while let Ok(size @ 1..) = from.read(&mut data) {
                let stop = cut.load(Ordering::SeqCst) || swallowing.load(Ordering::SeqCst);
                if stop || to.write_all(&data[..size]).is_err() {
                    break;
                }
            }
            let _ = to.shutdown(Shutdown::Both);
            let _ = from.shutdown(Shutdown::Both);
        });
    }

    fn through(&self, place: &mut Place) {
        place.options.endpoint = Some(format!("http://{}", self.address));
    }
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_store_that_goes_away_fails_statements_and_loses_nothing() {
    at_once(&[Mode::Hybrid, Mode::S3], |mode| {
        let proxy = Proxy::start();
        let mut place = Place::new(mode);
        proxy.through(&mut place);
        let db = place.open();
        create(&db, "t");
        insert(&db, "t", &[(1, "a")]);
        proxy.cut.store(true, Ordering::SeqCst);
        let error = try_run(&db, "SELECT * FROM t").unwrap_err();
        assert_eq!(error.code, Code::Internal, "{mode:?} {error}");
        assert!(error.message.contains("Could not read s3://"), "{error}");
        try_run(&db, &insert_sql("t", &[(2, "b")])).unwrap_err();
        proxy.cut.store(false, Ordering::SeqCst);
        assert_eq!(rows(&db, "t"), owned(&[(1, "a")]), "{mode:?}");
        insert(&db, "t", &[(3, "c")]);
        drop(db);
        let place = place.on_a_fresh_host();
        assert_eq!(rows(&place.open(), "t"), owned(&[(1, "a"), (3, "c")]));
    });
}

/// The store does what it was asked, and the answer never arrives.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_commit_whose_answer_is_lost_counts_once() {
    at_once(&[Mode::Hybrid, Mode::S3], |mode| {
        let proxy = Proxy::start();
        let mut place = Place::new(mode);
        proxy.through(&mut place);
        let db = place.open();
        create(&db, "t");
        for id in 0..4 {
            proxy.swallow.store(true, Ordering::SeqCst);
            insert(&db, "t", &[(id, "a")]);
            assert!(!proxy.swallow.load(Ordering::SeqCst));
        }
        let expected = owned(&[(0, "a"), (1, "a"), (2, "a"), (3, "a")]);
        assert_eq!(rows(&db, "t"), expected, "{mode:?}");
        drop(db);
        let place = place.on_a_fresh_host();
        assert_eq!(rows(&place.open(), "t"), expected, "{mode:?}");
    });
}

/// A hook that fails or aborts the first time a step is reached after it is armed.
fn at_step(step: &str, abort: bool) -> (Hooks, Arc<AtomicBool>) {
    let armed = Arc::new(AtomicBool::new(false));
    let (step, active) = (step.to_owned(), armed.clone());
    let hooks = Hooks::new(move |at| {
        if at.name() == step && active.swap(false, Ordering::SeqCst) {
            if abort {
                std::process::abort();
            }
            return Err(Error::internal("interrupted"));
        }
        Ok(())
    });
    (hooks, armed)
}

/// The steps of an insert, and the modes that take them.
fn insert_steps() -> Vec<(Mode, &'static str)> {
    let mut cases = Vec::new();
    for mode in MODES {
        for step in [
            "log.start",
            "write_column",
            "Part.write",
            "parts.set_active",
            "log.commit",
            "s3.publish",
            "s3.published",
            "recovery.clear",
        ] {
            if mode != Mode::Local || !step.starts_with("s3.") {
                cases.push((mode, step));
            }
        }
    }
    cases
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_failed_insert_shows_nowhere_and_can_be_tried_again() {
    at_once(&insert_steps(), |(mode, step)| {
        if step == "recovery.clear" {
            // The commit is durable by then, and what fails after it is made good later.
            return;
        }
        let place = Place::new(mode);
        let (hooks, armed) = at_step(step, false);
        let db = place.open_with(hooks);
        create(&db, "t");
        create(&db, "copied");
        run(&db, "CREATE STREAM s INTO copied FROM t");
        insert(&db, "t", &[(1, "a")]);
        let before = place.objects();
        armed.store(true, Ordering::SeqCst);
        try_run(&db, &insert_sql("t", &[(2, "b")])).unwrap_err();
        assert!(!armed.load(Ordering::SeqCst), "{mode:?} {step}");
        assert_eq!(rows(&db, "t"), owned(&[(1, "a")]), "{mode:?} {step}");
        insert(&db, "t", &[(2, "b")]);
        let expected = owned(&[(1, "a"), (2, "b")]);
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        // No Part was written over.
        let after = place.objects();
        for (key, tag) in before.iter().filter(|(key, _)| *key != "pipedb.json") {
            assert_eq!(after.get(key), Some(tag), "{mode:?} {step} {key}");
        }
        // Nor does the Stream take the failed insert for a row to copy.
        let db = Arc::new(db);
        let streams = StreamRunner::start(db.clone(), Log::new(false, |_| ())).unwrap();
        until("the copies", || {
            (rows(&db, "copied").len() >= 2).then_some(())
        });
        streams.shutdown();
        drop(streams);
        db.close();
        let place = place.on_a_fresh_host();
        let db = place.open();
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        assert_eq!(rows(&db, "copied"), expected, "{mode:?} {step}");
    });
}

/// Whether the commit was done and its answer lost, or it was not done at all.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_failed_create_stream_leaves_no_stream_and_can_be_tried_again() {
    let mut cases = Vec::new();
    for mode in [Mode::Hybrid, Mode::S3] {
        for step in ["s3.publish", "s3.published"] {
            for retry in ["CREATE STREAM", "CREATE STREAM IF NOT EXISTS"] {
                cases.push((mode, step, retry));
            }
        }
    }
    at_once(&cases, |(mode, step, retry)| {
        let place = Place::new(mode);
        let (hooks, armed) = at_step(step, false);
        let db = Arc::new(place.open_with(hooks));
        for table in ["t", "copied", "u"] {
            create(&db, table);
        }
        let streams = StreamRunner::start(db.clone(), Log::new(false, |_| ())).unwrap();
        armed.store(true, Ordering::SeqCst);
        try_run(&db, "CREATE STREAM s INTO copied FROM t").unwrap_err();
        assert!(!armed.load(Ordering::SeqCst));
        assert!(db.streams().unwrap().is_empty(), "{mode:?} {step}");
        insert(&db, "t", &[(1, "before")]);
        run(&db, &format!("{retry} s INTO copied FROM t"));
        insert(&db, "t", &[(2, "after")]);
        let copied = || (!rows(&db, "copied").is_empty()).then_some(());
        until("the copy", copied);
        // One that is not tried again does not come back.
        armed.store(true, Ordering::SeqCst);
        try_run(&db, "CREATE STREAM other INTO u FROM t").unwrap_err();
        streams.shutdown();
        db.close();
        let place = place.on_a_fresh_host();
        let db = place.open();
        let names: Vec<_> = db.streams().unwrap().into_iter().map(|s| s.name).collect();
        assert_eq!(names, ["s"], "{mode:?} {step} {retry}");
        assert_eq!(rows(&db, "copied"), owned(&[(2, "after")]));
    });
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_merge_whose_commit_fails_loses_no_rows() {
    let cases = [Mode::Hybrid, Mode::S3].map(|m| ["s3.publish", "s3.published"].map(|s| (m, s)));
    at_once(cases.as_flattened(), |(mode, step)| {
        let place = Place::new(mode);
        let (hooks, armed) = at_step(step, false);
        let db = place.open_with(hooks);
        create(&db, "t");
        for part in ["a", "b", "c"] {
            insert(&db, "t", &[(2, part), (1, part)]);
        }
        let mut expected = rows(&db, "t");
        armed.store(true, Ordering::SeqCst);
        merge_all(&db, "t").unwrap_err();
        assert!(!armed.load(Ordering::SeqCst));
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        insert(&db, "t", &[(3, "d")]);
        expected.push((3, "d".into()));
        merge_all(&db, "t").unwrap().unwrap();
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        drop(db);
        let place = place.on_a_fresh_host();
        let db = place.open();
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
    });
}

// ---------------------------------------------------------------------------------------------
// Crashes

const CHILD: &str = "PIPEDB_TEST_CHILD";

/// What a child process is told: the mode, the host's directory, the prefix, what to do, and the
/// step to abort at.
fn child(place: &Place, action: &str, step: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().unwrap());
    let host = place.host.path().to_str().unwrap();
    let mode = format!("{:?}", place.mode);
    let told = [&mode, host, &place.options.prefix, action, step].join("\n");
    command
        .args(["child_process", "--exact", "--ignored", "--nocapture"])
        .env(CHILD, told);
    command
}

/// The process that the tests below start.
#[test]
#[ignore = "a part of other tests, which start it"]
fn child_process() {
    let Ok(told) = std::env::var(CHILD) else {
        return;
    };
    let told: Vec<&str> = told.split('\n').collect();
    let [mode, host, prefix, action, step] = told[..] else {
        panic!("{told:?}")
    };
    let mode = MODES.into_iter().find(|m| format!("{m:?}") == mode);
    let template = Place::new(mode.unwrap());
    let options = S3Options {
        prefix: prefix.into(),
        ..template.options.clone()
    };
    let data_dir = Path::new(host).join("data");
    let storage = match template.mode {
        Mode::Local => Storage::Local(data_dir),
        Mode::Hybrid => Storage::Hybrid(data_dir, options),
        Mode::S3 => Storage::S3(options),
    };
    let (hooks, armed) = at_step(step, true);
    let db = Arc::new(open_soon(&storage, hooks));
    armed.store(true, Ordering::SeqCst);
    match action {
        "insert" => insert(&db, "t", &[(5, "new"), (0, "new")]),
        "merge" => drop(merge_all(&db, "t").unwrap()),
        "stream" => {
            let _streams = StreamRunner::start(db, Log::stderr(false)).unwrap();
            thread::sleep(Duration::from_secs(60));
        }
        "write" => {
            // Until it fails, which it says at the end.
            let _streams = StreamRunner::start(db.clone(), Log::new(false, |_| ())).unwrap();
            for id in 0.. {
                match try_run(&db, &insert_sql("t", &[(id, "old")])) {
                    Ok(_) => println!("\ninserted {id}"),
                    Err(error) => {
                        println!("\nfailed {}", error.code.as_str());
                        break;
                    }
                }
            }
            return;
        }
        other => panic!("{other}"),
    }
    panic!("{step} was never reached");
}

fn crash(place: &Place, action: &str, step: &str) {
    let output = child(place, action, step).output().unwrap();
    let aborted = output.status.signal() == Some(libc::SIGABRT);
    assert!(aborted, "{:?} {step} {output:?}", place.mode);
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_crash_during_an_insert_leaves_all_of_it_or_nothing() {
    at_once(&insert_steps(), |(mode, step)| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        insert(&db, "t", &[(1, "a"), (5, "a")]);
        drop(db);
        let before = place.objects();
        crash(&place, "insert", step);

        // In a hybrid Database the write to S3 only proves who owns it.
        let committed = step == "recovery.clear" || (step == "s3.published" && mode == Mode::S3);
        let mut expected = owned(&[(1, "a"), (5, "a")]);
        if committed {
            expected = owned(&[(0, "new"), (1, "a"), (5, "a"), (5, "new")]);
        }
        let place = place.on_a_fresh_host();
        let db = place.open();
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        insert(&db, "t", &[(9, "after")]);
        expected.push((9, "after".into()));
        drop(db);
        let db = place.open();
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        let after = place.objects();
        for (key, tag) in before.iter().filter(|(key, _)| *key != "pipedb.json") {
            assert_eq!(after.get(key), Some(tag), "{mode:?} {step} {key}");
        }
    });
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_crash_during_a_merge_keeps_the_rows_and_their_order() {
    let mut cases = Vec::new();
    for mode in MODES {
        for (step, merged) in [
            ("write_column", false),
            ("Part.write", false),
            ("s3.publish", false),
            ("s3.published", mode == Mode::S3),
            ("parts.replace", true),
            ("log.commit", true),
        ] {
            if mode != Mode::Local || !step.starts_with("s3.") {
                cases.push((mode, step, merged));
            }
        }
    }
    at_once(&cases, |(mode, step, merged)| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        for part in ["a", "b", "c"] {
            insert(&db, "t", &[(2, part), (1, part), (2, part)]);
        }
        let expected = rows(&db, "t");
        drop(db);
        crash(&place, "merge", step);
        let place = place.on_a_fresh_host();
        let db = place.open();
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        let parts = || db.with_catalog(|catalog| catalog.active_parts("t"));
        let count = if merged { 1 } else { 3 };
        assert_eq!(parts().unwrap().len(), count, "{mode:?} {step}");
        if !merged {
            merge_all(&db, "t").unwrap().unwrap();
        }
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        assert_eq!(parts().unwrap().len(), 1, "{mode:?} {step}");
    });
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_merge_does_not_disturb_a_query_that_has_started() {
    at_once(&MODES, |mode| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        for part in 0..5 {
            insert(&db, "t", &[(part, "x"), (3, "y"), (part + 10, "z")]);
        }
        let expected = rows(&db, "t");
        // One has read a part of its rows, and the other none.
        let select = || db.execute("SELECT * FROM t", &[], &Session::default());
        let (mut begun, unread) = (select().unwrap(), select().unwrap());
        let first = begun.next().unwrap().unwrap();
        merge_all(&db, "t").unwrap().unwrap();
        insert(&db, "t", &[(4, "later")]);
        let begun: Vec<Row> = [Ok(first)]
            .into_iter()
            .chain(begun)
            .collect::<Result<_>>()
            .unwrap();
        let unread: Vec<Row> = unread.collect::<Result<_>>().unwrap();
        assert_eq!(begun, unread, "{mode:?}");
        assert_eq!(begun.len(), expected.len(), "{mode:?}");
        let now = rows(&db, "t");
        let without: Vec<_> = now.iter().filter(|row| row.1 != "later").cloned().collect();
        assert_eq!(without, expected, "{mode:?}");
        assert_eq!(now.len(), expected.len() + 1);
    });
}

/// A Stream's progress is recovered with the rows it copied, on a host that has nothing else.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_stream_goes_on_exactly_where_a_crash_left_it() {
    let mut cases = Vec::new();
    for mode in MODES {
        for step in [
            "stream.copy",
            "Part.write",
            "log.commit",
            "s3.publish",
            "s3.published",
            "recovery.clear",
            "stream.copied",
        ] {
            if mode != Mode::Local || !step.starts_with("s3.") {
                cases.push((mode, step));
            }
        }
    }
    at_once(&cases, |(mode, step)| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        create(&db, "copied");
        insert(&db, "t", &[(1, "before")]);
        run(&db, "CREATE STREAM s INTO copied FROM t");
        insert(&db, "t", &[(2, "b"), (2, "b")]);
        insert(&db, "t", &[(3, "c")]);
        drop(db);
        crash(&place, "stream", step);

        let place = place.on_a_fresh_host();
        let db = Arc::new(place.open());
        assert_eq!(db.streams().unwrap().len(), 1);
        let _streams = StreamRunner::start(db.clone(), Log::new(false, |_| ())).unwrap();
        insert(&db, "t", &[(4, "d")]);
        until("the last row", || {
            rows(&db, "copied")
                .iter()
                .any(|row| row.0 == 4)
                .then_some(())
        });
        let expected = owned(&[(2, "b"), (2, "b"), (3, "c"), (4, "d")]);
        assert_eq!(rows(&db, "copied"), expected, "{mode:?} {step}");
    });
}

/// What was sent over HTTP is staged, checked and retired in several commits.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_crash_settles_each_staged_record_once() {
    let mut cases = Vec::new();
    for mode in MODES {
        for step in [
            "stream.copy",
            "log.commit",
            "s3.publish",
            "s3.published",
            "recovery.clear",
            "parts.retire",
            "parts.retired",
        ] {
            if mode != Mode::Local || !step.starts_with("s3.") {
                cases.push((mode, step));
            }
        }
    }
    at_once(&cases, |(mode, step)| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        let staging = db.ensure_ingestion("in", "t").unwrap();
        for id in ["1", "\"no\"", "1", "2"] {
            let record = format!(r#"{{"id": {id}, "value": "v"}}"#);
            db.stage(&staging, record).unwrap();
        }
        drop(db);
        crash(&place, "stream", step);

        let place = place.on_a_fresh_host();
        let db = Arc::new(place.open());
        let count = |db: &Database, table: &str| run(db, &format!("SELECT * FROM {table}")).len();
        let streams = StreamRunner::start(db.clone(), Log::new(false, |_| ())).unwrap();
        until("the staged records", || {
            (count(&db, staging.staged()) == 0).then_some(())
        });
        streams.shutdown();
        db.close();
        let place = place.on_a_fresh_host();
        let db = place.open();
        let expected = owned(&[(1, "v"), (1, "v"), (2, "v")]);
        assert_eq!(rows(&db, "t"), expected, "{mode:?} {step}");
        assert_eq!(count(&db, staging.rejected()), 1, "{mode:?} {step}");
        assert_eq!(count(&db, staging.staged()), 0, "{mode:?} {step}");
    });
}

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn records_sent_over_http_are_delivered() {
    at_once(&MODES, |mode| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        drop(db);
        let token = "a-token-for-this-test";
        fs::write(place.host.path().join("token"), token).unwrap();
        let config = r#"{"listen": "127.0.0.1:0", "token_file": "token", "targets": {"in": "t"}}"#;
        fs::write(place.host.path().join("ingest.json"), config).unwrap();
        let (args, name) = place.serve_args();
        let mut args: Vec<&str> = args.iter().map(String::as_str).collect();
        args.extend(["--ingest", "ingest.json"]);
        let server = Serving::start_on(place.host.path(), &args, &name, &[]);
        let body = r#"{"id": 1, "value": "v"}"#;
        let mut api = TcpStream::connect(server.api.as_ref().unwrap()).unwrap();
        let length = body.len();
        write!(
            api,
            "POST /v1/ingest/in HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n\
             Content-Length: {length}\r\n\r\n{body}"
        )
        .unwrap();
        let mut answer = String::new();
        api.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 202 "), "{mode:?} {answer}");
        let mut client = server.client();
        until("the row", || {
            let rows = client.query("SELECT id, value FROM t").unwrap();
            (rows == [["1", "v"]]).then_some(())
        });
    });
}

/// It must not leave the next one waiting for its lease.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_server_that_cannot_start_lets_go_of_the_database() {
    at_once(&[Mode::Hybrid, Mode::S3], |mode| {
        let place = Place::new(mode);
        drop(place.open());
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = taken.local_addr().unwrap().port().to_string();
        let output = Command::new(env!("CARGO_BIN_EXE_pipedb"))
            .args(["serve", "--port", &port])
            .args(place.serve_args().0)
            .current_dir(place.host.path())
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{mode:?} {output:?}");
        let started = Instant::now();
        place.open();
        assert!(started.elapsed() < S3Options::DEFAULT_LEASE / 2, "{mode:?}");
    });
}

// ---------------------------------------------------------------------------------------------
// One process at a time

#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn one_of_many_hosts_gets_the_database() {
    at_once(&[Mode::Hybrid, Mode::S3], |mode| {
        for new in [true, false] {
            let place = Place::new(mode);
            if !new {
                let db = place.open();
                create(&db, "t");
            }
            // Hosts of a new hybrid Database have no data directory yet.
            let hosts: Vec<Place> = (0..6)
                .map(|_| {
                    if place.data_dir().exists() || mode == Mode::S3 {
                        place.on_a_fresh_host()
                    } else {
                        Place {
                            mode,
                            host: tempfile::tempdir().unwrap(),
                            options: place.options.clone(),
                        }
                    }
                })
                .collect();
            let opened: Vec<_> = thread::scope(|scope| {
                let opening: Vec<_> = hosts
                    .iter()
                    .map(|host| scope.spawn(|| Database::open_storage(&host.storage())))
                    .collect();
                opening.into_iter().map(|o| o.join().unwrap()).collect()
            });
            let count = opened.iter().filter(|opened| opened.is_ok()).count();
            assert_eq!(count, 1, "{mode:?} new: {new}");
            let db = opened.into_iter().find_map(Result::ok).unwrap();
            if new {
                create(&db, "t");
            }
            insert(&db, "t", &[(1, "a")]);
            assert_eq!(rows(&db, "t").len(), 1);
        }
    });
}

/// `pipedb serve` with several clients, a second process that is refused, and a restart.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_server_has_many_clients_and_is_the_only_one() {
    at_once(&MODES, |mode| {
        let place = Place::new(mode);
        let mut server = place.serve();
        let table = "CREATE TABLE t (id BIGINT, value TEXT) ORDER BY (id)";
        server.client().query(table).unwrap();
        let refused = AtomicBool::new(false);
        let next = AtomicI64::new(0);
        thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    let mut client = server.client();
                    let mut mine = 0;
                    while !refused.load(Ordering::SeqCst) || mine < 5 {
                        let id = next.fetch_add(1, Ordering::SeqCst);
                        client.query(&insert_sql("t", &[(id, "v")])).unwrap();
                        mine += 1;
                    }
                });
                scope.spawn(|| {
                    let mut client = server.client();
                    let mut seen = 0;
                    while !refused.load(Ordering::SeqCst) || seen == 0 {
                        let rows = client.query("SELECT id FROM t").unwrap().len();
                        assert!(rows >= seen, "rows disappeared");
                        seen = rows;
                    }
                });
            }
            let message = place.refused();
            assert!(message.contains("[LOCKED]"), "{mode:?} {message}");
            if mode != Mode::Local {
                let elsewhere = place.on_a_fresh_host().refused();
                assert!(elsewhere.contains("[LOCKED]"), "{mode:?} {elsewhere}");
            }
            refused.store(true, Ordering::SeqCst);
        });
        let select = "SELECT id, value FROM t";
        let before = server.client().query(select).unwrap();
        assert_eq!(before.len() as i64, next.load(Ordering::SeqCst));
        server.signal(libc::SIGINT);
        assert_eq!(server.exit_code(), Some(0));

        // At once, because the last owner has closed it.
        let started = Instant::now();
        let place = place.on_a_fresh_host();
        let server = place.serve();
        assert!(started.elapsed() < S3Options::DEFAULT_LEASE / 2);
        assert_eq!(server.client().query(select).unwrap(), before);
    });
}

/// A child process, killed when dropped.
struct Writer(Child, Arc<Mutex<String>>);

impl Writer {
    fn start(place: &Place) -> Self {
        let mut child = child(place, "write", "none")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = Arc::new(Mutex::new(String::new()));
        let (stdout, lines) = (child.stdout.take().unwrap(), output.clone());
        thread::spawn(move || {
            for line in BufReader::new(stdout)
                .lines()
                .map_while(std::io::Result::ok)
            {
                let mut lines = lines.lock().unwrap();
                lines.push_str(&line);
                lines.push('\n');
            }
        });
        Self(child, output)
    }

    /// The rows whose insert it was told has succeeded.
    fn inserted(&self) -> Vec<i64> {
        let output = self.1.lock().unwrap();
        let inserted = output.lines().filter_map(|l| l.strip_prefix("inserted "));
        inserted.map(|id| id.parse().unwrap()).collect()
    }

    fn signal(&self, signal: i32) {
        // SAFETY: it only sends a signal to a child that has not been waited for.
        assert_eq!(unsafe { libc::kill(self.0.id() as i32, signal) }, 0);
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Suspend a process that inserts and copies, take its Database over, and let it go on.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_process_that_wakes_up_too_late_commits_nothing() {
    // The place it is suspended at is different each time.
    let cases = [Mode::Hybrid, Mode::S3].map(|mode| [0, 7, 13].map(|pause| (mode, pause)));
    at_once(cases.as_flattened(), |(mode, pause)| {
        let place = Place::new(mode);
        let db = place.open();
        create(&db, "t");
        create(&db, "copied");
        run(&db, "CREATE STREAM s INTO copied FROM t");
        drop(db);
        let writer = Writer::start(&place);
        until("some copies", || {
            (writer.inserted().len() > 20).then_some(())
        });
        thread::sleep(Duration::from_millis(pause));
        writer.signal(libc::SIGSTOP);
        // Lets what it had printed arrive.
        thread::sleep(Duration::from_millis(200));

        let place = place.on_a_fresh_host();
        let db = Arc::new(place.open());
        let taken = rows(&db, "t");
        insert(&db, "t", &[(1_000_000, "new")]);
        let streams = StreamRunner::start(db.clone(), Log::new(false, |_| ())).unwrap();
        let copied = || {
            until("every copy", || {
                let (all, copied) = (rows(&db, "t"), rows(&db, "copied"));
                (all == copied).then_some(copied)
            })
        };
        assert_eq!(copied().len(), taken.len() + 1);

        writer.signal(libc::SIGCONT);
        until("the old process to notice", || {
            writer.1.lock().unwrap().contains("failed").then_some(())
        });
        assert!(
            writer.1.lock().unwrap().contains("failed LOCKED"),
            "{mode:?}"
        );
        // Whatever it said it inserted is there, and nothing arrived since.
        let mut expected = taken;
        for id in writer.inserted() {
            assert!(expected.iter().any(|row| row.0 == id), "{mode:?} lost {id}");
        }
        expected.push((1_000_000, "new".into()));
        assert_eq!(rows(&db, "t"), expected, "{mode:?}");
        insert(&db, "t", &[(1_000_001, "new")]);
        assert_eq!(copied().len(), expected.len() + 1, "{mode:?}");
        streams.shutdown();
        db.close();
        let after = place.on_a_fresh_host();
        assert_eq!(rows(&after.open(), "t").len(), expected.len() + 1);
    });
}

/// The same with `pipedb serve`, whose lease is the default one, and with a killed Server.
#[test]
#[ignore = "needs an S3 store: tests/s3_check.sh"]
fn a_server_that_lost_its_database_stops() {
    at_once(&[Mode::Hybrid, Mode::S3], |mode| {
        let place = Place::new(mode);
        let mut old = place.serve();
        let mut client = old.client();
        let table = "CREATE TABLE t (id BIGINT, value TEXT) ORDER BY (id)";
        client.query(table).unwrap();
        client.query(&insert_sql("t", &[(1, "v")])).unwrap();
        old.signal(libc::SIGSTOP);
        let place = place.on_a_fresh_host();
        let started = Instant::now();
        let new = place.serve();
        assert!(started.elapsed() >= S3Options::DEFAULT_LEASE);
        old.signal(libc::SIGCONT);
        // The connection may already be closed, or the statement fail.
        if let Ok(answer) = client.try_query(&insert_sql("t", &[(2, "v")])) {
            answer.unwrap_err();
        }
        assert_eq!(old.exit_code(), Some(1), "{mode:?}");
        assert!(old.logged("was taken over by process"), "{mode:?}");
        let select = "SELECT id FROM t";
        assert_eq!(new.client().query(select).unwrap(), [["1"]], "{mode:?}");

        new.kill();
        let new = place.serve();
        assert_eq!(new.client().query(select).unwrap(), [["1"]], "{mode:?}");
    });
}
