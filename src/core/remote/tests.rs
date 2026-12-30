//! Ownership and whole Databases over a store in memory. `tests/s3_storage.rs` has the tests that
//! need a real one, or processes that crash.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use object_store::{ObjectStore, ObjectStoreExt as _, path::Path as Key};

use super::S3Options;
use super::bucket::Bucket;
use super::owner::{FullClaim, Ownership};
use super::root::Root;
use crate::core::database::Database;
use crate::core::hooks::{Hooks, Step};
use crate::error::{Code, Error, Result};
use crate::pg::catalog::Session;
use crate::types::{Row, Value};

/// A store that several "hosts" reach.
#[derive(Clone)]
pub(crate) struct Shared {
    store: Arc<InMemory>,
    pub options: S3Options,
}

impl Shared {
    pub fn new() -> Self {
        Self {
            store: Arc::default(),
            options: S3Options {
                lease: Duration::from_secs(1),
                ..S3Options::new("my-bucket", "us-east-1", "a/db")
            },
        }
    }

    fn bucket(&self) -> Bucket {
        let store: Arc<dyn ObjectStore> = self.store.clone();
        Bucket::over(store.clone(), store, &self.options).unwrap()
    }

    fn own(&self, hooks: Hooks) -> Result<Arc<Ownership>> {
        Ownership::acquire(
            Arc::new(self.bucket()),
            FullClaim,
            self.options.lease,
            hooks,
        )
    }

    pub fn open(&self, hooks: Hooks) -> Result<Database> {
        Database::open_s3(&self.options, self.bucket(), hooks)
    }

    fn open_hybrid(&self, data_dir: &Path) -> Result<Database> {
        let hooks = Hooks::default();
        Database::open_hybrid(data_dir, &self.options, self.bucket(), hooks)
    }

    fn root(&self) -> Root {
        let (data, _) = self.bucket().read_root(Root::NAME).unwrap().unwrap();
        Root::parse("s3://my-bucket/a/db", &data).unwrap()
    }

    /// The keys below the prefix, in order.
    fn keys(&self) -> Vec<String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut keys = Vec::new();
            let mut below = vec![Key::from("a/db")];
            while let Some(prefix) = below.pop() {
                let page = self.store.list_with_delimiter(Some(&prefix)).await.unwrap();
                below.extend(page.common_prefixes);
                keys.extend(page.objects.iter().map(|o| o.location.to_string()));
            }
            keys.sort();
            keys
        })
    }

    fn put(&self, key: &str) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let key = Key::from(key);
        let put = self.store.put(&key, "x".into());
        runtime.block_on(put).unwrap();
    }
}

fn run(db: &Database, sql: &str) -> Vec<Row> {
    let rows = db.execute(sql, &[], &Session::default()).unwrap();
    rows.collect::<Result<_>>().unwrap()
}

const CREATE: &str = "CREATE TABLE t (id BIGINT, value TEXT) ORDER BY (id)";

/// Stop using a Database as a crash does: nothing is released, and nothing is renewed.
fn crash(db: Database) {
    db.stop_renewing();
    std::mem::forget(db);
}

#[test]
fn what_is_published_is_there_for_the_next_owner() {
    let shared = Shared::new();
    let first = shared.own(Hooks::default()).unwrap();
    first.append("log.jsonl", b"{\"op_id\":1}\n").unwrap();
    first.set_recovery(b"{}".to_vec()).unwrap();
    // Nobody else sees it before it is published.
    assert!(shared.root().state.unwrap().files.is_empty());
    first.publish().unwrap();
    assert_eq!(shared.root().state.unwrap().files.len(), 1);
    first.append("log.jsonl", b"{\"op_id\":2}\n").unwrap();
    first.release();
    assert_eq!(first.publish().unwrap_err().code, Code::Locked);

    let started = Instant::now();
    let second = shared.own(Hooks::default()).unwrap();
    // A clean end leaves no lease to wait for.
    assert!(started.elapsed() < shared.options.lease);
    assert_eq!(second.epoch(), 2);
    let log = second.read("log.jsonl", 0).unwrap();
    assert_eq!(log, b"{\"op_id\":1}\n{\"op_id\":2}\n");
    assert_eq!(second.recovery().unwrap(), b"{}");
    second.release();
}

#[test]
fn a_live_owner_keeps_the_database_and_only_one_of_many_gets_it() {
    let shared = Shared::new();
    let first = shared.own(Hooks::default()).unwrap();
    // Longer than the lease, so that it was renewed.
    thread::sleep(shared.options.lease * 2);
    let error = shared.own(Hooks::default()).unwrap_err();
    assert_eq!(error.code, Code::Locked);
    assert!(error.message.contains("already open in process"), "{error}");
    first.publish().unwrap();
    first.release();

    let owned: Vec<_> = thread::scope(|scope| {
        let owning: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| shared.own(Hooks::default())))
            .collect();
        owning.into_iter().map(|own| own.join().unwrap()).collect()
    });
    let refused = owned.iter().filter_map(|own| own.as_ref().err());
    assert!(refused.clone().all(|error| error.code == Code::Locked));
    assert_eq!(refused.count(), 7);
    for own in owned.into_iter().flatten() {
        own.release();
    }
}

/// The old owner here is one whose renewals stopped, as if it was suspended.
#[test]
fn an_owner_that_was_replaced_can_publish_nothing() {
    let shared = Shared::new();
    let old = shared.own(Hooks::default()).unwrap();
    old.stop_renewing();
    let new = shared.own(Hooks::default()).unwrap();
    new.append("log.jsonl", b"{\"op_id\":7}\n").unwrap();
    new.publish().unwrap();

    let lost = Arc::new(AtomicUsize::new(0));
    let seen = lost.clone();
    old.when_lost(Box::new(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    old.append("log.jsonl", b"{\"op_id\":1}\n").unwrap();
    for error in [old.publish().unwrap_err(), old.check().unwrap_err()] {
        assert_eq!(error.code, Code::Locked);
        assert!(error.message.contains("was taken over by"), "{error}");
    }
    assert_eq!(lost.load(Ordering::SeqCst), 1);
    old.append("log.jsonl", b"{}\n").unwrap_err();
    old.release();
    // Not even its release changed anything.
    assert_eq!(shared.root().epoch, 2);
    assert!(shared.root().owner.active);
    new.publish().unwrap();
    assert_eq!(new.read("log.jsonl", 0).unwrap(), b"{\"op_id\":7}\n");
    new.release();
}

#[test]
fn a_write_whose_answer_was_lost_is_not_taken_for_another_owner() {
    let shared = Shared::new();
    let lose = Arc::new(AtomicUsize::new(0));
    let left = lose.clone();
    let hooks = Hooks::new(move |step| match step {
        Step::Published if left.load(Ordering::SeqCst) > 0 => {
            left.fetch_sub(1, Ordering::SeqCst);
            Err(Error::internal("the answer was lost"))
        }
        _ => Ok(()),
    });
    let owner = shared.own(hooks).unwrap();
    lose.store(2, Ordering::SeqCst);
    owner.append("log.jsonl", b"{\"op_id\":1}\n").unwrap();
    owner.publish().unwrap_err();
    owner.append("log.jsonl", b"{\"op_id\":2}\n").unwrap();
    owner.publish().unwrap_err();
    owner.append("log.jsonl", b"{\"op_id\":3}\n").unwrap();
    owner.publish().unwrap();
    let tail = &shared.root().state.unwrap().files["log.jsonl"].tail;
    assert_eq!(tail, "{\"op_id\":1}\n{\"op_id\":2}\n{\"op_id\":3}\n");
    owner.release();
}

#[test]
fn a_long_log_moves_to_a_few_segments() {
    let shared = Shared::new();
    let owner = shared.own(Hooks::default()).unwrap();
    let mut expected = Vec::new();
    for number in 0..400 {
        let line = format!("{{\"op_id\":{number},\"x\":\"{}\"}}\n", "y".repeat(2000));
        owner.append("log.jsonl", line.as_bytes()).unwrap();
        expected.extend(line.into_bytes());
        owner.append("parts.jsonl", b"{}\n").unwrap();
        owner.publish().unwrap();
        assert!(shared.root().to_bytes().len() < 200_000);
    }
    owner.release();
    let files = shared.root().state.unwrap().files;
    let segments = &files["log.jsonl"].segments;
    assert!((1..8).contains(&segments.len()), "{segments:?}");
    // The ones that were joined are gone, and small files stay where they are.
    assert_eq!(shared.keys().len(), 1 + segments.len());
    assert!(files["parts.jsonl"].segments.is_empty());

    let owner = shared.own(Hooks::default()).unwrap();
    assert!(owner.read("log.jsonl", 0).unwrap() == expected);
    assert_eq!(owner.length("log.jsonl").unwrap(), expected.len() as u64);
    assert_eq!(owner.read("log.jsonl", 10).unwrap(), expected[10..]);
    owner.release();

    // Without one of them the Database does not open, and the next try need not wait.
    let key = &segments[0].key;
    shared.bucket().delete(key).unwrap();
    for _ in 0..2 {
        let error = shared.own(Hooks::default()).unwrap_err();
        assert_eq!(error.code, Code::DataCorrupt);
        assert!(error.message.contains(key.as_str()), "{error}");
    }
}

#[test]
fn a_prefix_with_anything_else_is_refused_and_left_alone() {
    let shared = Shared::new();
    shared.put("a/db/tables/other");
    let error = shared.open(Hooks::default()).err().unwrap();
    assert_eq!(error.code, Code::ValueInvalid);
    assert!(error.message.contains("not empty"), "{error}");
    assert_eq!(shared.keys(), ["a/db/tables/other"]);

    // One that only starts the same is another place.
    let shared = Shared::new();
    shared.put("a/db2/x");
    drop(shared.open(Hooks::default()).unwrap());
}

#[test]
fn an_object_is_never_overwritten() {
    let bucket = Shared::new().bucket();
    bucket.create("x", b"one".to_vec()).unwrap();
    // What a lost answer looks like to the next try.
    bucket.create("x", b"one".to_vec()).unwrap();
    let error = bucket.create("x", b"two".to_vec()).unwrap_err();
    assert!(error.message.contains("is not overwritten"), "{error}");
    assert_eq!(bucket.get("x").unwrap().unwrap(), b"one");
    assert_eq!(bucket.get("y").unwrap(), None);
}

#[test]
fn a_database_is_recovered_from_its_bucket_alone() {
    let shared = Shared::new();
    let db = shared.open(Hooks::default()).unwrap();
    run(&db, CREATE);
    run(&db, "INSERT INTO t (id, value) VALUES (2, 'b'), (1, 'a')");
    crash(db);
    let started = Instant::now();
    let db = shared.open(Hooks::default()).unwrap();
    assert!(started.elapsed() >= shared.options.lease);
    run(&db, "INSERT INTO t (id, value) VALUES (0, 'c')");
    let rows = run(&db, "SELECT id FROM t");
    assert_eq!(rows, [0, 1, 2].map(|id| vec![Value::Int(id)]));
    let parts = shared.keys().into_iter().filter(|k| k.contains("tables/"));
    // Each opening writes its Parts to places of its own.
    let expected = [
        "a/db/tables/t/parts/000000000001-1/id.col",
        "a/db/tables/t/parts/000000000001-1/value.col",
        "a/db/tables/t/parts/000000000002-2/id.col",
        "a/db/tables/t/parts/000000000002-2/value.col",
    ];
    assert_eq!(parts.collect::<Vec<_>>(), expected);
}

#[test]
fn an_insert_whose_commit_got_no_answer_never_shows_after_its_error() {
    for step in ["s3.publish", "s3.published"] {
        let shared = Shared::new();
        let armed = Arc::new(AtomicUsize::new(0));
        let left = armed.clone();
        let hooks = Hooks::new(move |at| {
            if at.name() == step && left.load(Ordering::SeqCst) == 1 {
                left.store(0, Ordering::SeqCst);
                return Err(Error::internal("interrupted"));
            }
            Ok(())
        });
        let db = shared.open(hooks).unwrap();
        run(&db, CREATE);
        let insert = |id: i64| {
            let sql = format!("INSERT INTO t (id, value) VALUES ({id}, 'x')");
            db.execute(&sql, &[], &Session::default()).map(|_| ())
        };
        armed.store(1, Ordering::SeqCst);
        insert(1).unwrap_err();
        assert!(run(&db, "SELECT id FROM t").is_empty(), "{step}");
        insert(1).unwrap();
        let once = [vec![Value::Int(1)]];
        assert_eq!(run(&db, "SELECT id FROM t"), once, "{step}");
        crash(db);
        let db = shared.open(Hooks::default()).unwrap();
        assert_eq!(run(&db, "SELECT id FROM t"), once, "{step}");
    }
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn a_hybrid_database_moves_with_its_directory_but_never_goes_back_to_an_old_copy() {
    let shared = Shared::new();
    let dir = tempfile::tempdir().unwrap();
    let host = |name: &str| dir.path().join(name);
    let db = shared.open_hybrid(&host("one")).unwrap();
    run(&db, CREATE);
    run(&db, "INSERT INTO t (id, value) VALUES (1, 'a')");
    crash(db);
    copy_dir(&host("one"), &host("two"));

    let db = shared.open_hybrid(&host("two")).unwrap();
    run(&db, "INSERT INTO t (id, value) VALUES (2, 'b')");
    assert_eq!(run(&db, "SELECT id FROM t").len(), 2);
    // Not while the other copy is open, and not after.
    let refused = shared.open_hybrid(&host("one")).err().unwrap();
    assert!(refused.message.contains("out of date"), "{refused}");
    drop(db);
    let refused = shared.open_hybrid(&host("one")).err().unwrap();
    assert!(refused.message.contains("out of date"), "{refused}");
    // Nor can a directory without the System Tables use the Parts.
    let refused = shared.open_hybrid(&host("three")).err().unwrap();
    assert!(refused.message.contains("another data directory"));
    assert!(!host("three").exists());

    let db = shared.open_hybrid(&host("two")).unwrap();
    assert_eq!(run(&db, "SELECT id FROM t").len(), 2);
}

/// The old owner is one whose renewals stopped, as if it was suspended. Its System Tables are its
/// own, so only its checks of the Root Object can stop it. Each action is the first one it tries,
/// because it knows better after that, and none may leave a commit in its files.
#[test]
fn a_hybrid_owner_that_was_replaced_can_change_nothing() {
    let insert = |db: &Database| {
        let sql = "INSERT INTO t (id, value) VALUES (4, 'd')";
        db.execute(sql, &[], &Session::default()).map(|_| ())
    };
    let merge = |db: &Database| db.merge("t", |parts| Some(0..parts.len())).map(|_| ());
    thread::scope(|scope| {
        scope.spawn(|| a_replaced_hybrid_owner_cannot(insert));
        scope.spawn(|| a_replaced_hybrid_owner_cannot(merge));
    });
}

fn a_replaced_hybrid_owner_cannot(action: impl Fn(&Database) -> Result<()>) {
    let shared = Shared::new();
    let dir = tempfile::tempdir().unwrap();
    let host = |name: &str| dir.path().join(name);
    let old = shared.open_hybrid(&host("old")).unwrap();
    run(&old, CREATE);
    run(&old, "INSERT INTO t (id, value) VALUES (1, 'a')");
    run(&old, "INSERT INTO t (id, value) VALUES (2, 'b')");
    old.stop_renewing();
    copy_dir(&host("old"), &host("new"));
    let read = |name: &str| std::fs::read_to_string(host("old").join("_system").join(name));
    let before = ["log.jsonl", "parts.jsonl"].map(|name| (name, read(name).unwrap().len()));
    let new = shared.open_hybrid(&host("new")).unwrap();
    run(&new, "INSERT INTO t (id, value) VALUES (3, 'c')");

    assert_eq!(action(&old).unwrap_err().code, Code::Locked);
    for (name, length) in before {
        let added = read(name).unwrap().split_off(length);
        let committed = added.contains("committed") || added.contains("replaces");
        assert!(!committed, "{name}: {added}");
    }
    let select = old.execute("SELECT * FROM t", &[], &Session::default());
    assert_eq!(select.err().unwrap().code, Code::Locked);
    drop(old);
    assert_eq!(run(&new, "SELECT id FROM t").len(), 3);
}

/// A crash anywhere between saying which directory claims the prefix and using it.
#[test]
fn a_hybrid_claim_that_was_interrupted_can_be_made_again() {
    let shared = Shared::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    drop(shared.open_hybrid(&path).unwrap());
    let link = path.join("_system/storage.json");
    let saved = std::fs::read_to_string(&link).unwrap();
    assert!(saved.contains("\"epoch\":1"), "{saved}");
    // The claim took effect, but its epoch was not saved.
    std::fs::write(&link, saved.replace("\"epoch\":1", "\"epoch\":0")).unwrap();
    drop(shared.open_hybrid(&path).unwrap());
    // The claim took effect only in the directory.
    let elsewhere = Shared::new();
    let path = dir.path().join("new");
    std::fs::create_dir_all(path.join("_system")).unwrap();
    std::fs::write(
        path.join("_system/storage.json"),
        saved.replace("\"epoch\":1", "\"epoch\":0"),
    )
    .unwrap();
    let db = elsewhere.open_hybrid(&path).unwrap();
    run(&db, CREATE);
}
