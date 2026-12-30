//! Replacing Parts with a merged one: what scans see, what survives a crash and when the
//! replaced files go.

mod common;

use std::collections::BTreeSet;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use pipedb::core::database::{Database, PartEntry};
use pipedb::core::hooks::{Hooks, Step};
use pipedb::core::merge::MergePolicy;
use pipedb::error::{Code, Error};
use pipedb::merge::MergeRunner;
use pipedb::pg::server::Log;
use pipedb::types::Row;
use serde_json::{Value as Json, json};

const COLUMNS: [(&str, &str); 2] = [("id", "int"), ("name", "str")];

fn events(db: &Database) {
    create(db, "events", &COLUMNS, &["id"]);
}

fn add(db: &Database, batch: &[(i64, &str)]) -> u64 {
    let batch: Vec<Row> = batch
        .iter()
        .map(|&(id, name)| vec![int(id), text(name)])
        .collect();
    insert(db, "events", &["id", "name"], &batch)
}

/// Three Parts whose keys overlap and repeat, with a row that occurs twice.
fn three_parts(db: &Database) {
    events(db);
    add(db, &[(2, "a"), (1, "a"), (2, "a")]);
    add(db, &[(2, "b"), (3, "b")]);
    add(db, &[(1, "c"), (2, "a")]);
}

fn parts(db: &Database) -> Vec<PartEntry> {
    db.with_catalog(|catalog| catalog.active_parts("events"))
        .unwrap()
}

fn part_dir(data_dir: &Path, part: &PartEntry) -> PathBuf {
    data_dir.join(&part.path)
}

fn merge(db: &Database, run: Range<usize>) -> u64 {
    db.merge("events", |_| Some(run)).unwrap().unwrap()
}

fn merge_all(db: &Database) -> Option<u64> {
    db.merge("events", |parts| Some(0..parts.len())).unwrap()
}

/// The Operation Log's status of each merge.
fn merge_statuses(data_dir: &Path) -> Vec<String> {
    let log = records(data_dir, "log.jsonl");
    let merges = log.iter().filter(|record| record["operation"] == "merge");
    merges
        .map(|merge| {
            let updates = log
                .iter()
                .filter(|record| record["op_id"] == merge["op_id"]);
            let status = updates
                .filter_map(|record| record["status"].as_str())
                .next_back();
            status.unwrap().to_owned()
        })
        .collect()
}

/// The directories below the Table's `parts`, and those of the Parts that have been Active,
/// which a merge never deletes.
fn part_directories(data_dir: &Path) -> (BTreeSet<PathBuf>, BTreeSet<PathBuf>) {
    let directory = data_dir.join("tables/events/parts");
    let found = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    let published = records(data_dir, "parts.jsonl")
        .iter()
        .filter(|record| record["active"] == true)
        .map(|record| directory.join(record["part_id"].as_str().unwrap()))
        .collect();
    (found, published)
}

/// Replaced Parts are kept, and a merge that did not publish leaves nothing.
fn assert_only_published_files(data_dir: &Path) {
    let (found, published) = part_directories(data_dir);
    assert_eq!(found, published);
}

#[test]
fn a_merge_keeps_every_row_in_the_same_order() {
    for run in [0..3, 0..2, 1..3] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        three_parts(&db);
        let before = rows(&db, "events");
        assert_eq!(before.len(), 7);
        let inputs = parts(&db)[run.clone()].to_vec();

        let op_id = merge(&db, run.clone());

        assert_eq!(rows(&db, "events"), before, "{run:?}");
        assert_eq!(parts(&db).len(), 3 - run.len() + 1);
        let merged_rows = parts(&db)[run.start].row_count;
        let count: u64 = inputs.iter().map(|part| part.row_count).sum();
        assert_eq!(merged_rows, count);
        assert_eq!(merge_statuses(dir.path()), ["committed"]);
        let folded = db
            .with_system(|system| system.parts_for_op(op_id))
            .unwrap()
            .remove(0);
        let ids: Vec<&str> = inputs.iter().map(|part| part.part_id.as_str()).collect();
        assert_eq!(folded["replaces"], json!(ids));
        assert_eq!(folded["active"], Json::Bool(true));
        assert_eq!(merge_all(&db).is_some(), run.len() < 3);
        assert_only_published_files(dir.path());

        drop(db);
        let db = open(dir.path());
        assert_eq!(rows(&db, "events"), before, "{run:?} reopened");
    }
}

#[test]
fn nothing_is_merged_unless_two_parts_are_chosen() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    events(&db);
    assert_eq!(merge_all(&db), None);
    add(&db, &[(1, "a")]);
    assert_eq!(merge_all(&db), None);
    add(&db, &[(2, "a")]);
    let system = system_files(dir.path());
    assert_eq!(db.merge("events", |_| None).unwrap(), None);
    assert_eq!(db.merge("events", |_| Some(1..2)).unwrap(), None);
    assert_eq!(db.merge("events", |_| Some(0..3)).unwrap(), None);
    assert_eq!(system_files(dir.path()), system);
    let error = db.merge("unknown", |_| None).unwrap_err();
    assert_eq!(error.code, Code::TableNotFound);
}

#[test]
fn a_merge_keeps_the_files_of_the_parts_it_replaces() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    three_parts(&db);
    let before = rows(&db, "events");
    let replaced: Vec<PathBuf> = parts(&db).iter().map(|p| part_dir(dir.path(), p)).collect();

    // One scan has read nothing, the other only the Parts that its first row needed.
    let untouched = db.scan("events", None).unwrap();
    let mut started = db.scan("events", None).unwrap();
    let first = started.next().unwrap().unwrap();

    merge(&db, 0..3);
    add(&db, &[(0, "later")]);

    assert!(replaced.iter().all(|directory| directory.is_dir()));
    let rest: Vec<Row> = started.map(Result::unwrap).collect();
    assert_eq!([vec![first], rest].concat(), before);
    let all: Vec<Row> = untouched.map(Result::unwrap).collect();
    assert_eq!(all, before);

    // Retired, not deleted: later merges and restarts leave them, marked as no longer Active.
    assert!(merge_all(&db).is_some());
    drop(db);
    let db = open(dir.path());
    assert!(replaced.iter().all(|directory| directory.is_dir()));
    assert_only_published_files(dir.path());
    let retired = db
        .with_system(|system| {
            let parts = system.parts.records()?;
            Ok(["000000000001", "000000000002", "000000000003"].map(|id| parts[id].clone()))
        })
        .unwrap();
    for part in retired {
        assert_eq!(part["active"], Json::Bool(false));
        assert_eq!(part["merged_into"], "000000000004");
    }
}

/// Runs `action` the first time the hooks reach a matching step.
fn once(
    matches: impl Fn(&Step<'_>) -> bool + Send + Sync + 'static,
    action: impl Fn() + Send + Sync + 'static,
) -> (Hooks, Arc<AtomicBool>) {
    let armed = Arc::new(AtomicBool::new(false));
    let flag = armed.clone();
    let hooks = Hooks::new(move |step| {
        if matches(step) && flag.swap(false, Ordering::SeqCst) {
            action();
        }
        Ok(())
    });
    (hooks, armed)
}

#[test]
fn inserts_and_queries_go_on_while_a_merge_writes() {
    let dir = tempfile::tempdir().unwrap();
    let database: Arc<OnceLock<Weak<Database>>> = Arc::default();
    let handle = database.clone();
    let (hooks, armed) = once(
        |step| matches!(step, Step::PartWritten(_)),
        move || {
            // The merge holds no operation lock here, or these would never return.
            let db = handle.get().unwrap().upgrade().unwrap();
            let before = rows(&db, "events").len();
            add(&db, &[(2, "during"), (0, "during")]);
            assert_eq!(rows(&db, "events").len(), before + 2);
        },
    );
    let db = Arc::new(Database::open_with(dir.path(), hooks).unwrap());
    database.set(Arc::downgrade(&db)).unwrap();
    three_parts(&db);
    let mut expected = rows(&db, "events");
    armed.store(true, Ordering::SeqCst);

    merge(&db, 0..3);

    assert!(!armed.load(Ordering::SeqCst), "the hook did not run");
    // Its keys tie with older rows, which stay first.
    expected.insert(0, vec![int(0), text("during")]);
    let last_two = expected.iter().rposition(|row| row[0] == int(2)).unwrap();
    expected.insert(last_two + 1, vec![int(2), text("during")]);
    assert_eq!(rows(&db, "events"), expected);
    assert_eq!(parts(&db).len(), 2);
}

#[test]
fn every_scan_sees_each_batch_once_while_inserts_and_merges_run() {
    const BATCHES: i64 = 40;
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    events(&db);
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for batch in 0..BATCHES {
                add(&db, &[(batch % 7, "a"), (batch % 3, "b")]);
            }
            done.store(true, Ordering::SeqCst);
        });
        scope.spawn(|| {
            while !done.load(Ordering::SeqCst) {
                merge_all(&db);
            }
        });
        for _ in 0..2 {
            scope.spawn(|| {
                let mut seen = 0;
                while !done.load(Ordering::SeqCst) {
                    let rows = rows(&db, "events");
                    // Whole batches, never fewer than before.
                    assert_eq!(rows.len() % 2, 0);
                    assert!(rows.len() >= seen, "{} after {seen}", rows.len());
                    assert!(rows.is_sorted_by(|a, b| a[0].compare(&b[0]).is_le()));
                    seen = rows.len();
                }
            });
        }
    });
    merge_all(&db);
    assert_eq!(rows(&db, "events").len(), 2 * BATCHES as usize);
    assert_eq!(parts(&db).len(), 1);
    assert_only_published_files(dir.path());
}

#[test]
fn closing_waits_for_a_running_merge() {
    let dir = tempfile::tempdir().unwrap();
    let (reached, at_hook) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let resumed = Mutex::new(resumed);
    let (hooks, armed) = once(
        |step| matches!(step, Step::PartWritten(_)),
        move || {
            reached.send(()).unwrap();
            resumed.lock().unwrap().recv().unwrap();
        },
    );
    let db = Database::open_with(dir.path(), hooks).unwrap();
    three_parts(&db);
    armed.store(true, Ordering::SeqCst);
    thread::scope(|scope| {
        let merging = scope.spawn(|| merge(&db, 0..3));
        at_hook.recv().unwrap();
        let closing = scope.spawn(|| db.close());
        thread::sleep(std::time::Duration::from_millis(50));
        assert!(!closing.is_finished());
        resume.send(()).unwrap();
        merging.join().unwrap();
        closing.join().unwrap();
    });
    assert_eq!(merge_statuses(dir.path()), ["committed"]);
    assert_eq!(db.merge("events", |_| None).unwrap_err().code, Code::Locked);
}

#[test]
fn a_merge_fails_if_an_input_stops_being_active_while_it_writes() {
    let dir = tempfile::tempdir().unwrap();
    let database: Arc<OnceLock<Weak<Database>>> = Arc::default();
    let handle = database.clone();
    let (hooks, armed) = once(
        |step| matches!(step, Step::PartWritten(_)),
        move || {
            let db = handle.get().unwrap().upgrade().unwrap();
            db.with_system(|system| system.parts.set_active("000000000002", false, None))
                .unwrap();
        },
    );
    let db = Arc::new(Database::open_with(dir.path(), hooks).unwrap());
    database.set(Arc::downgrade(&db)).unwrap();
    three_parts(&db);
    let inputs: Vec<PathBuf> = parts(&db).iter().map(|p| part_dir(dir.path(), p)).collect();
    armed.store(true, Ordering::SeqCst);

    let error = db
        .merge("events", |parts| Some(0..parts.len()))
        .unwrap_err();

    assert_eq!(error.message, "Merge inputs are no longer Active Parts");
    let remaining = |db: &Database| {
        let ids: Vec<String> = parts(db).into_iter().map(|part| part.part_id).collect();
        assert_eq!(ids, ["000000000001", "000000000003"]);
        rows(db, "events")
    };
    let kept = remaining(&db);
    assert_eq!(kept.len(), 5);
    assert!(inputs.iter().all(|directory| directory.is_dir()));
    assert!(!dir.path().join("tables/events/parts/000000000004").exists());
    assert_eq!(merge_statuses(dir.path()), ["failed"]);
    drop(db);
    assert_eq!(remaining(&open(dir.path())), kept);
}

/// A step of a merge, whether a crash there keeps the merged Part, the status the merge has once
/// recovered, and the one it has when the step fails instead, before any restart. A status is
/// None if the merge was never logged.
type CrashPoint = (
    fn(&Step<'_>) -> bool,
    bool,
    Option<&'static str>,
    Option<&'static str>,
);

const CRASH_POINTS: [CrashPoint; 9] = {
    const FAILED: Option<&str> = Some("failed");
    const COMMITTED: Option<&str> = Some("committed");
    // Published and not yet recorded as committed, which the next start does.
    const PENDING: Option<&str> = Some("pending");
    [
        (|s| matches!(s, Step::RecoveryStarted), false, None, None),
        (
            |s| matches!(s, Step::OperationStarted),
            false,
            FAILED,
            FAILED,
        ),
        (
            |s| matches!(s, Step::RecoveryPartAdded),
            false,
            FAILED,
            FAILED,
        ),
        (|s| matches!(s, Step::PartAdded), false, FAILED, FAILED),
        (
            |s| matches!(s, Step::ColumnWritten(_)),
            false,
            FAILED,
            FAILED,
        ),
        (|s| matches!(s, Step::PartWritten(_)), false, FAILED, FAILED),
        (
            |s| matches!(s, Step::PartsReplaced(_)),
            true,
            COMMITTED,
            PENDING,
        ),
        (
            |s| matches!(s, Step::Committing(_)),
            true,
            COMMITTED,
            PENDING,
        ),
        (
            |s| matches!(s, Step::ClearingRecovery(_)),
            true,
            COMMITTED,
            COMMITTED,
        ),
    ]
};

#[test]
fn a_crash_at_any_step_leaves_exactly_one_generation() {
    for (point, (matches, merged, status, _)) in CRASH_POINTS.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let faults = Faults::default();
        let db = faults.open(dir.path());
        three_parts(&db);
        let before = rows(&db, "events");
        faults.crash(matches);
        crashes(|| db.merge("events", |parts| Some(0..parts.len())));
        drop(db);

        let db = open(dir.path());
        assert_eq!(rows(&db, "events"), before, "point {point}");
        assert_eq!(
            parts(&db).len(),
            if merged { 1 } else { 3 },
            "point {point}"
        );
        assert_eq!(
            merge_statuses(dir.path()),
            Vec::from_iter(status),
            "point {point}"
        );
        assert_eq!(recovery_state(dir.path())["entries"], json!({}));

        merge_all(&db);
        assert_eq!(rows(&db, "events"), before, "point {point} merged");
        // A crash may also leave the Part that was being written, which is not Active.
        let (found, published) = part_directories(dir.path());
        assert!(published.is_subset(&found), "point {point}");
        drop(db);
        assert_eq!(
            rows(&open(dir.path()), "events"),
            before,
            "point {point} again"
        );
    }
}

#[test]
fn a_failed_step_leaves_exactly_one_generation() {
    for (point, (matches, merged, _, status)) in CRASH_POINTS.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let faults = Faults::default();
        let db = faults.open(dir.path());
        three_parts(&db);
        let before = rows(&db, "events");
        faults.fail(matches);
        let result = db.merge("events", |parts| Some(0..parts.len()));
        faults.disarm();

        // The merge is committed once published, whatever fails after that.
        let committing = matches(&Step::Committing(0)) || matches(&Step::ClearingRecovery(0));
        assert_eq!(result.is_ok(), committing, "point {point}");
        assert_eq!(
            merge_statuses(dir.path()),
            Vec::from_iter(status),
            "point {point}"
        );
        assert_eq!(rows(&db, "events"), before, "point {point}");
        assert_eq!(
            parts(&db).len(),
            if merged { 1 } else { 3 },
            "point {point}"
        );

        add(&db, &[(9, "after")]);
        merge_all(&db);
        let expected = [before, vec![vec![int(9), text("after")]]].concat();
        assert_eq!(rows(&db, "events"), expected, "point {point} merged");
        drop(db);
        let db = open(dir.path());
        assert_eq!(rows(&db, "events"), expected, "point {point} reopened");
        merge_all(&db);
        assert_only_published_files(dir.path());
    }
}

#[test]
fn a_publication_that_cannot_be_appended_fails_the_merge() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    three_parts(&db);
    let before = rows(&db, "events");
    let written = Arc::new(AtomicBool::new(false));
    faults.fail(move |step| {
        if matches!(step, Step::PartWritten(_)) {
            written.store(true, Ordering::SeqCst);
        }
        // The first append to the Part Registry after the Part is written.
        matches!(step, Step::Append(path) if path.ends_with("parts.jsonl"))
            && written.swap(false, Ordering::SeqCst)
    });

    db.merge("events", |parts| Some(0..parts.len()))
        .unwrap_err();

    assert_eq!(rows(&db, "events"), before);
    assert_eq!(parts(&db).len(), 3);
    assert_eq!(merge_statuses(dir.path()), ["failed"]);
    assert_only_published_files(dir.path());
}

#[test]
fn a_part_left_active_by_a_failed_insert_is_not_merged() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    three_parts(&db);
    let before = rows(&db, "events");
    // The insert can mark itself neither committed nor failed.
    let committing = Arc::new(AtomicBool::new(false));
    faults.fail(move |step| match step {
        Step::Committing(_) => {
            committing.store(true, Ordering::SeqCst);
            true
        }
        Step::Append(path) => path.ends_with("log.jsonl") && committing.load(Ordering::SeqCst),
        _ => false,
    });
    db.insert_from_statement(
        "events",
        &strings(&["id", "name"]),
        &[vec![int(4), text("failed")]],
    )
    .unwrap_err();
    faults.disarm();
    assert_eq!(parts(&db).len(), 4);

    let error = db
        .merge("events", |parts| Some(0..parts.len()))
        .unwrap_err();

    assert!(error.message.ends_with("has not committed"), "{error}");
    assert_eq!(merge_statuses(dir.path()), Vec::<String>::new());
    drop(db);
    let db = open(dir.path());
    assert!(merge_all(&db).is_some());
    assert_eq!(rows(&db, "events"), before);
}

#[test]
fn an_unreadable_input_fails_before_anything_is_logged() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    three_parts(&db);
    let column = part_dir(dir.path(), &parts(&db)[1]).join("name.col");
    std::fs::remove_file(column).unwrap();
    let system = system_files(dir.path());

    let error = db
        .merge("events", |parts| Some(0..parts.len()))
        .unwrap_err();

    assert_eq!(error.code, Code::DataCorrupt);
    assert_eq!(system_files(dir.path()), system);
}

const PAUSE: Duration = Duration::from_millis(5);

/// A policy that merges any two similar Parts.
fn eager() -> MergePolicy {
    MergePolicy {
        min_parts: 2,
        ..MergePolicy::default()
    }
}

/// A started runner, and the warnings it logs.
fn runner(db: &Arc<Database>, policy: MergePolicy) -> (MergeRunner, Arc<Mutex<Vec<String>>>) {
    let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
    let sink = warnings.clone();
    let log = Log::new(false, move |line| {
        sink.lock().unwrap().push(line.to_owned())
    });
    let runner = MergeRunner::start_with(db.clone(), log, policy, PAUSE).unwrap();
    (runner, warnings)
}

fn eventually(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "never {what}");
        thread::sleep(PAUSE);
    }
}

fn part_count(db: &Database, table: &str) -> usize {
    db.with_catalog(|catalog| catalog.active_parts(table))
        .unwrap()
        .len()
}

#[test]
fn the_runner_merges_every_table_while_inserts_run() {
    const BATCHES: i64 = 64;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path()));
    events(&db);
    create(&db, "other", &COLUMNS, &["id"]);
    let (merges, warnings) = runner(&db, MergePolicy::default());
    thread::scope(|scope| {
        for table in ["events", "other"] {
            let db = &db;
            scope.spawn(move || {
                for batch in 0..BATCHES {
                    let row = vec![int(BATCHES - batch), text("x")];
                    insert(db, table, &["id", "name"], &[row]);
                }
            });
        }
    });

    // 64 one-row Parts merge until no four of them are alike.
    let few = |table| part_count(&db, table) <= 10;
    eventually("merged", || few("events") && few("other"));
    merges.shutdown();

    for table in ["events", "other"] {
        let ids: Vec<Row> = (1..=BATCHES).map(|id| vec![int(id), text("x")]).collect();
        assert_eq!(rows(&db, table), ids, "{table}");
    }
    assert_eq!(*warnings.lock().unwrap(), Vec::<String>::new());
    assert!(merge_statuses(dir.path()).iter().all(|s| s == "committed"));
}

#[test]
fn one_merge_runs_at_a_time_across_tables() {
    let dir = tempfile::tempdir().unwrap();
    let (reached, at_hook) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let resumed = Mutex::new(resumed);
    let armed = Arc::new(AtomicBool::new(false));
    let flag = armed.clone();
    let hooks = Hooks::new(move |step| {
        if matches!(step, Step::PartWritten(_)) && flag.load(Ordering::SeqCst) {
            reached.send(()).unwrap();
            resumed.lock().unwrap().recv().unwrap();
        }
        Ok(())
    });
    let db = Database::open_with(dir.path(), hooks).unwrap();
    for table in ["events", "other"] {
        create(&db, table, &COLUMNS, &["id"]);
        for id in 0..2 {
            insert(&db, table, &["id", "name"], &[vec![int(id), text("x")]]);
        }
    }
    armed.store(true, Ordering::SeqCst);
    thread::scope(|scope| {
        let db = &db;
        let merge_table = |table| move || db.merge(table, |_| Some(0..2)).unwrap().unwrap();
        let first = scope.spawn(merge_table("events"));
        at_hook.recv().unwrap();
        let second = scope.spawn(merge_table("other"));
        let early = at_hook.recv_timeout(Duration::from_millis(100));
        assert!(early.is_err(), "two merges wrote at once");
        resume.send(()).unwrap();
        at_hook.recv().unwrap();
        resume.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
    });
}

#[test]
fn a_failed_merge_is_tried_again_without_holding_back_other_tables() {
    let dir = tempfile::tempdir().unwrap();
    let failing = Arc::new(AtomicBool::new(true));
    let flag = failing.clone();
    let hooks = Hooks::new(move |step| match step {
        Step::PartWritten(path)
            if flag.load(Ordering::SeqCst)
                && path.to_string_lossy().contains("tables/events/")
                && thread::current().name() == Some("merge") =>
        {
            Err(Error::internal("disk full"))
        }
        _ => Ok(()),
    });
    let db = Arc::new(Database::open_with(dir.path(), hooks).unwrap());
    for table in ["events", "other"] {
        create(&db, table, &COLUMNS, &["id"]);
        for id in 0..2 {
            insert(&db, table, &["id", "name"], &[vec![int(id), text("x")]]);
        }
    }
    let before = rows(&db, "events");

    let (_merges, warnings) = runner(&db, eager());
    eventually("merged the other Table", || part_count(&db, "other") == 1);
    eventually("retried", || warnings.lock().unwrap().len() >= 3);
    assert_eq!(part_count(&db, "events"), 2);
    assert_eq!(rows(&db, "events"), before);
    let first = warnings.lock().unwrap()[0].clone();
    assert_eq!(
        first,
        "Could not merge Parts of Table 'events', trying again in 0.005 s: disk full"
    );

    failing.store(false, Ordering::SeqCst);
    eventually("merged", || part_count(&db, "events") == 1);
    assert_eq!(rows(&db, "events"), before);
    assert_eq!(db.with_system(|s| s.pending_ops()).unwrap().len(), 0);
}

#[test]
fn shutting_down_finishes_the_running_merge_and_starts_no_other() {
    let dir = tempfile::tempdir().unwrap();
    let (reached, at_hook) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let resumed = Mutex::new(resumed);
    let (hooks, armed) = once(
        |step| matches!(step, Step::PartWritten(_)),
        move || {
            reached.send(()).unwrap();
            resumed.lock().unwrap().recv().unwrap();
        },
    );
    let db = Arc::new(Database::open_with(dir.path(), hooks).unwrap());
    events(&db);
    add(&db, &[(1, "a")]);
    add(&db, &[(2, "a")]);
    armed.store(true, Ordering::SeqCst);
    let (merges, _) = runner(&db, eager());
    at_hook.recv().unwrap();
    thread::scope(|scope| {
        let stopping = scope.spawn(|| merges.shutdown());
        thread::sleep(Duration::from_millis(50));
        assert!(!stopping.is_finished());
        resume.send(()).unwrap();
    });
    assert_eq!(merge_statuses(dir.path()), ["committed"]);

    add(&db, &[(3, "a")]);
    add(&db, &[(4, "a")]);
    thread::sleep(PAUSE * 10);
    assert_eq!(part_count(&db, "events"), 3);
}
