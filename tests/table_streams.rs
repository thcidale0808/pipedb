//! Streams from one Table into another: every row inserted after `CREATE STREAM` is copied exactly
//! once, whatever merges, fails, waits or crashes.

mod common;
#[allow(dead_code)]
mod stream_harness;

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use common::{Faults, records, strings};
use pipedb::core::database::Database;
use pipedb::core::hooks::{Hooks, Step};
use pipedb::error::Result;
use pipedb::pg::catalog::Session;
use pipedb::pg::server::Log;
use pipedb::stream::runner::StreamRunner;
use pipedb::types::{Row, Value};
use stream_harness::*;

/// How many times each row is in a Table.
type Counts = BTreeMap<(i64, String), usize>;

const COPY: &str = "CREATE STREAM copy INTO events FROM clicks";

fn setup(db: &Database) {
    for table in ["clicks", "events"] {
        run(
            db,
            &format!("CREATE TABLE {table} (id BIGINT, value TEXT) ORDER BY (id)"),
        );
    }
}

fn run(db: &Database, sql: &str) {
    db.execute(sql, &[], &Session::default()).unwrap();
}

fn row(id: i64, value: &str) -> Row {
    vec![Value::Int(id), Value::Str(value.into())]
}

fn add(db: &Database, table: &str, rows: &[Row]) -> Result<u64> {
    db.insert_from_statement(table, &strings(&["id", "value"]), rows)
}

fn counts(db: &Database, table: &str) -> Counts {
    let mut counts = Counts::new();
    for row in common::rows(db, table) {
        let [Value::Int(id), Value::Str(value)] = &row[..] else {
            panic!("{row:?}")
        };
        *counts.entry((*id, value.clone())).or_default() += 1;
    }
    counts
}

fn served_counts(client: &mut Client, table: &str) -> Counts {
    let mut counts = Counts::new();
    let sql = format!("SELECT id, value FROM {table}");
    for row in client.query(&sql).unwrap() {
        let id = row[0].parse().unwrap();
        *counts.entry((id, row[1].clone())).or_default() += 1;
    }
    counts
}

fn expected(rows: &[(i64, &str, usize)]) -> Counts {
    rows.iter()
        .map(|&(id, value, count)| ((id, value.to_owned()), count))
        .collect()
}

fn start(db: &Arc<Database>) -> StreamRunner {
    StreamRunner::start(db.clone(), Log::stderr(false)).unwrap()
}

/// Wait until `events` has `rows`, and see that nothing more arrives.
fn copied(db: &Database, rows: &Counts) {
    let total = |counts: &Counts| counts.values().sum::<usize>();
    until("the copied rows", || {
        (total(&counts(db, "events")) >= total(rows)).then_some(())
    });
    thread::sleep(Duration::from_millis(400));
    assert_eq!(counts(db, "events"), *rows);
}

fn merge_all(db: &Database, table: &str) {
    let merged = db.merge(table, |parts| Some(0..parts.len())).unwrap();
    assert!(merged.is_some());
}

/// The last status of each Operation of this kind on `table`.
fn statuses(data: &Path, operation: &str, table: &str) -> Vec<String> {
    let log = records(data, "log.jsonl");
    log.iter()
        .filter(|record| record["operation"] == operation && record["table"] == table)
        .map(|started| {
            let updates = log.iter().filter(|r| r["op_id"] == started["op_id"]);
            let status = updates.filter_map(|r| r["status"].as_str()).next_back();
            status.unwrap().to_owned()
        })
        .collect()
}

#[test]
fn only_rows_inserted_after_creation_are_copied_even_once_merged() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    setup(&db);
    add(&db, "clicks", &[row(1, "old"), row(2, "same")]).unwrap();
    run(&db, COPY);
    add(&db, "clicks", &[row(2, "same"), row(2, "same")]).unwrap();
    add(&db, "events", &[row(9, "own")]).unwrap();
    add(&db, "clicks", &[row(2, "same"), row(3, "new")]).unwrap();
    // Old and new rows are in one Part, and then in one of the second generation.
    merge_all(&db, "clicks");
    add(&db, "clicks", &[row(4, "new")]).unwrap();
    merge_all(&db, "clicks");

    let streams = start(&db);
    let mut rows = expected(&[(2, "same", 3), (3, "new", 1), (4, "new", 1), (9, "own", 1)]);
    copied(&db, &rows);
    // Nor is a merge taken for an insert while the Stream runs, or after it starts again.
    add(&db, "clicks", &[row(5, "new")]).unwrap();
    merge_all(&db, "clicks");
    rows.extend(expected(&[(5, "new", 1)]));
    copied(&db, &rows);
    merge_all(&db, "events");
    streams.shutdown();
    drop(streams);
    db.close();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    let _streams = start(&db);
    run(&db, &COPY.replace("copy", "IF NOT EXISTS copy"));
    copied(&db, &rows);
}

#[test]
fn a_stream_passes_rows_on_to_the_next_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    setup(&db);
    run(
        &db,
        "CREATE TABLE raw (id BIGINT, value TEXT) ORDER BY (value)",
    );
    let _streams = start(&db);
    run(&db, "CREATE STREAM first INTO clicks FROM raw");
    run(&db, COPY);
    add(&db, "raw", &[row(1, "a"), row(1, "a")]).unwrap();
    add(&db, "raw", &[row(1, "a")]).unwrap();
    copied(&db, &expected(&[(1, "a", 3)]));
}

/// More inserts than one batch takes, and one insert bigger than a batch.
#[test]
fn a_backlog_is_copied_in_batches_of_whole_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    setup(&db);
    run(&db, COPY);
    let mut next = 0;
    for size in [6000, 6000, 25_000, 1, 1] {
        let rows: Vec<Row> = (next..next + size).map(|id| row(id, "v")).collect();
        add(&db, "clicks", &rows).unwrap();
        next += size;
    }
    let _streams = start(&db);
    until("the backlog", || {
        (counts(&db, "events").len() as i64 == next).then_some(())
    });
    assert!(counts(&db, "events").values().all(|count| *count == 1));
    let sizes: Vec<u64> = db
        .with_catalog(|catalog| catalog.active_parts("events"))
        .unwrap()
        .iter()
        .map(|part| part.row_count)
        .collect();
    assert_eq!(sizes, [6000, 6000, 25_000, 2]);
}

#[test]
fn big_rows_end_a_batch_early() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    setup(&db);
    run(&db, COPY);
    let big = "x".repeat(9 * 1024 * 1024);
    for id in 0..3 {
        add(&db, "clicks", &[row(id, &big)]).unwrap();
    }
    let _streams = start(&db);
    let sizes = until("three rows", || {
        let parts = db
            .with_catalog(|catalog| catalog.active_parts("events"))
            .unwrap();
        let sizes: Vec<u64> = parts.iter().map(|part| part.row_count).collect();
        (sizes.iter().sum::<u64>() == 3).then_some(sizes)
    });
    assert_eq!(sizes, [2, 1]);
}

/// Inserts commit while the Stream is created. The log says which came after it.
#[test]
fn the_start_is_exact_while_inserts_run() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(dir.path()).unwrap());
    setup(&db);
    let _streams = start(&db);
    let next = Arc::new(AtomicI64::new(0));
    let created = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let (db, next, created) = (db.clone(), next.clone(), created.clone());
            thread::spawn(move || {
                let mut inserted = Vec::new();
                let mut left = 5;
                while left > 0 {
                    if created.load(Ordering::SeqCst) {
                        left -= 1;
                    }
                    let id = next.fetch_add(1, Ordering::SeqCst);
                    let op_id = add(&db, "clicks", &[row(id, "v"), row(id, "v")]).unwrap();
                    inserted.push((op_id, id));
                }
                inserted
            })
        })
        .collect();
    until("some inserts", || {
        (next.load(Ordering::SeqCst) > 20).then_some(())
    });
    run(&db, COPY);
    created.store(true, Ordering::SeqCst);
    let inserted: Vec<_> = writers
        .into_iter()
        .flat_map(|writer| writer.join().unwrap())
        .collect();
    let start = records(dir.path(), "streams.jsonl")[0]["options"]["start"]
        .as_u64()
        .unwrap();
    let after: Counts = inserted
        .iter()
        .filter(|(op_id, _)| *op_id > start)
        .map(|(_, id)| ((*id, "v".to_owned()), 2))
        .collect();
    assert!(!after.is_empty() && after.len() < inserted.len());
    copied(&db, &after);
}

/// Every way an insert into the source can fail, down to one that can be marked neither committed
/// nor failed and still shows its rows.
#[test]
fn failed_inserts_are_not_copied() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = Arc::new(faults.open(dir.path()));
    setup(&db);
    run(&db, COPY);
    for step in [
        "recovery.start",
        "log.start",
        "recovery.add_part",
        "parts.add_part",
        "write_column",
        "Part.write",
        "parts.set_active",
        "log.commit",
    ] {
        faults.fail(move |at| at.name() == step);
        add(&db, "clicks", &[row(1, step)]).unwrap_err();
        faults.disarm();
    }
    let committing = AtomicBool::new(false);
    faults.fail(move |step| match step {
        Step::Committing(_) => {
            committing.store(true, Ordering::SeqCst);
            true
        }
        Step::Append(path) => path.ends_with("log.jsonl") && committing.load(Ordering::SeqCst),
        _ => false,
    });
    add(&db, "clicks", &[row(1, "unmarked")]).unwrap_err();
    faults.disarm();
    assert_eq!(counts(&db, "clicks"), expected(&[(1, "unmarked", 1)]));

    let _streams = start(&db);
    add(&db, "clicks", &[row(2, "good")]).unwrap();
    copied(&db, &expected(&[(2, "good", 1)]));
    // The Stream finished the cleanup.
    assert_eq!(counts(&db, "clicks"), expected(&[(2, "good", 1)]));
}

/// An insert that fails before it is logged leaves its Operation ID to the next one, which the
/// Stream must not take for one it has seen.
#[test]
fn an_insert_that_reuses_a_failed_id_is_copied() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = Arc::new(faults.open(dir.path()));
    setup(&db);
    run(&db, COPY);
    let _streams = start(&db);
    faults.fail(|step| matches!(step, Step::AppendOffset(_)));
    add(&db, "clicks", &[row(1, "failed")]).unwrap_err();
    faults.disarm();
    let failed = records(dir.path(), "log.jsonl").pop().unwrap()["op_id"].clone();
    // The Stream looks at the failed one.
    thread::sleep(Duration::from_millis(300));
    let op_id = add(&db, "clicks", &[row(2, "good")]).unwrap();
    assert_eq!(failed, op_id);
    copied(&db, &expected(&[(2, "good", 1)]));
}

/// Fail the insert of a batch once at each step, and once so that it cannot be marked failed.
#[test]
fn a_batch_that_fails_is_copied_once_when_tried_again() {
    let check = |name: &str, faults: &dyn Fn(&Faults)| {
        let dir = tempfile::tempdir().unwrap();
        let armed = Faults::default();
        let db = Arc::new(armed.open(dir.path()));
        setup(&db);
        run(&db, COPY);
        add(&db, "clicks", &[row(1, "a"), row(1, "a")]).unwrap();
        faults(&armed);
        let _streams = start(&db);
        until(name, || {
            let batches = statuses(dir.path(), "insert", "events");
            batches.contains(&"committed".to_owned()).then_some(())
        });
        // Reached by the batch that failed and by the one that did not.
        assert!(armed.seen(name).len() > 1, "{name}");
        copied(&db, &expected(&[(1, "a", 2)]));
        let committed = statuses(dir.path(), "insert", "events");
        let committed = committed.iter().filter(|s| *s == "committed").count();
        assert_eq!(committed, 1, "{name}");
        add(&db, "clicks", &[row(2, "b")]).unwrap();
        copied(&db, &expected(&[(1, "a", 2), (2, "b", 1)]));
    };
    let once = |name: &'static str| {
        move |faults: &Faults| {
            let failed = AtomicBool::new(false);
            faults.fail(move |step| step.name() == name && !failed.swap(true, Ordering::SeqCst));
        }
    };
    thread::scope(|scope| {
        for name in [
            "stream.copy",
            "log.start",
            "write_column",
            "Part.write",
            "parts.set_active",
            "log.commit",
        ] {
            scope.spawn(move || check(name, &once(name)));
        }
        // Its rows show until it is marked failed, which must come before the second try.
        scope.spawn(move || {
            check("log.commit", &|faults| {
                let commits = Arc::new(AtomicI64::new(0));
                let appends = AtomicI64::new(0);
                faults.fail(move |step| match step {
                    Step::Committing(_) => commits.fetch_add(1, Ordering::SeqCst) == 0,
                    Step::Append(path) => {
                        path.ends_with("log.jsonl")
                            && commits.load(Ordering::SeqCst) == 1
                            && appends.fetch_add(1, Ordering::SeqCst) == 0
                    }
                    _ => false,
                });
            });
        });
    });
}

/// The commit is in the log, but the insert reports an error and cannot be marked failed.
#[test]
fn a_batch_that_committed_with_an_error_is_not_copied_again() {
    let dir = tempfile::tempdir().unwrap();
    let recovery = dir.path().join("_system/recovery.json");
    let (saved, damaged) = (Mutex::new(None), Arc::new(AtomicBool::new(false)));
    let (armed, seen) = (Arc::new(AtomicBool::new(false)), damaged.clone());
    let arm = armed.clone();
    let path = recovery.clone();
    let hooks = Hooks::new(move |step| {
        match step {
            // A recovery file that cannot be parsed fails the cleanup after the commit.
            Step::ClearingRecovery(_) if arm.swap(false, Ordering::SeqCst) => {
                *saved.lock().unwrap() = Some(fs::read(&path).unwrap());
                fs::write(&path, "damaged").unwrap();
                seen.store(true, Ordering::SeqCst);
            }
            Step::Append(file) if file.ends_with("log.jsonl") => {
                if let Some(good) = saved.lock().unwrap().take() {
                    fs::write(&path, good).unwrap();
                    return Err(pipedb::error::Error::internal("interrupted"));
                }
            }
            _ => {}
        }
        Ok(())
    });
    let db = Arc::new(Database::open_with(dir.path(), hooks).unwrap());
    setup(&db);
    run(&db, COPY);
    add(&db, "clicks", &[row(1, "a")]).unwrap();
    armed.store(true, Ordering::SeqCst);
    let _streams = start(&db);
    until("the damage", || {
        damaged.load(Ordering::SeqCst).then_some(())
    });
    add(&db, "clicks", &[row(2, "b")]).unwrap();
    copied(&db, &expected(&[(1, "a", 1), (2, "b", 1)]));
    assert_eq!(
        statuses(dir.path(), "insert", "events"),
        ["committed", "committed"]
    );
}

/// Hold the Stream just before it inserts a batch, for as long as the test wants.
#[test]
fn reads_and_inserts_finish_while_delivery_is_paused() {
    let dir = tempfile::tempdir().unwrap();
    let (reached, at_pause) = mpsc::channel();
    let (resume, paused) = mpsc::channel::<()>();
    let (reached, paused) = (Mutex::new(reached), Mutex::new(paused));
    let hooks = Hooks::new(move |step| {
        if let Step::CopyingBatch(_) = step {
            let _ = reached.lock().unwrap().send(());
            // An error means that the test has let go of it.
            let _ = paused.lock().unwrap().recv();
        }
        Ok(())
    });
    let db = Arc::new(Database::open_with(dir.path(), hooks).unwrap());
    setup(&db);
    let streams = start(&db);
    run(&db, COPY);
    add(&db, "clicks", &[row(0, "v")]).unwrap();
    at_pause.recv_timeout(DEADLINE).unwrap();

    // On a thread, so that a lock held by the paused Stream fails the test instead of hanging it.
    let (done, finished) = mpsc::channel();
    let worker = db.clone();
    thread::spawn(move || {
        for id in 1..=20 {
            add(&worker, "clicks", &[row(id, "v")]).unwrap();
            assert_eq!(counts(&worker, "clicks").len() as i64, id + 1);
        }
        merge_all(&worker, "clicks");
        add(&worker, "events", &[row(100, "own")]).unwrap();
        done.send(counts(&worker, "events")).unwrap();
    });
    let events = finished.recv_timeout(DEADLINE).unwrap();
    assert_eq!(events, expected(&[(100, "own", 1)]));

    drop(resume);
    let mut rows: Counts = (0..=20).map(|id| ((id, "v".to_owned()), 1)).collect();
    rows.extend(events);
    copied(&db, &rows);
    streams.shutdown();
}

/// The process that `crash_at` starts.
#[test]
#[ignore = "crashes; the crash tests run it"]
fn crash_child() {
    crash_child_process();
}

/// Crash the Stream at each step of a batch, then let `pipedb serve` go on.
#[test]
fn a_crash_at_any_step_copies_each_row_once() {
    let check = |step: &str, committed: bool| {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let db = Database::open(&data).unwrap();
        setup(&db);
        add(&db, "clicks", &[row(1, "v1")]).unwrap();
        run(&db, COPY);
        for rows in [[row(1, "v1"), row(1, "v1")], [row(1, "v1"), row(2, "v2")]] {
            add(&db, "clicks", &rows).unwrap();
        }
        drop(db);

        let once = BTreeMap::from([(1, 3), (2, 1)]);
        let after_crash = crash_at(step, &data);
        let rows = if committed {
            once.clone()
        } else {
            BTreeMap::new()
        };
        assert_eq!(after_crash, rows, "{step}");

        let server = Serving::start(dir.path());
        let mut client = server.client();
        until("the rows", || (client.ids("events") == once).then_some(()));
        client
            .query("INSERT INTO clicks (id, value) VALUES (3, 'v3')")
            .unwrap();
        // A batch copied twice would be in the Table by the time a later one is.
        client.wait_for("events", 3..4);
        let mut all = once;
        all.insert(3, 1);
        assert_eq!(client.ids("events"), all, "{step}");
    };
    thread::scope(|scope| {
        for (step, committed) in [
            ("stream.copy", false),
            ("recovery.start", false),
            ("log.start", false),
            ("parts.add_part", false),
            ("Part.write", false),
            ("parts.set_active", false),
            ("log.commit", false),
            // The commit is durable, but the running Stream has not noted it yet.
            ("recovery.clear", true),
            ("stream.copied", true),
        ] {
            scope.spawn(move || check(step, committed));
        }
    });
}

/// Move the Parts of a Table away, so that every insert into it fails.
fn hide_parts(data: &Path, table: &str) -> impl FnOnce() + use<> {
    let parts = data.join("tables").join(table).join("parts");
    let hidden = parts.with_file_name("hidden");
    fs::rename(&parts, &hidden).unwrap();
    move || fs::rename(hidden, parts).unwrap()
}

/// What the README's command for the lag of a Stream prints for the Stream `copy`: the last
/// insert copied, and the newest one. None without `jq`, which CI has.
fn documented_lag(data: &Path) -> Option<(Option<u64>, Option<u64>)> {
    let readme = include_str!("../README.md");
    let command = readme.split("jq -sc '").nth(1).unwrap();
    let filter = command.split('\'').next().unwrap();
    assert!(filter.contains("\"clicks_copy\""));
    let ran = Command::new("jq")
        .args(["-sc", &filter.replace("clicks_copy", "copy")])
        .arg(data.join("_system/log.jsonl"))
        .output();
    let output = match ran {
        Err(error) if error.kind() == ErrorKind::NotFound && std::env::var_os("CI").is_none() => {
            eprintln!("jq is not installed, so the README's command is not checked");
            return None;
        }
        output => output.unwrap(),
    };
    assert!(output.status.success(), "{output:?}");
    let lag: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    Some((lag["copied"].as_u64(), lag["newest"].as_u64()))
}

/// A real Server that cannot insert into the destination still serves the source, and catches up
/// from Parts that it has merged in the meantime.
#[test]
fn a_server_serves_the_source_while_delivery_fails() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create(
        "clicks",
        "CREATE TABLE events (id BIGINT, value TEXT) ORDER BY (id)",
    );
    let insert = |id: i64| format!("INSERT INTO clicks (id, value) VALUES ({id}, 'v{id}')");
    client.query(&insert(1000)).unwrap();
    client.query(COPY).unwrap();
    client.query(&insert(1001)).unwrap();
    client.wait_for("events", 1001..1002);
    let before = documented_lag(&data);
    if let Some((copied, newest)) = before {
        assert!(copied.is_some() && copied == newest, "{before:?}");
    }

    let show = hide_parts(&data, "events");
    let mut slowest = Duration::ZERO;
    for id in 0..40 {
        let started = Instant::now();
        client.query(&insert(id)).unwrap();
        assert_eq!(client.ids("clicks").len() as i64, id + 3);
        slowest = slowest.max(started.elapsed());
    }
    println!("slowest insert and query while delivery fails: {slowest:?}");
    until("a failed delivery", || {
        server.logged("Stream 'copy' could not copy").then_some(())
    });
    // The batches that failed do not count as copied.
    if let (Some((copied, _)), Some((still, newest))) = (before, documented_lag(&data)) {
        assert_eq!(still, copied);
        assert!(newest > copied);
    }
    until("a merge of the source", || {
        let merges = statuses(&data, "merge", "clicks");
        merges
            .iter()
            .any(|status| status == "committed")
            .then_some(())
    });
    show();
    client.wait_for("events", 0..40);

    // An insert that fails in the Server is not copied.
    let show = hide_parts(&data, "clicks");
    client.query(&insert(2000)).unwrap_err();
    show();
    client.query(&insert(40)).unwrap();
    client.wait_for("events", 40..41);
    let mut all = each_once(0..41);
    all.insert(1001, 1);
    assert_eq!(client.ids("events"), all);
    if let Some((copied, newest)) = documented_lag(&data) {
        assert_eq!(copied, newest);
    }
}

/// Writers and readers of a real Server that is killed again and again while it merges. The
/// destination ends with exactly the rows of the source, less those from before the Stream.
#[test]
fn killed_servers_copy_each_row_once_under_load() {
    const ROUNDS: usize = 4;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let mut server = Serving::start(dir.path());
    let mut client = server.client();
    client.create(
        "clicks",
        "CREATE TABLE events (id BIGINT, value TEXT) ORDER BY (id)",
    );
    let history = "INSERT INTO clicks (id, value) VALUES (0, 'same'), (0, 'old')";
    client.query(history).unwrap();
    client.query(COPY).unwrap();

    let next = Arc::new(AtomicI64::new(1));
    let mut acknowledged = Vec::new();
    for round in 0..ROUNDS {
        let writers: Vec<_> = (0..4)
            .map(|_| {
                let (mut client, next) = (server.client(), next.clone());
                thread::spawn(move || {
                    let mut inserted = Vec::new();
                    loop {
                        // Each insert has a row of its own, one twice, and one that all share.
                        let id = next.fetch_add(1, Ordering::SeqCst);
                        let sql = format!(
                            "INSERT INTO clicks (id, value) \
                             VALUES ({id}, 'a'), ({id}, 'b'), ({id}, 'b'), (0, 'same')"
                        );
                        match client.try_query(&sql) {
                            Ok(answer) => drop(answer.unwrap()),
                            Err(_) => return inserted,
                        }
                        inserted.push(id);
                    }
                })
            })
            .collect();
        let readers: Vec<_> = ["clicks", "events"]
            .into_iter()
            .map(|table| {
                let mut client = server.client();
                thread::spawn(move || {
                    let sql = format!("SELECT id, value FROM {table}");
                    let (mut seen, mut queries) = (0, 0);
                    while let Ok(rows) = client.try_query(&sql) {
                        let rows = rows.unwrap().len();
                        assert!(rows >= seen, "rows of {table} disappeared");
                        seen = rows;
                        queries += 1;
                    }
                    queries
                })
            })
            .collect();
        // Long enough for merges, and never the same place in a batch.
        thread::sleep(Duration::from_millis(1500 + 170 * round as u64));
        server.kill();
        for writer in writers {
            let inserted = writer.join().unwrap();
            assert!(!inserted.is_empty());
            acknowledged.extend(inserted);
        }
        assert!(readers.into_iter().all(|reader| reader.join().unwrap() > 0));
        server = Serving::start(dir.path());
    }

    for table in ["clicks", "events"] {
        until("a merge", || {
            let merges = statuses(&data, "merge", table);
            merges.contains(&"committed".to_owned()).then_some(())
        });
    }
    let mut client = server.client();
    let mut rows = served_counts(&mut client, "clicks");
    for id in &acknowledged {
        assert_eq!(rows[&(*id, "a".to_owned())], 1);
        assert_eq!(rows[&(*id, "b".to_owned())], 2);
    }
    assert_eq!(rows.remove(&(0, "old".to_owned())), Some(1));
    *rows.get_mut(&(0, "same".to_owned())).unwrap() -= 1;
    let total: usize = rows.values().sum();
    until("every row", || {
        let found: usize = served_counts(&mut client, "events").values().sum();
        (found >= total).then_some(())
    });
    thread::sleep(Duration::from_millis(400));
    assert_eq!(served_counts(&mut client, "events"), rows);
    println!(
        "{} inserts, {total} rows, {ROUNDS} kills",
        acknowledged.len()
    );
}

/// How long a row takes from the answer to its `INSERT` until a query of the destination has it.
/// `cargo test --release --test table_streams delivery_latency -- --ignored --nocapture`
#[test]
#[ignore = "measures; it checks nothing"]
fn delivery_latency() {
    let dir = tempfile::tempdir().unwrap();
    let server = Serving::start(dir.path());
    let mut client = server.client();
    client.create(
        "clicks",
        "CREATE TABLE events (id BIGINT, value TEXT) ORDER BY (id)",
    );
    client.query(COPY).unwrap();
    let mut times: Vec<Duration> = (0..200)
        .map(|id| {
            let insert = format!("INSERT INTO clicks (id, value) VALUES ({id}, 'v{id}')");
            client.query(&insert).unwrap();
            let started = Instant::now();
            let find = format!("SELECT id FROM events WHERE id = {id}");
            while client.query(&find).unwrap().is_empty() {
                assert!(started.elapsed() < DEADLINE);
                thread::sleep(Duration::from_millis(1));
            }
            started.elapsed()
        })
        .collect();
    times.sort();
    let at = |percent: usize| times[(times.len() - 1) * percent / 100];
    println!("p50 {:?}, p95 {:?}, max {:?}", at(50), at(95), at(100));
}
