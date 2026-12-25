//! Opening, closing and sharing a Database, and reading Parts as a Query pulls them.

mod common;

use std::fs;
use std::sync::Arc;

use common::*;
use pipedb::core::database::Database;
use pipedb::error::Code;
use pipedb::pg::catalog::Session;
use pipedb::types::{Row, Value};
use serde_json::json;

fn lines(db: &Database, sql: &str) -> Vec<String> {
    db.execute(sql, &[], &Session::default())
        .unwrap()
        .map(|row| match &row.unwrap()[0] {
            Value::Str(line) => line.clone(),
            other => panic!("{other:?}"),
        })
        .collect()
}

#[test]
fn open_creates_the_data_directory_and_system_tables() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("nested/database");
    let db = open(&data_dir);

    assert!(data_dir.join("LOCK").is_file());
    for name in ["catalog.jsonl", "log.jsonl", "parts.jsonl"] {
        assert_eq!(fs::read(data_dir.join("_system").join(name)).unwrap(), b"");
    }
    assert_eq!(
        recovery_state(&data_dir),
        json!({"next_op_id": 1, "next_part_id": 1, "entries": {}})
    );
    drop(db);
    assert!(data_dir.join("LOCK").is_file());
}

#[test]
fn closing_releases_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    assert_eq!(Database::open(dir.path()).err().unwrap().code, Code::Locked);
    db.close();
    let second = open(dir.path());
    // Closing again does not release the lock of the Database that holds it now.
    db.close();
    assert_eq!(Database::open(dir.path()).err().unwrap().code, Code::Locked);
    drop(second);
}

#[test]
fn a_failed_open_releases_the_lock() {
    let dir = tempfile::tempdir().unwrap();
    drop(open(dir.path()));
    let recovery = dir.path().join("_system/recovery.json");
    let saved = fs::read(&recovery).unwrap();
    fs::write(&recovery, b"{").unwrap();
    assert_eq!(
        Database::open(dir.path()).err().unwrap().code,
        Code::DataCorrupt
    );
    fs::write(&recovery, saved).unwrap();
    open(dir.path());
}

#[test]
fn opening_without_pending_operations_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "events", &[("ts", "int")], &["ts"]);
    drop(db);
    let snapshot = || {
        tree(dir.path())
            .into_iter()
            .filter(|path| path.is_file())
            .map(|path| {
                let modified = fs::metadata(&path).unwrap().modified().unwrap();
                (fs::read(&path).unwrap(), modified, path)
            })
            .collect::<Vec<_>>()
    };
    let before = snapshot();

    drop(open(dir.path()));

    assert_eq!(snapshot(), before);
}

#[test]
fn inserts_from_several_threads_all_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(open(dir.path()));
    create(&db, "t", &[("a", "int")], &["a"]);
    let threads: Vec<_> = (0..8)
        .map(|thread| {
            let db = db.clone();
            std::thread::spawn(move || {
                for n in 0..5 {
                    insert(&db, "t", &["a"], &[vec![int(thread * 5 + n)]]);
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }

    let expected: Vec<Row> = (0..40).map(|a| vec![int(a)]).collect();
    assert_eq!(rows(&db, "t"), expected);
}

#[test]
fn a_scan_reads_the_projected_and_sort_key_columns_only() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    let columns = [("a", "int"), ("b", "str"), ("c", "int")];
    create(&db, "t", &columns, &["a"]);
    insert(
        &db,
        "t",
        &["a", "b", "c"],
        &[vec![int(1), text("x"), int(2)]],
    );
    faults.disarm();

    let scan = db.scan("t", Some(&strings(&["b"]))).unwrap();
    assert!(faults.seen("read_column").is_empty());
    let rows: Vec<Row> = scan.map(Result::unwrap).collect();

    assert_eq!(rows, [vec![text("x")]]);
    assert_eq!(
        faults.seen("read_column"),
        ["read_column a.col", "read_column b.col"]
    );
}

#[test]
fn a_bad_scan_fails_before_it_reads_a_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "t", &[("a", "int")], &["a"]);
    assert_eq!(rows(&db, "t"), Vec::<Row>::new());
    let code = |table: &str, columns: &[&str]| {
        let columns = strings(columns);
        db.scan(table, Some(&columns)).err().unwrap().code
    };
    assert_eq!(code("missing", &["a"]), Code::TableNotFound);
    assert_eq!(code("t", &[]), Code::SchemaInvalid);
    assert_eq!(code("t", &["nope"]), Code::SchemaInvalid);
    assert_eq!(code("t", &["a", "a"]), Code::SchemaInvalid);
}

#[test]
fn explain_reads_no_part_and_analyze_counts_what_it_read() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    create(&db, "t", &[("a", "int")], &["a"]);
    insert(&db, "t", &["a"], &[vec![int(1)]]);
    insert(&db, "t", &["a"], &[vec![int(9)]]);
    faults.disarm();

    lines(&db, "EXPLAIN SELECT a FROM t WHERE a > 5");
    assert!(faults.seen("read_column").is_empty());

    let plan = lines(&db, "EXPLAIN ANALYZE SELECT a FROM t WHERE a > 5").join("\n");
    assert!(plan.contains("(parts 1 of 2, 1 pruned)"), "{plan}");
    assert!(plan.contains("parts_read=1"), "{plan}");
    assert_eq!(faults.seen("read_column"), ["read_column a.col"]);
}

#[test]
fn analyze_reports_a_column_file_that_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "t", &[("a", "int")], &["a"]);
    insert(&db, "t", &["a"], &[vec![int(1)]]);
    fs::remove_file(dir.path().join("tables/t/parts/000000000001/a.col")).unwrap();

    let error = db
        .execute("EXPLAIN ANALYZE SELECT a FROM t", &[], &Session::default())
        .err()
        .unwrap();

    assert_eq!(error.code, Code::DataCorrupt, "{error}");
}

#[test]
fn parts_without_stats_merge_in_sort_key_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "t", &[("a", "int"), ("b", "str")], &["a"]);
    // Parts whose Sort Key ranges overlap. The smallest key is in the last one.
    let row = |a: i64, b: &str| vec![Value::Int(a), Value::Str(b.into())];
    for (part, keys) in [("p1", [1, 3, 5]), ("p2", [2, 3, 4]), ("p3", [0, 3, 9])] {
        insert(&db, "t", &["a", "b"], &keys.map(|a| row(a, part)));
    }
    drop(db);
    // As written before Parts had stats: the second and third have none.
    let registry = dir.path().join("_system/parts.jsonl");
    let text = fs::read_to_string(&registry).unwrap();
    let mut stripped = std::collections::BTreeSet::new();
    let lines: Vec<String> = text
        .lines()
        .map(|line| {
            let mut record: serde_json::Value = serde_json::from_str(line).unwrap();
            let id = record["part_id"].as_str().unwrap().to_owned();
            if id != "000000000001" && record.as_object_mut().unwrap().remove("stats").is_some() {
                stripped.insert(id);
            }
            format!("{record}\n")
        })
        .collect();
    assert_eq!(stripped.len(), 2);
    fs::write(&registry, lines.concat()).unwrap();

    let db = open(dir.path());
    // Equal keys come in Part order.
    let expected = [
        (0, "p3"),
        (1, "p1"),
        (2, "p2"),
        (3, "p1"),
        (3, "p2"),
        (3, "p3"),
        (4, "p2"),
        (5, "p1"),
        (9, "p3"),
    ];
    assert_eq!(rows(&db, "t"), expected.map(|(a, b)| row(a, b)));
}

#[test]
fn table_oids_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "b", &[("a", "int")], &["a"]);
    insert(&db, "b", &["a"], &[vec![int(1)]]);
    create(&db, "a", &[("a", "int")], &["a"]);
    let oids = |db: &Database| -> Vec<Row> {
        db.execute(
            "SELECT relname, oid FROM pg_class",
            &[],
            &Session::default(),
        )
        .unwrap()
        .map(Result::unwrap)
        .collect()
    };
    let before = oids(&db);
    assert_eq!(before.len(), 2);
    drop(db);
    assert_eq!(oids(&open(dir.path())), before);
}
