//! Reading Parts through SQL: snapshots and closing.

mod common;

use std::fs;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use common::*;
use pipedb::core::database::Database;
use pipedb::core::hooks::{Hooks, Step};
use pipedb::error::Code;
use pipedb::pg::catalog::Session;
use pipedb::sql::engine::QueryResult;
use pipedb::types::{Row, Value};

const COLUMNS: [&str; 4] = ["a", "b", "c", "d"];

/// The Parts whose column files have been read, in order.
#[derive(Clone, Default)]
struct Reads(Arc<Mutex<Vec<String>>>);

impl Reads {
    fn hooks(&self) -> Hooks {
        let reads = self.clone();
        Hooks::new(move |step| {
            reads.record(&step);
            Ok(())
        })
    }

    fn record(&self, step: &Step<'_>) {
        if let Step::ReadColumn(path) = step {
            let part = path.parent().and_then(|part| part.file_name());
            let part = part.unwrap().to_string_lossy().into_owned();
            let mut parts = self.0.lock().unwrap();
            if parts.last() != Some(&part) {
                parts.push(part);
            }
        }
    }

    fn parts(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

fn database(dir: &std::path::Path, reads: &Reads) -> Database {
    let db = Database::open_with(dir, reads.hooks()).unwrap();
    run(
        &db,
        "CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a, b)",
    )
    .unwrap();
    db
}

fn run(db: &Database, sql: &str) -> pipedb::error::Result<QueryResult> {
    db.execute(sql, &[], &Session::default())
}

/// `parts` Parts of ten rows each, covering a = 0 upwards.
fn fill(db: &Database, parts: i64) {
    for start in (0..parts * 10).step_by(10) {
        let rows: Vec<Row> = (start..start + 10)
            .map(|a| vec![int(a), text("x"), Value::Float(0.5), Value::Bool(true)])
            .collect();
        insert(db, "t", &COLUMNS, &rows);
    }
}

#[test]
fn limit_one_reads_one_part() {
    for sql in [
        "SELECT * FROM t LIMIT 1",
        "SELECT c FROM t ORDER BY a LIMIT 1",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let reads = Reads::default();
        let db = database(dir.path(), &reads);
        fill(&db, 50);
        assert_eq!(run(&db, sql).unwrap().count(), 1);
        assert_eq!(reads.parts(), ["000000000001"], "{sql}");
    }
}

#[test]
fn limit_one_reads_one_part_when_every_part_starts_equal() {
    let dir = tempfile::tempdir().unwrap();
    let reads = Reads::default();
    let db = database(dir.path(), &reads);
    for c in 0..5 {
        let row = vec![
            int(1),
            text("x"),
            Value::Float(f64::from(c)),
            Value::Bool(true),
        ];
        insert(&db, "t", &COLUMNS, &[row]);
    }
    let rows: Vec<Row> = run(&db, "SELECT c FROM t LIMIT 1")
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows, [[Value::Float(0.0)]]);
    assert_eq!(reads.parts(), ["000000000001"]);
}

#[test]
fn parts_are_read_as_rows_are_pulled() {
    let dir = tempfile::tempdir().unwrap();
    let reads = Reads::default();
    let db = database(dir.path(), &reads);
    fill(&db, 5);
    // NOT prunes no Part.
    let mut result = run(&db, "SELECT a FROM t WHERE NOT a < 10").unwrap();
    assert!(reads.parts().is_empty());
    assert_eq!(result.next().unwrap().unwrap(), [int(10)]);
    assert_eq!(reads.parts(), ["000000000001", "000000000002"]);
}

#[test]
fn limit_zero_reads_no_part() {
    let dir = tempfile::tempdir().unwrap();
    let reads = Reads::default();
    let db = database(dir.path(), &reads);
    fill(&db, 2);
    assert_eq!(run(&db, "SELECT * FROM t LIMIT 0").unwrap().count(), 0);
    assert!(reads.parts().is_empty());
}

#[test]
fn select_sees_the_parts_active_when_it_started() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path(), &Reads::default());
    fill(&db, 1);
    let result = run(&db, "SELECT a FROM t").unwrap();
    run(&db, "INSERT INTO t (a, b, c, d) VALUES (-1, 'x', 1, TRUE)").unwrap();
    assert_eq!(result.count(), 10);
}

#[test]
fn a_closed_database_is_locked() {
    for sql in ["SELECT * FROM t", "BEGIN"] {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path(), &Reads::default());
        db.close();
        let error = run(&db, sql).err().unwrap();
        assert_eq!(error.code, Code::Locked, "{sql}");
    }
}

#[test]
fn select_stops_after_the_database_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path(), &Reads::default());
    fill(&db, 1);
    let mut result = run(&db, "SELECT a FROM t").unwrap();
    assert_eq!(result.next().unwrap().unwrap(), [int(0)]);
    db.close();
    for _ in 0..2 {
        let error = result.next().unwrap().unwrap_err();
        assert_eq!(error.code, Code::Locked);
        assert!(error.message.contains("Database is closed"), "{error}");
    }
    assert_eq!(result.tag(), None);
}

#[test]
fn closing_stops_a_select_that_has_yielded_nothing() {
    for rest in ["ORDER BY c DESC", "WHERE c > 100"] {
        let dir = tempfile::tempdir().unwrap();
        let db = database(dir.path(), &Reads::default());
        fill(&db, 5);
        let mut result = run(&db, &format!("SELECT a FROM t {rest}")).unwrap();
        db.close();
        let error = result.next().unwrap().unwrap_err();
        assert_eq!(error.code, Code::Locked, "{rest}");
    }
}

#[test]
fn a_statement_without_rows_can_be_read_after_the_database_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path(), &Reads::default());
    let statements = [
        (
            "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 1, TRUE)",
            "INSERT 0 1",
        ),
        ("CREATE TABLE u (a INT) ORDER BY (a)", "CREATE TABLE"),
        ("SET datestyle = 'ISO'", "SET"),
        ("BEGIN", "BEGIN"),
    ];
    let mut results: Vec<_> = statements
        .iter()
        .map(|(sql, _)| run(&db, sql).unwrap())
        .collect();
    db.close();
    for (result, (_, tag)) in results.iter_mut().zip(statements) {
        assert!(result.next().is_none());
        assert_eq!(result.tag(), Some(tag));
    }
}

#[test]
fn a_damaged_later_part_fails_the_result_for_good() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "t", &[("a", "int")], &["a"]);
    for start in [0, 10, 20] {
        let rows: Vec<Row> = (start..start + 10).map(|a| vec![int(a)]).collect();
        insert(&db, "t", &["a"], &rows);
    }
    fs::write(
        dir.path().join("tables/t/parts/000000000002/a.col"),
        b"broken",
    )
    .unwrap();

    let session = Session::default();
    let mut result = db
        .execute("SELECT a FROM t WHERE a >= 0", &[], &session)
        .unwrap();
    for a in 0..10 {
        assert_eq!(result.next().unwrap().unwrap(), [int(a)]);
    }
    for _ in 0..2 {
        let error = result.next().unwrap().unwrap_err();
        assert_eq!(error.code, Code::DataCorrupt);
    }
    assert_eq!(result.tag(), None);
    insert(&db, "t", &["a"], &[vec![int(30)]]);
}

/// A Database of five Parts that is closed while its first column is read.
fn closing_on_read(dir: &std::path::Path, reads: &Reads) -> Arc<Database> {
    let handle = Arc::new(OnceLock::<Weak<Database>>::new());
    let (closer, reads) = (handle.clone(), reads.clone());
    let hooks = Hooks::new(move |step| {
        if let (Step::ReadColumn(_), Some(db)) = (&step, closer.get().and_then(Weak::upgrade)) {
            db.close();
        }
        reads.record(&step);
        Ok(())
    });
    let db = Arc::new(Database::open_with(dir, hooks).unwrap());
    run(
        &db,
        "CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a, b)",
    )
    .unwrap();
    fill(&db, 5);
    handle.set(Arc::downgrade(&db)).unwrap();
    db
}

#[test]
fn closing_during_a_read_stops_a_sort_or_filter_at_the_first_part() {
    for rest in ["ORDER BY c DESC", "WHERE c > 100"] {
        let dir = tempfile::tempdir().unwrap();
        let reads = Reads::default();
        let db = closing_on_read(dir.path(), &reads);
        let mut result = run(&db, &format!("SELECT a FROM t {rest}")).unwrap();
        let error = result.next().unwrap().unwrap_err();
        assert_eq!(error.code, Code::Locked, "{rest}");
        assert_eq!(reads.parts(), ["000000000001"], "{rest}");
    }
}

#[test]
fn closing_during_a_read_stops_analyze_at_the_first_part() {
    let dir = tempfile::tempdir().unwrap();
    let reads = Reads::default();
    let db = closing_on_read(dir.path(), &reads);
    let error = run(&db, "EXPLAIN ANALYZE SELECT a FROM t ORDER BY c").err();
    assert_eq!(error.map(|error| error.code), Some(Code::Locked));
    assert_eq!(reads.parts(), ["000000000001"]);
}
