//! Scans: merging Parts, laziness and closing.

mod common;

use common::*;
use pipedb::core::database::Database;
use pipedb::core::encoding::ColumnFile;
use pipedb::error::Code;
use pipedb::types::{ColumnType, Row, Value};

const SCHEMA: [(&str, &str); 3] = [("value", "str"), ("id", "int"), ("group_id", "int")];

fn entry(value: &str, id: i64, group: i64) -> Row {
    vec![text(value), int(id), int(group)]
}

fn add(db: &Database, rows: &[Row]) {
    insert(db, "events", &["value", "id", "group_id"], rows);
}

#[test]
fn scan_merges_parts_keeping_ties_in_part_order_and_reading_them_lazily() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    create(&db, "events", &SCHEMA, &["group_id", "id"]);
    let first = entry("first", 2, 1);
    let last = entry("last", 1, 2);
    let second = entry("second", 2, 1);
    let earliest = entry("earliest", 1, 1);
    add(&db, &[last.clone(), first.clone()]);
    add(&db, &[second.clone(), earliest.clone()]);
    faults.disarm();

    let projection = strings(&["value"]);
    let mut scan = db.scan("events", Some(&projection)).unwrap();
    assert!(faults.seen("read_column").is_empty());
    // Rows added after the scan starts are not in its snapshot.
    add(&db, &[entry("later", 0, 0)]);
    assert_eq!(scan.next().unwrap().unwrap(), [earliest[0].clone()]);
    // Only the Part with the first row has been read.
    assert_eq!(faults.seen("read_column").len(), 3);
    // Nor are rows added while it is being read.
    add(&db, &[entry("during", 3, 1)]);
    let rest: Vec<Row> = scan.map(Result::unwrap).collect();
    assert_eq!(rest, [&first, &second, &last].map(|r| vec![r[0].clone()]));
    assert_eq!(rows(&db, "events").len(), 6);
}

#[test]
fn a_part_stays_unread_until_its_first_row_is_due() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    create(&db, "events", &SCHEMA, &["id"]);
    add(&db, &[entry("a", 1, 0), entry("b", 2, 0)]);
    add(&db, &[entry("c", 5, 0)]);
    faults.disarm();

    let mut scan = db.scan("events", None).unwrap();
    scan.next().unwrap().unwrap();
    assert_eq!(faults.seen("read_column").len(), 3);
    assert_eq!(scan.count(), 2);
    assert_eq!(faults.seen("read_column").len(), 6);
}

#[test]
fn scan_stops_once_the_database_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "events", &[("id", "int")], &["id"]);
    insert(
        &db,
        "events",
        &["id"],
        &[vec![Value::Int(1)], vec![Value::Int(2)]],
    );
    let mut scan = db.scan("events", None).unwrap();
    assert_eq!(scan.next().unwrap().unwrap(), [Value::Int(1)]);
    db.close();

    let error = scan.next().unwrap().unwrap_err();
    assert_eq!(error.code, Code::Locked);
    assert!(error.message.starts_with("Database is closed: "));
    assert!(scan.next().is_none());
    assert_eq!(db.scan("events", None).err().unwrap().code, Code::Locked);
}

#[test]
fn a_column_file_of_another_type_is_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "events", &SCHEMA, &["id"]);
    add(&db, &[entry("a", 1, 0)]);
    let part = dir.path().join("tables/events/parts/000000000001");
    for (column, column_type, value) in [
        ("value", ColumnType::Int, Value::Int(1)),
        ("group_id", ColumnType::Float, Value::Float(0.0)),
        ("id", ColumnType::Bool, Value::Bool(true)),
    ] {
        let path = part.join(format!("{column}.col"));
        let good = std::fs::read(&path).unwrap();
        ColumnFile(&path).write(column_type, [&value]).unwrap();
        let mut scan = db.scan("events", None).unwrap();
        let error = scan.next().unwrap().unwrap_err();
        assert_eq!(error.code, Code::DataCorrupt);
        let expected = format!("Unexpected column type in {}", path.display());
        assert_eq!(error.message, expected);
        assert!(scan.next().is_none());
        std::fs::write(&path, good).unwrap();
    }
    assert_eq!(rows(&db, "events"), [entry("a", 1, 0)]);
}
