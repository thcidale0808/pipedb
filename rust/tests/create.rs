//! Mirrors `tests/test_create.py`.

mod common;

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use common::*;
use pipedb::core::database::Database;
use pipedb::core::hooks::Step;
use pipedb::error::Code;
use serde_json::{Value as Json, json};

fn committed(db: &Database) -> Vec<Json> {
    db.with_system(|system| system.committed_tables())
        .unwrap()
        .into_iter()
        .map(Json::Object)
        .collect()
}

fn create_events(db: &Database, column: &str) -> u64 {
    create(db, "events", &[(column, "int")], &[column])
}

fn last_catalog_record(data_dir: &Path) -> Json {
    records(data_dir, "catalog.jsonl").pop().unwrap()
}

#[test]
fn create_table_commits_the_definition_and_creates_the_parts_directory() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();
    let db = open(data_dir);
    let op_id = create(
        &db,
        "events",
        &[("ts", "int"), ("user", "str")],
        &["user", "ts"],
    );
    assert_eq!(op_id, 1);
    let next_part = db.with_system(|system| system.next_part_id()).unwrap();
    assert_eq!(next_part, "000000000001");
    let error = db
        .create_table("events", &schema(&[("id", "int")]), &strings(&["id"]))
        .unwrap_err();
    assert_eq!(error.code, Code::TableExists);
    assert_eq!(error.message, "Table 'events' already exists");
    drop(db);

    let definition = json!({
        "table": "events",
        "columns": [["ts", "int"], ["user", "str"]],
        "sort_key": ["user", "ts"],
        "path": "tables/events",
        "op_id": op_id,
    });
    assert_eq!(
        records(data_dir, "catalog.jsonl"),
        std::slice::from_ref(&definition)
    );
    assert_eq!(
        records(data_dir, "log.jsonl"),
        [
            json!({"op_id": op_id, "table": "events", "operation": "create", "status": "pending"}),
            json!({"op_id": op_id, "status": "committed"}),
        ]
    );
    assert!(records(data_dir, "parts.jsonl").is_empty());
    assert!(tree(&data_dir.join("tables/events/parts")).is_empty());
    assert_eq!(committed(&open(data_dir)), [definition]);
}

#[test]
fn an_invalid_definition_creates_no_operation() {
    type Definition<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [&'a str], &'a str);
    let cases: [Definition<'_>; 7] = [
        (
            "events",
            &[("ts", "int")],
            &[],
            "Sort Key must contain at least one column",
        ),
        (
            "events",
            &[("ts", "int")],
            &["missing"],
            "Unknown Sort Key column 'missing'",
        ),
        (
            "events",
            &[("ts", "int")],
            &["ts", "ts"],
            "Duplicate Sort Key column 'ts'",
        ),
        (
            "events",
            &[("ts", "int"), ("ts", "str")],
            &["ts"],
            "Duplicate column 'ts'",
        ),
        (
            "events",
            &[("ts", "integer")],
            &["ts"],
            "Unknown column type 'integer'",
        ),
        (
            "../events",
            &[("ts", "int")],
            &["ts"],
            "Invalid Table or column name '../events'",
        ),
        (
            "events",
            &[("bad/name", "int")],
            &["bad/name"],
            "Invalid Table or column name 'bad/name'",
        ),
    ];
    for (name, columns, sort_key, message) in cases {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        let error = db
            .create_table(name, &schema(columns), &strings(sort_key))
            .unwrap_err();
        assert_eq!(error.code, Code::SchemaInvalid);
        assert_eq!(error.message, message);
        assert_eq!(db.with_system(|system| system.next_op_id()).unwrap(), 1);
        assert!(committed(&db).is_empty());
        assert!(!dir.path().join("tables").exists());
        assert!(records(dir.path(), "log.jsonl").is_empty());
    }
}

#[test]
fn create_after_reopen_skips_the_operation_log_and_part_registry() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create_events(&db, "ts");
    db.with_system(|system| {
        for _ in 0..100 {
            let op_id = system.next_op_id()?;
            let part_id = system.next_part_id()?;
            system.log.start(op_id, "events", "insert", None)?;
            let path = format!("tables/events/parts/{part_id}");
            system.parts.add_part(&part_id, "events", &path, op_id, 1)?;
            system.parts.set_active(&part_id, true, None)?;
            system.log.set_status(op_id, "committed")?;
        }
        Ok(())
    })
    .unwrap();
    drop(db);

    let faults = Faults::default();
    let db = faults.open(dir.path());
    assert_eq!(create(&db, "users", &[("id", "int")], &["id"]), 102);
    let names: Vec<Json> = committed(&db).iter().map(|t| t["table"].clone()).collect();
    assert_eq!(names, ["events", "users"]);
    assert_eq!(faults.seen("jsonl.read"), ["jsonl.read catalog.jsonl"]);
}

#[test]
fn a_failed_create_leaves_the_directory_and_the_name_can_be_reused() {
    for crash in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let parts_dir = data_dir.join("tables/events/parts");
        let failed = json!({"table": "events", "op_id": 1, "status": "failed"});
        let faults = Faults::default();
        let db = faults.open(data_dir);
        if crash {
            faults.crash(|s| matches!(s, Step::TableDirCreated(_)));
            crashes(|| create_events(&db, "ts"));
        } else {
            faults.fail(|s| matches!(s, Step::TableDirCreated(_)));
            let error = db
                .create_table("events", &schema(&[("ts", "int")]), &strings(&["ts"]))
                .unwrap_err();
            assert_eq!(error.message, "interrupted");
            assert_eq!(last_catalog_record(data_dir), failed);
            assert!(committed(&db).is_empty());
            assert!(db.with_system(|s| s.pending_ops()).unwrap().is_empty());
        }
        let inode = fs::metadata(&parts_dir).unwrap().ino();
        drop(db);

        let db = open(data_dir);
        assert_eq!(last_catalog_record(data_dir), failed);
        assert!(committed(&db).is_empty());
        assert_eq!(create_events(&db, "id"), 2);
        assert_eq!(fs::metadata(&parts_dir).unwrap().ino(), inode);
        let definition = json!({
            "table": "events", "columns": [["id", "int"]], "sort_key": ["id"],
            "path": "tables/events", "op_id": 2,
        });
        assert_eq!(committed(&db), [definition]);
        drop(db);
        assert_eq!(committed(&open(data_dir)), [last_catalog_record(data_dir)]);
    }
}

#[test]
fn a_replayed_failure_does_not_hide_a_later_create() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let db = faults.open(dir.path());
    faults.fail(|s| matches!(s, Step::TableDirCreated(_) | Step::ClearingRecovery(_)));
    db.create_table("events", &schema(&[("ts", "int")]), &strings(&["ts"]))
        .unwrap_err();
    faults.disarm();

    assert!(committed(&db).is_empty());
    let new_op_id = create_events(&db, "id");
    drop(db);
    let tables = committed(&open(dir.path()));
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0]["op_id"], new_op_id);
}

#[test]
fn a_closed_database_cannot_create_a_table() {
    let dir = tempfile::tempdir().unwrap();
    let closed = open(dir.path());
    closed.close();

    let current = open(dir.path());
    let error = closed
        .create_table("events", &schema(&[("ts", "int")]), &strings(&["ts"]))
        .unwrap_err();
    assert_eq!(error.code, Code::Locked);
    assert_eq!(create_events(&current, "ts"), 1);
}

#[test]
fn the_catalog_gives_each_table_the_operation_that_created_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create_events(&db, "ts");
    let users = create(&db, "users", &[("id", "int")], &["id"]);
    drop(db);

    let (tables, found) = open(dir.path())
        .with_catalog(|catalog| Ok((catalog.committed_tables()?, catalog.table("users")?)))
        .unwrap();
    let op_ids: Vec<u64> = tables.iter().map(|table| table.op_id).collect();
    assert_eq!(op_ids, [1, users]);
    assert_eq!(found.op_id, users);
}
