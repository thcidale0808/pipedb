//! Mirrors `tests/test_system.py`.

mod common;

use std::fs;
use std::path::Path;

use common::*;
use pipedb::core::hooks::Step;
use pipedb::core::jsonl::{JsonlFile, Record};
use pipedb::core::part::Part;
use pipedb::core::system::SystemTables;
use pipedb::error::Code;
use pipedb::types::Value;
use serde_json::{Value as Json, json};

const PART: &str = "000000000001";

fn bootstrap(data_dir: &Path) -> SystemTables {
    SystemTables::bootstrap(data_dir).unwrap()
}

fn watched(data_dir: &Path, faults: &Faults) -> SystemTables {
    SystemTables::bootstrap_with(data_dir, faults.hooks()).unwrap()
}

fn object(value: Json) -> Record {
    value.as_object().unwrap().clone()
}

fn json_rows(records: Vec<Record>) -> Vec<Json> {
    records.into_iter().map(Json::Object).collect()
}

fn start(tables: &mut SystemTables, op_id: u64, operation: &str) {
    let source = (operation == "insert").then(|| json!({"kind": "statement"}));
    tables
        .log
        .start(op_id, "events", operation, source)
        .unwrap();
}

fn add_part(tables: &mut SystemTables, part_id: &str, op_id: u64, row_count: u64) {
    let path = format!("tables/events/parts/{part_id}");
    tables
        .parts
        .add_part(part_id, "events", &path, op_id, row_count)
        .unwrap();
}

fn activate(tables: &mut SystemTables, part_id: &str, active: bool) {
    tables.parts.set_active(part_id, active, None).unwrap();
}

fn active_flag(tables: &mut SystemTables, op_id: u64) -> Json {
    tables.parts_for_op(op_id).unwrap()[0]["active"].clone()
}

#[test]
fn bootstrap_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("db");
    let system_dir = data_dir.join("_system");
    let mut tables = bootstrap(&data_dir);
    let names: Vec<_> = tree(&system_dir)
        .iter()
        .map(|path| path.file_name().unwrap().to_owned())
        .collect();
    assert_eq!(
        names,
        ["catalog.jsonl", "log.jsonl", "parts.jsonl", "recovery.json"]
    );
    assert_eq!(tables.next_op_id().unwrap(), 1);
    assert_eq!(tables.next_part_id().unwrap(), PART);

    start(&mut tables, 1, "create");
    let before = fs::read(system_dir.join("log.jsonl")).unwrap();
    let mut reopened = bootstrap(&data_dir);
    assert_eq!(fs::read(system_dir.join("log.jsonl")).unwrap(), before);
    assert_eq!(
        reopened.pending_ops().unwrap(),
        tables.pending_ops().unwrap()
    );
}

#[test]
fn system_tables_fold_updates_and_continue_ids_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut tables = bootstrap(dir.path());
    start(&mut tables, 8, "insert");
    add_part(&mut tables, "000000000003", 8, 10);
    activate(&mut tables, "000000000003", true);
    activate(&mut tables, "000000000003", false);
    add_part(&mut tables, "000000000004", 8, 4);
    activate(&mut tables, "000000000004", true);
    start(&mut tables, 12, "insert");
    add_part(&mut tables, "000000000009", 12, 2);
    tables.log.set_status(12, "committed").unwrap();

    let part = |id: &str, active: bool, row_count: u64| {
        json!({
            "part_id": id, "table": "events", "path": format!("tables/events/parts/{id}"),
            "active": active, "op_id": 8, "row_count": row_count,
        })
    };
    let mut reopened = bootstrap(dir.path());
    for current in [&mut tables, &mut reopened] {
        assert_eq!(
            json_rows(current.pending_ops().unwrap()),
            [json!({
                "op_id": 8, "table": "events", "operation": "insert", "status": "pending",
                "source": {"kind": "statement"},
            })]
        );
        assert_eq!(
            json_rows(current.parts_for_op(8).unwrap()),
            [
                part("000000000003", false, 10),
                part("000000000004", true, 4)
            ]
        );
        assert!(current.parts_for_op(99).unwrap().is_empty());
        assert_eq!(current.next_op_id().unwrap(), 13);
        assert_eq!(current.next_part_id().unwrap(), "000000000010");
    }

    assert_eq!(
        records(dir.path(), "log.jsonl").last().unwrap(),
        &json!({"op_id": 12, "status": "committed"})
    );
    let parts = records(dir.path(), "parts.jsonl");
    assert_eq!(
        parts[2],
        json!({"part_id": "000000000003", "active": false, "stats": null})
    );
    assert_eq!(parts[1], json!({"part_id": "000000000003", "active": true}));
}

#[test]
fn system_tables_load_only_on_first_use() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let mut tables = watched(dir.path(), &faults);
    let reads = || faults.seen("jsonl.read ");
    assert!(reads().is_empty());
    assert!(tables.pending_ops().unwrap().is_empty());
    assert_eq!(reads(), ["jsonl.read log.jsonl"]);
    assert!(tables.committed_tables().unwrap().is_empty());
    assert_eq!(reads().len(), 2);
    assert!(tables.parts_for_op(1).unwrap().is_empty());
    assert_eq!(tables.next_part_id().unwrap(), PART);
    assert_eq!(
        reads(),
        [
            "jsonl.read log.jsonl",
            "jsonl.read catalog.jsonl",
            "jsonl.read parts.jsonl"
        ]
    );
}

#[test]
fn first_access_rejects_records_with_invalid_ids() {
    for (filename, record) in [
        ("catalog.jsonl", json!({})),
        ("log.jsonl", json!({"op_id": true})),
        ("parts.jsonl", json!({"part_id": "1"})),
    ] {
        let dir = tempfile::tempdir().unwrap();
        bootstrap(dir.path());
        let path = dir.path().join("_system").join(filename);
        JsonlFile::new(path).append(&object(record)).unwrap();
        let mut tables = bootstrap(dir.path());
        let error = match filename {
            "catalog.jsonl" => tables.committed_tables().unwrap_err(),
            "log.jsonl" => tables.pending_ops().unwrap_err(),
            _ => tables.parts_for_op(1).unwrap_err(),
        };
        assert_eq!(error.code, Code::DataCorrupt);
        assert!(error.message.contains(filename));
    }
}

#[test]
fn fresh_recovery_skips_jsonl_reads() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    watched(dir.path(), &faults).recover().unwrap();
    assert!(faults.seen("jsonl.read").is_empty());
    assert_eq!(
        recovery_state(dir.path()),
        json!({"next_op_id": 1, "next_part_id": 1, "entries": {}})
    );
}

#[test]
fn recovery_reads_only_tracked_suffixes() {
    let dir = tempfile::tempdir().unwrap();
    let mut tables = bootstrap(dir.path());
    start(&mut tables, 1, "create");
    tables.log.set_status(1, "committed").unwrap();
    let log_offset = fs::metadata(dir.path().join("_system/log.jsonl"))
        .unwrap()
        .len();
    start(&mut tables, 2, "insert");
    add_part(&mut tables, PART, 2, 1);
    activate(&mut tables, PART, true);

    let faults = Faults::default();
    let mut reopened = watched(dir.path(), &faults);
    reopened.recover().unwrap();
    reopened.recover().unwrap();
    assert!(faults.seen("jsonl.read ").is_empty());
    assert_eq!(
        faults.seen("jsonl.read_suffix"),
        [
            format!("jsonl.read_suffix log.jsonl {log_offset}"),
            "jsonl.read_suffix parts.jsonl 0".to_owned()
        ]
    );
    assert!(reopened.pending_ops().unwrap().is_empty());
    assert_eq!(active_flag(&mut reopened, 2), false);
    assert_eq!(
        records(dir.path(), "log.jsonl").last().unwrap(),
        &json!({"op_id": 2, "status": "failed"})
    );
}

#[test]
fn recovery_preserves_a_part_committed_before_the_entry_is_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let mut tables = watched(dir.path(), &faults);
    start(&mut tables, 1, "insert");
    add_part(&mut tables, PART, 1, 1);
    activate(&mut tables, PART, true);
    faults.fail(|s| matches!(s, Step::ClearingRecovery(_)));
    tables.log.set_status(1, "committed").unwrap();
    assert_eq!(tables.tracked_ops().unwrap(), ["1"]);

    let mut reopened = bootstrap(dir.path());
    reopened.recover().unwrap();
    assert_eq!(active_flag(&mut reopened, 1), true);
    assert!(reopened.pending_ops().unwrap().is_empty());
}

#[test]
fn recovery_ignores_intent_without_durable_records() {
    let dir = tempfile::tempdir().unwrap();
    let faults = Faults::default();
    let mut tables = watched(dir.path(), &faults);
    faults.fail(|s| matches!(s, Step::Append(_)));
    tables.log.start(1, "events", "insert", None).unwrap_err();

    let mut reopened = watched(dir.path(), &{
        faults.disarm();
        faults.clone()
    });
    reopened.recover().unwrap();
    assert_eq!(reopened.next_op_id().unwrap(), 2);

    start(&mut reopened, 2, "insert");
    faults.fail(|s| matches!(s, Step::Append(_)));
    reopened
        .parts
        .add_part(PART, "events", "tables/events/parts/p", 2, 1)
        .unwrap_err();

    let mut reopened = bootstrap(dir.path());
    reopened.recover().unwrap();
    assert!(reopened.parts_for_op(2).unwrap().is_empty());
    assert_eq!(reopened.next_part_id().unwrap(), "000000000002");
    assert!(reopened.pending_ops().unwrap().is_empty());
}

#[test]
fn recovery_can_retry_after_the_failed_status_is_durable() {
    let dir = tempfile::tempdir().unwrap();
    let mut tables = bootstrap(dir.path());
    start(&mut tables, 1, "insert");
    add_part(&mut tables, PART, 1, 1);
    activate(&mut tables, PART, true);

    let faults = Faults::default();
    let mut interrupted = watched(dir.path(), &faults);
    faults.fail(|s| matches!(s, Step::Append(path) if path.ends_with("parts.jsonl")));
    interrupted.recover().unwrap_err();

    let mut reopened = bootstrap(dir.path());
    reopened.recover().unwrap();
    assert_eq!(active_flag(&mut reopened, 1), false);
    assert!(reopened.pending_ops().unwrap().is_empty());
    let failed = json!({"op_id": 1, "status": "failed"});
    let log = records(dir.path(), "log.jsonl");
    assert_eq!(log.iter().filter(|&record| *record == failed).count(), 1);
}

#[test]
fn finish_failed_only_resolves_the_requested_operation() {
    let dir = tempfile::tempdir().unwrap();
    let mut tables = bootstrap(dir.path());
    start(&mut tables, 1, "insert");
    start(&mut tables, 2, "insert");
    add_part(&mut tables, PART, 1, 1);
    activate(&mut tables, PART, true);
    let error = tables.finish_failed(1).unwrap_err();
    assert_eq!(error.message, "Operation 1 must be failed before cleanup");
    tables.log.set_status(1, "failed").unwrap();
    tables.finish_failed(1).unwrap();

    assert_eq!(active_flag(&mut tables, 1), false);
    let pending = tables.pending_ops().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["op_id"], 2);
    assert_eq!(tables.tracked_ops().unwrap(), ["2"]);
}

#[test]
fn bootstrap_rejects_a_missing_recovery_file_with_existing_records() {
    for filename in ["catalog.jsonl", "log.jsonl", "parts.jsonl"] {
        let dir = tempfile::tempdir().unwrap();
        bootstrap(dir.path());
        let system_dir = dir.path().join("_system");
        fs::remove_file(system_dir.join("recovery.json")).unwrap();
        JsonlFile::new(system_dir.join(filename))
            .append(&object(json!({"table": "events"})))
            .unwrap();

        let error = SystemTables::bootstrap(dir.path()).unwrap_err();
        assert_eq!(error.code, Code::DataCorrupt);
        assert!(error.message.contains("recovery.json"));
        assert!(!system_dir.join("recovery.json").exists());
    }
}

#[test]
fn clean_startup_and_writes_skip_committed_history() {
    let dir = tempfile::tempdir().unwrap();
    let mut tables = bootstrap(dir.path());
    for op_id in 1..=100 {
        let part_id = format!("{op_id:012}");
        start(&mut tables, op_id, "insert");
        add_part(&mut tables, &part_id, op_id, 1);
        activate(&mut tables, &part_id, true);
        tables.log.set_status(op_id, "committed").unwrap();
    }

    let faults = Faults::default();
    let mut reopened = watched(dir.path(), &faults);
    reopened.recover().unwrap();
    let op_id = reopened.next_op_id().unwrap();
    let part_id = reopened.next_part_id().unwrap();
    assert_eq!((op_id, part_id.as_str()), (101, "000000000101"));
    assert!(faults.seen("jsonl.").is_empty());

    start(&mut reopened, op_id, "insert");
    add_part(&mut reopened, &part_id, op_id, 1);
    activate(&mut reopened, &part_id, true);
    reopened.log.set_status(op_id, "committed").unwrap();
    let create_id = reopened.next_op_id().unwrap();
    reopened
        .log
        .start(create_id, "users", "create", None)
        .unwrap();
    reopened
        .main
        .add_table(
            "users",
            &schema(&[("id", "int")]),
            &strings(&["id"]),
            "tables/users",
            create_id,
        )
        .unwrap();
    reopened.log.set_status(create_id, "committed").unwrap();
    assert_eq!(reopened.next_op_id().unwrap(), 103);
    assert_eq!(reopened.next_part_id().unwrap(), "000000000102");
    assert!(faults.seen("jsonl.read").is_empty());
}

#[test]
fn appends_update_a_loaded_part_registry() {
    let dir = tempfile::tempdir().unwrap();
    let mut tables = bootstrap(dir.path());
    assert!(tables.parts_for_op(1).unwrap().is_empty());
    start(&mut tables, 1, "insert");
    add_part(&mut tables, PART, 1, 1);
    assert_eq!(active_flag(&mut tables, 1), false);
    activate(&mut tables, PART, true);
    assert_eq!(active_flag(&mut tables, 1), true);
}

#[test]
fn a_legacy_part_without_stats_is_active_and_readable() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();
    let columns = [("id", "int")];
    let db = open(data_dir);
    create(&db, "events", &columns, &["id"]);
    let path = format!("tables/events/parts/{PART}");
    db.with_system(|tables| {
        start(tables, 2, "insert");
        tables.parts.append(object(json!({
            "part_id": PART, "table": "events", "path": path, "active": false,
            "op_id": 2, "row_count": 1,
        })))?;
        Part::new(data_dir.join(&path), &schema(&columns))?
            .write(&strings(&["id"]), vec![vec![Value::Int(1)]])?;
        activate(tables, PART, true);
        tables.log.set_status(2, "committed")
    })
    .unwrap();
    drop(db);

    let db = open(data_dir);
    let part = db.with_system(|tables| tables.parts_for_op(2)).unwrap();
    assert_eq!(part[0]["active"], true);
    assert!(!part[0].contains_key("stats"));
    assert_eq!(rows(&db, "events"), [[Value::Int(1)]]);
}
