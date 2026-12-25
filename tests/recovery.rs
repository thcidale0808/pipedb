//! Recovery of interrupted Operations when the Database opens.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;

use common::*;
use pipedb::core::database::Database;
use pipedb::core::hooks::Step;
use pipedb::core::part::Part;
use serde_json::{Value as Json, json};

const COLUMNS: [(&str, &str); 2] = [("id", "int"), ("name", "str")];

fn insert_row(db: &Database) -> u64 {
    insert(
        db,
        "events",
        &["id", "name"],
        &[vec![int(1), text("alice")]],
    )
}

fn statuses(data_dir: &Path) -> BTreeMap<u64, String> {
    records(data_dir, "log.jsonl")
        .iter()
        .map(|record| {
            let status = record["status"].as_str().unwrap().to_owned();
            (record["op_id"].as_u64().unwrap(), status)
        })
        .collect()
}

fn parts_of(db: &Database, op_id: u64) -> Vec<Json> {
    db.with_system(|system| system.parts_for_op(op_id))
        .unwrap()
        .into_iter()
        .map(Json::Object)
        .collect()
}

fn pending(db: &Database) -> usize {
    db.with_system(|system| system.pending_ops()).unwrap().len()
}

/// The step to crash at, the Operation's status once recovered (None if it is never logged),
/// whether its Part is registered, and how many of its column files are written.
type Case = (fn(&Step<'_>) -> bool, Option<&'static str>, bool, usize);

#[test]
fn statement_insert_recovers() {
    let cases: [(&str, Case); 8] = [
        (
            "recovery.start",
            (|s| matches!(s, Step::RecoveryStarted), None, false, 0),
        ),
        (
            "log.start",
            (
                |s| matches!(s, Step::OperationStarted),
                Some("failed"),
                false,
                0,
            ),
        ),
        (
            "recovery.add_part",
            (
                |s| matches!(s, Step::RecoveryPartAdded),
                Some("failed"),
                false,
                0,
            ),
        ),
        (
            "parts.add_part",
            (|s| matches!(s, Step::PartAdded), Some("failed"), true, 0),
        ),
        (
            "write_column",
            (
                |s| matches!(s, Step::ColumnWritten(_)),
                Some("failed"),
                true,
                1,
            ),
        ),
        (
            "Part.write",
            (
                |s| matches!(s, Step::PartWritten(_)),
                Some("failed"),
                true,
                2,
            ),
        ),
        (
            "parts.set_active",
            (
                |s| matches!(s, Step::PartActivated(_, true)),
                Some("failed"),
                true,
                2,
            ),
        ),
        (
            "recovery.clear",
            (
                |s| matches!(s, Step::ClearingRecovery(_)),
                Some("committed"),
                true,
                2,
            ),
        ),
    ];

    for (point, (matches, status, part_registered, column_count)) in cases {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let faults = Faults::default();
        let db = faults.open(data_dir);
        create(&db, "events", &COLUMNS, &["id"]);
        let previous_op = insert_row(&db);
        let previous_part = parts_of(&db, previous_op).remove(0);
        let (op_id, part_id) = db
            .with_system(|system| Ok((system.next_op_id()?, system.next_part_id()?)))
            .unwrap();
        let part_dir = data_dir.join("tables/events/parts").join(&part_id);
        faults.crash(matches);
        crashes(|| insert_row(&db));
        drop(db);

        let before = tree(data_dir);
        let written = before
            .iter()
            .filter(|path| path.parent() == Some(&part_dir))
            .count();
        assert_eq!(written, column_count, "{point}");
        assert_eq!(part_dir.is_dir(), column_count > 0, "{point}");
        let entry = &recovery_state(data_dir)["entries"][op_id.to_string()];
        let part_tracked = part_registered || point == "recovery.add_part";
        assert_eq!(
            entry["parts"].as_object().unwrap().contains_key(&part_id),
            part_tracked,
            "{point}"
        );
        let flags: Vec<Json> = records(data_dir, "parts.jsonl")
            .into_iter()
            .filter(|record| record["part_id"] == part_id.as_str())
            .map(|record| record["active"].clone())
            .collect();
        let expected_flags = match point {
            "parts.set_active" | "recovery.clear" => vec![json!(false), json!(true)],
            _ if part_registered => vec![json!(false)],
            _ => vec![],
        };
        assert_eq!(flags, expected_flags, "{point}");
        let logged = statuses(data_dir).get(&op_id).cloned();
        let expected = status.map(|status| match status {
            "failed" => "pending",
            status => status,
        });
        assert_eq!(logged.as_deref(), expected, "{point}");

        let db = open(data_dir);
        assert_eq!(tree(data_dir), before, "{point}");
        let recovered = statuses(data_dir).get(&op_id).cloned();
        assert_eq!(recovered.as_deref(), status, "{point}");
        assert_eq!(pending(&db), 0);
        assert_eq!(recovery_state(data_dir)["entries"], json!({}));
        assert_eq!(
            parts_of(&db, previous_op),
            std::slice::from_ref(&previous_part)
        );
        let parts = parts_of(&db, op_id);
        if part_registered {
            assert_eq!(parts.len(), 1, "{point}");
            let committed = status == Some("committed");
            assert_eq!(parts[0]["active"], committed, "{point}");
            assert_eq!(parts[0].get("stats").is_some(), committed, "{point}");
        } else {
            assert!(parts.is_empty(), "{point}");
        }

        let new_op = insert_row(&db);
        let new_part = parts_of(&db, new_op).remove(0);
        // A crash before the Operation is logged leaves its ID used all the same.
        assert!(new_op > op_id);
        // The Part ID is used only once the recovery intent records it.
        let last_part_id = if part_tracked {
            &part_id
        } else {
            previous_part["part_id"].as_str().unwrap()
        };
        assert!(new_part["part_id"].as_str().unwrap() > last_part_id);
        assert_eq!(new_part["active"], true);
        assert_eq!(statuses(data_dir)[&new_op], "committed");
    }
}

#[test]
fn create_recovers() {
    let points: [fn(&Step<'_>) -> bool; 3] = [
        |s| matches!(s, Step::OperationStarted),
        |s| matches!(s, Step::TableAdded),
        |s| matches!(s, Step::TableDirCreated(_)),
    ];
    for (index, point) in points.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let faults = Faults::default();
        let db = faults.open(data_dir);
        let op_id = db.with_system(|system| system.next_op_id()).unwrap();
        faults.crash(point);
        crashes(|| create(&db, "events", &COLUMNS, &["id"]));
        drop(db);

        let before = tree(data_dir);
        assert_eq!(data_dir.join("tables/events/parts").is_dir(), index == 2);
        assert_eq!(statuses(data_dir)[&op_id], "pending");

        let db = open(data_dir);
        assert_eq!(tree(data_dir), before);
        assert_eq!(statuses(data_dir)[&op_id], "failed");
        assert_eq!(pending(&db), 0);
        let tables = db.with_system(|system| system.committed_tables()).unwrap();
        assert!(tables.is_empty());
        assert_eq!(recovery_state(data_dir)["entries"], json!({}));

        let retry = create(&db, "events", &COLUMNS, &["id"]);
        let tables = db.with_system(|system| system.committed_tables()).unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0]["op_id"], retry);
        assert!(retry > op_id);
        assert_eq!(statuses(data_dir)[&retry], "committed");
    }
}

#[test]
fn csv_insert_recovers_only_the_interrupted_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();
    let csv_path = data_dir.join("events.csv");
    fs::write(&csv_path, "id,name\n1,alice\n2,bob\n3,carol\n").unwrap();
    let faults = Faults::default();
    let db = faults.open(data_dir);
    create(&db, "events", &COLUMNS, &["id"]);
    faults.crash(|s| matches!(s, Step::PartActivated("000000000002", true)));
    crashes(|| db.insert_from_file("events", &csv_path, 1));
    drop(db);

    let before = tree(data_dir);
    let db = open(data_dir);
    assert_eq!(tree(data_dir), before);
    let chunks: Vec<Json> = records(data_dir, "log.jsonl")
        .into_iter()
        .filter(|record| record["operation"] == "insert")
        .collect();
    let numbers: Vec<&Json> = chunks.iter().map(|r| &r["source"]["chunk"]).collect();
    assert_eq!(numbers, [0, 1]);
    let first = chunks[0]["op_id"].as_u64().unwrap();
    let interrupted = chunks[1]["op_id"].as_u64().unwrap();
    assert_eq!(statuses(data_dir)[&first], "committed");
    assert_eq!(statuses(data_dir)[&interrupted], "failed");
    let first_part = parts_of(&db, first).remove(0);
    let interrupted_part = parts_of(&db, interrupted).remove(0);
    assert_eq!(first_part["active"], true);
    assert_eq!(first_part["stats"], json!({"min": [1], "max": [1]}));
    assert_eq!(interrupted_part["active"], false);
    assert!(interrupted_part.get("stats").is_none());
    assert_eq!(
        records(data_dir, "parts.jsonl").last().unwrap(),
        &json!({"part_id": interrupted_part["part_id"], "active": false, "stats": null})
    );
    let read = |part: &Json| {
        let path = data_dir.join(part["path"].as_str().unwrap());
        Part::new(path, &schema(&COLUMNS)).unwrap().read().unwrap()
    };
    assert_eq!(read(&first_part), [[int(1), text("alice")]]);
    assert_eq!(read(&interrupted_part), [[int(2), text("bob")]]);
    assert_eq!(pending(&db), 0);
    assert_eq!(recovery_state(data_dir)["entries"], json!({}));
}

#[test]
fn a_torn_system_table_tail_is_ignored_on_reopen() {
    for filename in ["catalog.jsonl", "log.jsonl", "parts.jsonl"] {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let db = open(data_dir);
        create(&db, "events", &COLUMNS, &["id"]);
        let original_op = insert_row(&db);
        drop(db);

        let path = data_dir.join("_system").join(filename);
        let original = fs::read(&path).unwrap();
        let torn_tail: &[u8] = b"{\"torn\":";
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(torn_tail).unwrap();

        let db = open(data_dir);
        let tables = db.with_system(|system| system.committed_tables()).unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(pending(&db), 0);
        assert_eq!(parts_of(&db, original_op)[0]["active"], true);
        let new_op = insert_row(&db);
        assert_eq!(parts_of(&db, new_op)[0]["active"], true);
        assert_eq!(statuses(data_dir)[&new_op], "committed");
        if filename == "catalog.jsonl" {
            create(&db, "other_events", &COLUMNS, &["id"]);
        }
        drop(db);

        let contents = fs::read(&path).unwrap();
        assert!(contents.starts_with(&original));
        assert!(contents.ends_with(b"\n"));
        assert!(!contents.windows(torn_tail.len()).any(|w| w == torn_tail));
    }
}
