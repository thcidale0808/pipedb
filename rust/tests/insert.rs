//! Inserting rows, from statements and CSV files.

mod common;

use std::fs;
use std::path::{Path, PathBuf};

use common::*;
use pipedb::core::database::Database;
use pipedb::core::hooks::Step;
use pipedb::core::part::Part;
use pipedb::error::{Code, CsvFailure};
use pipedb::types::{Input, Row, Value};
use serde_json::{Value as Json, json};

const SCHEMA: [(&str, &str); 3] = [("ts", "int"), ("user", "str"), ("score", "float")];
const COLUMNS: [&str; 3] = ["ts", "user", "score"];

fn events(data_dir: &Path) -> Database {
    let db = open(data_dir);
    create(&db, "events", &SCHEMA, &["ts"]);
    db
}

fn row(ts: i64, user: &str, score: f64) -> Row {
    vec![int(ts), text(user), Value::Float(score)]
}

fn input(row: Row) -> Input {
    Input::List(row.iter().map(Input::from).collect())
}

fn csv_file(data_dir: &Path, contents: &str) -> PathBuf {
    let path = data_dir.join("events.csv");
    fs::write(&path, contents).unwrap();
    path
}

fn parts_of(db: &Database, op_id: u64) -> Vec<Json> {
    db.with_system(|system| system.parts_for_op(op_id))
        .unwrap()
        .into_iter()
        .map(Json::Object)
        .collect()
}

fn read_part(data_dir: &Path, part: &Json) -> Vec<Row> {
    let path = data_dir.join(part["path"].as_str().unwrap());
    Part::new(path, &schema(&SCHEMA)).unwrap().read().unwrap()
}

#[test]
fn insert_requires_a_visible_table() {
    for pending_create in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        if pending_create {
            let db = open(dir.path());
            db.with_system(|system| {
                let op_id = system.next_op_id()?;
                system.log.start(op_id, "events", "create", None)?;
                system.main.add_table(
                    "events",
                    &schema(&SCHEMA),
                    &strings(&["ts"]),
                    "tables/events",
                    op_id,
                )
            })
            .unwrap();
        }
        let error = open(dir.path())
            .insert_from_statement("events", &strings(&COLUMNS), &[row(1, "alice", 1.0)])
            .unwrap_err();
        assert_eq!(error.code, Code::TableNotFound);
        assert_eq!(error.message, "Table 'events' does not exist");
    }
}

#[test]
fn an_invalid_insert_leaves_the_system_files_unchanged() {
    let good = || input(row(1, "alice", 1.0));
    let two = || Input::List(vec![Input::Int(1), Input::Str("alice".into())]);
    let cases: [(&[&str], Vec<Input>, Code); 7] = [
        (&["ts", "user"], vec![two()], Code::SchemaInvalid),
        (
            &["ts", "user", "score", "extra"],
            vec![good()],
            Code::SchemaInvalid,
        ),
        (
            &["ts", "user", "score", "ts"],
            vec![good()],
            Code::SchemaInvalid,
        ),
        (&COLUMNS, vec![two()], Code::ValueInvalid),
        (
            &COLUMNS,
            vec![
                good(),
                Input::List(vec![
                    Input::Str("bad".into()),
                    Input::Str("bob".into()),
                    Input::Float(2.0),
                ]),
            ],
            Code::ValueInvalid,
        ),
        (
            &COLUMNS,
            vec![input(row(1, "alice", f64::NAN))],
            Code::ValueInvalid,
        ),
        (&COLUMNS, vec![], Code::ValueInvalid),
    ];
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let before = system_files(dir.path());
    for (columns, values, code) in cases {
        let error = db
            .insert_inputs("events", &strings(columns), &values)
            .unwrap_err();
        assert_eq!(error.code, code, "{}", error.message);
        assert_eq!(system_files(dir.path()), before);
    }
}

#[test]
fn a_row_that_is_not_a_tuple_or_list_inserts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "pair", &[("a", "int"), ("b", "int")], &["a"]);
    let good = Input::List(vec![Input::Int(1), Input::Int(2)]);
    for (bad, name) in [
        (Input::Str("xy".into()), "str"),
        (Input::Dict, "dict"),
        (Input::None, "NoneType"),
        (Input::Int(7), "int"),
    ] {
        let error = db
            .insert_inputs("pair", &strings(&["a", "b"]), &[good.clone(), bad])
            .unwrap_err();
        assert_eq!(
            error.message,
            format!("Row must be a tuple or list, got {name}")
        );
        assert!(rows(&db, "pair").is_empty());
    }
}

#[test]
fn an_insert_commits_one_part_in_stable_sort_order() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();
    let db = events(data_dir);
    let reordered = |user: &str, score: i64, ts: i64| vec![text(user), int(score), int(ts)];
    let op_id = insert(
        &db,
        "events",
        &["user", "score", "ts"],
        &[
            reordered("alice", 2, 3),
            reordered("bob", 1, 1),
            reordered("carol", 3, 3),
        ],
    );

    assert_eq!(op_id, 2);
    assert_eq!(
        records(data_dir, "log.jsonl")[2..],
        [
            json!({
                "op_id": op_id, "table": "events", "operation": "insert", "status": "pending",
                "source": {"kind": "statement"},
            }),
            json!({"op_id": op_id, "status": "committed"}),
        ]
    );
    let part = json!({
        "part_id": "000000000001", "table": "events",
        "path": "tables/events/parts/000000000001", "op_id": op_id, "active": true,
        "row_count": 3, "stats": {"min": [1], "max": [3]},
    });
    assert_eq!(parts_of(&db, op_id), std::slice::from_ref(&part));
    assert_eq!(recovery_state(data_dir)["entries"], json!({}));
    assert_eq!(
        read_part(data_dir, &part),
        [
            row(1, "bob", 1.0),
            row(3, "alice", 2.0),
            row(3, "carol", 3.0)
        ]
    );
}

#[test]
fn part_stats_match_the_sorted_rows() {
    let users = [(1, "bob"), (5, "alice"), (2, "alice"), (3, "bob")];
    for from_csv in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = open(dir.path());
        create(&db, "events", &SCHEMA, &["user", "ts"]);
        let op_ids = if from_csv {
            let lines: String = users
                .iter()
                .map(|(t, u)| format!("{t},{u},1.0\n"))
                .collect();
            let path = csv_file(dir.path(), &format!("ts,user,score\n{lines}"));
            db.insert_from_file("events", &path, 2).unwrap()
        } else {
            let rows: Vec<Row> = users.iter().map(|&(t, u)| row(t, u, 1.0)).collect();
            vec![insert(&db, "events", &COLUMNS, &rows)]
        };
        assert_eq!(op_ids.len(), if from_csv { 2 } else { 1 });
        drop(db);

        let db = open(dir.path());
        for op_id in op_ids {
            let part = parts_of(&db, op_id).remove(0);
            let sorted = read_part(dir.path(), &part);
            let key = |row: &Row| json!([row[1].to_json(), row[0].to_json()]);
            assert_eq!(
                part["stats"],
                json!({"min": key(&sorted[0]), "max": key(sorted.last().unwrap())})
            );
        }
    }
}

#[test]
fn two_inserts_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let first = insert(&db, "events", &COLUMNS, &[row(2, "alice", 1.0)]);
    let second = insert(&db, "events", &COLUMNS, &[row(1, "bob", 2.0)]);
    assert!(first < second);
    drop(db);

    let db = open(dir.path());
    let first_part = parts_of(&db, first).remove(0);
    let second_part = parts_of(&db, second).remove(0);
    assert_ne!(first_part["part_id"], second_part["part_id"]);
    assert_eq!(first_part["active"], true);
    assert_eq!(second_part["active"], true);
    assert_eq!(read_part(dir.path(), &first_part), [row(2, "alice", 1.0)]);
    assert_eq!(read_part(dir.path(), &second_part), [row(1, "bob", 2.0)]);
}

#[test]
fn a_failed_part_write_or_commit_deactivates_the_part_and_keeps_its_files() {
    let points: [fn(&Step<'_>) -> bool; 2] = [
        |s| matches!(s, Step::PartWritten(_)),
        |s| matches!(s, Step::Committing(_)),
    ];
    for point in points {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        drop(events(data_dir));
        let faults = Faults::default();
        let db = faults.open(data_dir);
        faults.fail(point);
        let error = db
            .insert_from_statement("events", &strings(&COLUMNS), &[row(1, "alice", 1.0)])
            .unwrap_err();
        assert_eq!(error.message, "interrupted");

        let op = records(data_dir, "log.jsonl").pop().unwrap();
        assert_eq!(op["status"], "failed");
        let part = parts_of(&db, op["op_id"].as_u64().unwrap()).remove(0);
        assert_eq!(part["active"], false);
        assert!(part.get("stats").is_none());
        assert_eq!(read_part(data_dir, &part), [row(1, "alice", 1.0)]);
        assert_eq!(recovery_state(data_dir)["entries"], json!({}));
        assert!(rows(&db, "events").is_empty());
    }
}

#[test]
fn a_closed_database_cannot_insert() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    db.close();
    let error = db
        .insert_from_statement("events", &strings(&COLUMNS), &[row(1, "alice", 1.0)])
        .unwrap_err();
    assert_eq!(error.code, Code::Locked);
}

#[test]
fn an_invalid_csv_header_leaves_the_system_files_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let before = system_files(dir.path());
    for header in ["", "ts,user", "ts,user,score,extra", "ts,user,ts"] {
        let path = csv_file(dir.path(), &format!("{header}\n"));
        let error = db.insert_from_file("events", &path, 10).unwrap_err();
        assert_eq!(error.code, Code::SchemaInvalid);
        assert_eq!(system_files(dir.path()), before);
    }
}

#[test]
fn csv_commits_sorted_chunks_with_reordered_columns() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();
    let db = events(data_dir);
    let lines: String = (1..=25).rev().map(|i| format!("alice,1,{i}\n")).collect();
    let path = csv_file(data_dir, &format!("user,score,ts\n{lines}"));
    let op_ids = db.insert_from_file("events", &path, 10).unwrap();

    assert_eq!(op_ids, [2, 3, 4]);
    let log = &records(data_dir, "log.jsonl")[2..];
    let ranges = [(16, 25), (6, 15), (1, 5)];
    for (chunk, (&op_id, (low, high))) in op_ids.iter().zip(ranges).enumerate() {
        assert_eq!(
            log[2 * chunk]["source"],
            json!({
                "kind": "csv", "path": path.to_str().unwrap(), "chunk": chunk,
                "rows": [chunk * 10, ((chunk + 1) * 10).min(25)],
            })
        );
        assert_eq!(
            log[2 * chunk + 1],
            json!({"op_id": op_id, "status": "committed"})
        );
        let part = parts_of(&db, op_id).remove(0);
        assert_eq!(part["active"], true);
        let expected: Vec<Row> = (low..=high).map(|i| row(i, "alice", 1.0)).collect();
        assert_eq!(read_part(data_dir, &part), expected);
    }
}

#[test]
fn a_bad_csv_row_preserves_only_the_earlier_chunks() {
    for bad in ["bad,alice,1", "5,alice"] {
        let dir = tempfile::tempdir().unwrap();
        let db = events(dir.path());
        let path = csv_file(
            dir.path(),
            &format!(
                "ts,user,score\n1,\"alice\nsmith\",1\n2,bob,2\n3,carol,3\n4,dan,4\n\
                 5,eve,5\n{bad}\n7,frank,7\n8,grace,8\n"
            ),
        );
        let error = db.insert_from_file("events", &path, 2).unwrap_err();
        assert_eq!(error.code, Code::ValueInvalid);
        let failure = CsvFailure {
            op_ids: vec![2, 3],
            chunk: 2,
            row: Some(6),
        };
        assert_eq!(error.csv, Some(failure));
        let log: Vec<(Json, Json)> = records(dir.path(), "log.jsonl")[2..]
            .iter()
            .map(|r| (r["op_id"].clone(), r["status"].clone()))
            .collect();
        let expected = [
            (2, "pending"),
            (2, "committed"),
            (3, "pending"),
            (3, "committed"),
        ];
        assert_eq!(log, expected.map(|(id, status)| (json!(id), json!(status))));
    }
}

#[test]
fn a_csv_part_write_failure_fails_the_chunk() {
    let dir = tempfile::tempdir().unwrap();
    drop(events(dir.path()));
    let faults = Faults::default();
    let db = faults.open(dir.path());
    faults.fail(|s| matches!(s, Step::PartWritten(_)));
    let path = csv_file(dir.path(), "ts,user,score\n1,alice,1\n");
    let error = db.insert_from_file("events", &path, 10).unwrap_err();

    assert_eq!(error.code, Code::PartWriteFailed);
    assert_eq!(
        error.to_string(),
        "[PART_WRITE_FAILED] Could not commit CSV Chunk"
    );
    let failure = CsvFailure {
        op_ids: vec![],
        chunk: 0,
        row: None,
    };
    assert_eq!(error.csv, Some(failure));
    let op = records(dir.path(), "log.jsonl").pop().unwrap();
    assert_eq!(op["status"], "failed");
    let part = parts_of(&db, op["op_id"].as_u64().unwrap()).remove(0);
    assert_eq!(part["active"], false);
}

#[test]
fn a_header_only_csv_logs_no_operations() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let before = system_files(dir.path());
    let path = csv_file(dir.path(), "ts,user,score\n");
    assert!(db.insert_from_file("events", &path, 10).unwrap().is_empty());
    assert_eq!(system_files(dir.path()), before);
}

#[test]
fn a_zero_chunk_size_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = events(dir.path());
    let error = db
        .insert_from_file("events", Path::new("unused.csv"), 0)
        .unwrap_err();
    assert_eq!(error.to_string(), "Chunk size must be at least 1");
}
