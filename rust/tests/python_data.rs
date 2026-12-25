//! Data directories as the Python version of pipedb wrote them, kept byte for byte.
//!
//! `python_data/written_by_python.json` is not a fixture: nothing rewrites it, so a change of
//! format cannot quietly stop these directories from opening. Never regenerate it from Rust.

mod fixture;

use serde_json::{Value as Json, json};

use fixture::storage::{Area, restore};
use fixture::{assert_unchanged, list, text};

fn recorded() -> Json {
    serde_json::from_str(include_str!("python_data/written_by_python.json")).expect("valid JSON")
}

#[test]
fn a_data_directory_written_by_python_is_read_and_extended() {
    let recorded = recorded();
    let area = Area::new();
    restore(&area.data_dir(), &recorded["image"]);
    let scans = list(&recorded["scans"]);
    assert!(!scans.is_empty());
    for scan in scans {
        let replies = area.run(std::slice::from_ref(&scan[0]));
        assert_unchanged(&replies[1], &scan[1], &scan[0].to_string());
    }

    let insert = json!({"op": "insert", "table": "events",
        "columns": ["ts", "user", "score", "ok"], "rows": [[1, "new", 1, true]]});
    let scan = json!({"op": "scan", "table": "events"});
    let rows = |reply: &Json| list(&reply["ok"]).len();
    let before = rows(&area.run(std::slice::from_ref(&scan))[1]);
    let extended = area.run(&[insert, scan]);
    assert!(extended[1]["ok"].is_u64(), "{extended}");
    assert_eq!(rows(&extended[2]), before + 1);
}

#[test]
fn an_operation_that_python_left_unfinished_is_recovered() {
    let recorded = recorded();
    let cases = list(&recorded["interrupted"]);
    assert!(!cases.is_empty());
    for case in cases {
        let area = Area::new();
        restore(&area.data_dir(), &case["crashed"]);
        let replies = area.run(list(&case["retry"]));
        assert_unchanged(&replies, &case["replies"], text(&case["name"]));
    }
}
