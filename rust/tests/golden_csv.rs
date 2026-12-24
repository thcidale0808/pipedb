//! Replays how the Python version reads CSV files: what each field parses to, and which chunk
//! fails.

mod fixture;

use serde_json::{Value as Json, json};

use fixture::storage::Area;
use fixture::{assert_same, list, load};

/// Run a case's commands on a new directory with `files`, and compare the replies.
fn check(case: &Json, files: &Json, name: &str) -> Area {
    let area = Area::new();
    area.write_files(files);
    let commands = list(&case["commands"]);
    let replies = area.run(commands);
    let expected = list(&case["replies"]);
    // Where a case counts rows instead, it has no reply for the last scan.
    assert!(list(&replies).len() >= expected.len() && !expected.is_empty());
    for (index, (actual, expected)) in list(&replies).iter().zip(expected).enumerate() {
        let command = match index {
            0 => "open".to_string(),
            _ => commands[index - 1].to_string(),
        };
        assert_same(actual, expected, &format!("{name}: {command}"));
    }
    assert_eq!(list(&replies).len(), commands.len() + 1, "{name}");
    area
}

#[test]
fn fields_parse_as_recorded() {
    let recorded = load("csv_fields");
    for column_type in ["int", "float", "str", "bool"] {
        let case = &recorded[column_type];
        check(case, &case["files"], column_type);
    }
}

#[test]
fn random_text_parses_as_recorded() {
    let recorded = load("csv_random");
    check(&recorded, &recorded["files"], "random text");
}

#[test]
fn failures_report_the_same_chunk() {
    let recorded = load("csv_failures");
    for chunk_size in ["1", "3", "700"] {
        let case = &recorded["cases"][chunk_size];
        let name = format!("chunk size {chunk_size}");
        let area = check(case, &recorded["files"], &name);
        let scanned = area.run(&[json!({"op": "scan", "table": "events"})]);
        let rows = list(&scanned[1]["ok"]).len() as u64;
        assert_eq!(Some(rows), case["rows"].as_u64(), "{name}");
    }
}
