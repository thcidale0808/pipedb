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
    assert_eq!(list(&replies).len(), expected.len(), "{name}");
    for (index, (actual, expected)) in list(&replies).iter().zip(expected).enumerate() {
        let command = match index {
            0 => "open".to_string(),
            _ => commands[index - 1].to_string(),
        };
        assert_same(actual, expected, &format!("{name}: {command}"));
    }
    area
}

/// Runs of equal rows as `[row, count]`, with each long string as `[character, count]`.
fn row_runs(rows: &[Json]) -> Json {
    let short = |value: &Json| match value.as_str() {
        Some(text) if text.chars().count() > 100 => {
            let characters: Vec<char> = text.chars().collect();
            let runs = characters.chunk_by(|a, b| a == b);
            runs.map(|run| json!([run[0].to_string(), run.len()]))
                .collect()
        }
        _ => value.clone(),
    };
    rows.chunk_by(|a, b| a == b)
        .map(|run| {
            let row: Json = list(&run[0]).iter().map(short).collect();
            json!([row, run.len()])
        })
        .collect()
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
        let rows = row_runs(list(&scanned[1]["ok"]));
        assert_same(&rows, &case["rows"], &format!("{name}: rows"));
    }
}
