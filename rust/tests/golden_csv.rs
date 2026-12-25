//! Replays how the Python version reads CSV files: what each field parses to.

mod fixture;

use serde_json::Value as Json;

use fixture::storage::Area;
use fixture::{assert_same, list, load};

/// Run a case's commands on a new directory with `files`, and compare the replies.
fn check(case: &Json, files: &Json, name: &str) {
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
