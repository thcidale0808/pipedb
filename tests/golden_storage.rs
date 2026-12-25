//! Replays what the Python version does with a data directory: the reply to each command and the
//! files it leaves.

mod fixture;

use std::path::Path;

use fixture::storage::{Area, assert_files, contents, hex, unhex};
use fixture::{assert_same, list, load, text};

/// Run the recorded commands on a new directory, then compare the replies and the files.
fn check_commands(name: &str) {
    let recorded = load(name);
    let area = Area::new();
    area.write_files(&recorded["files"]);
    let commands = list(&recorded["commands"]);
    let replies = area.run(commands);
    let expected = list(&recorded["replies"]);
    assert_eq!(list(&replies).len(), expected.len(), "{name}");
    for (index, (actual, expected)) in list(&replies).iter().zip(expected).enumerate() {
        let command = match index {
            0 => "open".to_string(),
            _ => commands[index - 1].to_string(),
        };
        assert_same(actual, expected, &format!("{name}: {command}"));
    }
    let written = format!("{name}: the files written");
    assert_files(&area.data_dir(), &recorded["image"], &written);
}

#[test]
fn commands_answer_and_write_as_recorded() {
    check_commands("storage_workload");
}

#[test]
fn invalid_statements_are_refused_as_recorded() {
    check_commands("storage_invalid");
}

#[test]
fn a_column_file_that_is_not_one_whole_stream_is_damaged() {
    let recorded = load("storage_workload");
    let (name, entry) = recorded["image"]
        .as_object()
        .unwrap()
        .iter()
        .find(|(name, _)| name.ends_with(".col"))
        .unwrap();
    let read = |data: &[u8]| {
        let image = serde_json::json!({name: {"hex": hex(data)}});
        contents(Path::new("/tmp/db"), &image)[name].clone()
    };
    let clean = unhex(text(&entry["hex"]));
    assert!(read(&clean).is_array(), "{}", read(&clean));
    for damaged in [
        [&clean[..], b"x"].concat(),         // trailing bytes
        [&clean[..], &clean[14..]].concat(), // a second stream
        clean[..clean.len() - 1].to_vec(),   // a truncated stream
    ] {
        assert_eq!(
            read(&damaged),
            serde_json::json!({"damaged": hex(&damaged)})
        );
    }
}
