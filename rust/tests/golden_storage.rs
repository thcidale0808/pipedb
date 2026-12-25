//! Replays what the Python version replies to each command on a data directory.

mod fixture;

use fixture::storage::Area;
use fixture::{assert_same, list, load};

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
}

#[test]
fn commands_answer_and_write_as_recorded() {
    check_commands("storage_workload");
}
