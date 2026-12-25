//! Replays `tests/fixtures/demo.json`: what `pipedb demo` prints.

mod fixture;

use std::process::Command;

use serde_json::Value as Json;

use fixture::{assert_same, load, text};

#[test]
fn the_demo_prints_the_system_tables() {
    let output = Command::new(env!("CARGO_BIN_EXE_pipedb"))
        .arg("demo")
        .output()
        .expect("pipedb runs");
    assert!(output.status.success());
    let line = |line: &str| {
        if !line.starts_with('{') {
            return Json::from(line);
        }
        let mut entry: Json = serde_json::from_str(line).unwrap();
        // The demo's CSV file is in a temporary directory.
        if let Some(path) = entry.pointer_mut("/source/path") {
            let name = text(path).rsplit('/').next().unwrap().to_string();
            *path = Json::from(name);
        }
        entry
    };
    let printed: Json = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(line)
        .collect();
    assert_same(&printed, &load("demo"), "pipedb demo");
}
