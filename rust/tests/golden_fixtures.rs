//! The rewrite mode: what it writes, and when it refuses.

mod fixture;

use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};

use serde_json::json;

use fixture::{load, load_file, record, rewrite_mode, written};

const NESTED: &str = "{\n\"cases\":[\n{\"reply\":[1,\"é\"],\"name\":\"a\"},\n\
                      {\"reply\":[1,\"é\"],\"name\":\"b\"}\n]\n}\n";

/// A temporary file that holds [`NESTED`] as the fixtures write it.
fn nested() -> (tempfile::TempDir, PathBuf, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested.json");
    let text = written(&serde_json::from_str(NESTED).unwrap());
    fs::write(&path, &text).unwrap();
    (dir, path, text)
}

#[test]
fn a_recorded_change_replaces_only_that_value() {
    let (_dir, path, before) = nested();
    let fixture = load_file(path.clone());
    record(&fixture["cases"][1]["reply"][0], json!(2));
    drop(fixture);
    // The same value in the first case stays as it was.
    let (first, second) = before.split_at(before.rfind("[1,").unwrap());
    let expected = format!("{first}{}", second.replacen("[1,", "[2,", 1));
    assert_eq!(fs::read_to_string(path).unwrap(), expected);
}

#[test]
fn a_change_to_a_value_outside_the_fixture_leaves_the_file() {
    let (_dir, path, before) = nested();
    let fixture = load_file(path.clone());
    let elsewhere = json!(1);
    record(&elsewhere, json!(2));
    let dropped = catch_unwind(AssertUnwindSafe(|| drop(fixture)));
    assert!(dropped.is_err());
    assert_eq!(fs::read_to_string(path).unwrap(), before);
}

#[test]
fn the_rewrite_mode_is_opt_in() {
    assert!(rewrite_mode(true, false));
    assert!(!rewrite_mode(false, false));
    assert!(!rewrite_mode(false, true));
}

#[test]
#[should_panic(expected = "must not be set in CI")]
fn the_rewrite_mode_is_refused_in_ci() {
    rewrite_mode(true, true);
}

#[test]
fn a_loaded_fixture_is_written_back_as_it_was() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut seen = 0;
    for entry in fs::read_dir(fixtures).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let name = path.file_stem().unwrap().to_str().unwrap();
        let recorded = fs::read_to_string(&path).unwrap();
        assert!(written(&load(name)) == recorded, "{name}");
        seen += 1;
    }
    assert!(seen > 0);
}
