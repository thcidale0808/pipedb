//! Loading the fixtures of how pipedb behaves, and comparing with them. They were first recorded
//! from the Python version of pipedb.
//!
//! After an intended change of behaviour, `PIPEDB_REWRITE_FIXTURES=1 cargo test` writes what
//! differs into the fixtures. Run it until no fixture changes, run the tests without it, and
//! review the diff. A reply added or removed still fails, and has to be edited by hand.

#![allow(dead_code)] // Each test binary uses its own part of this.

pub mod server;
pub mod storage;

use std::cell::RefCell;
use std::collections::HashMap;
use std::env;
use std::fs;
use std::ops::Deref;
use std::path::{Path, PathBuf};

use serde_json::{Value as Json, json};

thread_local! {
    /// What this test found instead of a recorded value, by the address of that value.
    static CHANGED: RefCell<HashMap<usize, Json>> = RefCell::default();
}

/// Whether to rewrite the fixtures, which CI must never do.
pub fn rewriting() -> bool {
    let set = |name| env::var_os(name).is_some();
    rewrite_mode(set("PIPEDB_REWRITE_FIXTURES"), set("CI"))
}

/// [`rewriting`], given which of its variables are set.
pub fn rewrite_mode(rewrite: bool, ci: bool) -> bool {
    assert!(
        !(rewrite && ci),
        "PIPEDB_REWRITE_FIXTURES must not be set in CI"
    );
    rewrite
}

/// A loaded fixture. When it is dropped in rewrite mode, the changes are saved.
pub struct Fixture {
    path: PathBuf,
    // Boxed, so that the addresses of its values stay the same.
    value: Box<Json>,
}

impl Deref for Fixture {
    type Target = Json;

    fn deref(&self) -> &Json {
        &self.value
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let mut changed = CHANGED.take();
        if changed.is_empty() || std::thread::panicking() {
            return;
        }
        replace(&mut self.value, &mut changed);
        assert!(
            changed.is_empty(),
            "not a value of the fixture: {changed:?}"
        );
        let new = self.path.with_extension("new");
        fs::write(&new, written(&self.value)).expect("a fixture");
        fs::rename(&new, &self.path).expect("a fixture");
        eprintln!("rewrote {}", self.path.display());
    }
}

fn replace(value: &mut Json, changed: &mut HashMap<usize, Json>) {
    if let Some(new) = changed.remove(&(std::ptr::from_ref(value) as usize)) {
        *value = new;
        return;
    }
    match value {
        Json::Array(list) => list.iter_mut().for_each(|item| replace(item, changed)),
        Json::Object(map) => map.values_mut().for_each(|item| replace(item, changed)),
        _ => {}
    }
}

/// Save `new` in place of `recorded`, which is a value of the loaded fixture.
pub fn record(recorded: &Json, new: Json) {
    let address = std::ptr::from_ref(recorded) as usize;
    CHANGED.with_borrow_mut(|changed| changed.insert(address, new));
}

/// The fixture `tests/fixtures/<name>.json`.
pub fn load(name: &str) -> Fixture {
    // Refuses the variable in CI even when nothing differs.
    rewriting();
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("{name}.json"));
    load_file(path)
}

/// The fixture in any file.
pub fn load_file(path: PathBuf) -> Fixture {
    let text = fs::read_to_string(&path).expect("a fixture");
    let value = Box::new(serde_json::from_str(&text).expect("valid JSON"));
    Fixture { path, value }
}

/// A fixture's text, laid out with one line for each entry of the outer two levels of an object,
/// or of a list.
pub fn written(value: &Json) -> String {
    let text = match value {
        Json::Array(list) => {
            let lines: Vec<String> = list.iter().map(compact).collect();
            format!("[\n{}\n]", lines.join(",\n"))
        }
        _ => dump(value, 0),
    };
    text + "\n"
}

fn dump(value: &Json, depth: usize) -> String {
    let (start, items, end): (_, Vec<String>, _) = match value {
        Json::Object(map) if depth < 2 && !map.is_empty() => (
            "{",
            map.iter()
                .map(|(key, item)| format!("{}:{}", compact(&json!(key)), dump(item, depth + 1)))
                .collect(),
            "}",
        ),
        Json::Array(list) if depth < 2 && !list.is_empty() => (
            "[",
            list.iter().map(|item| dump(item, depth + 1)).collect(),
            "]",
        ),
        _ => return compact(value),
    };
    format!("{start}\n{}\n{end}", items.join(",\n"))
}

/// JSON on one line, in ASCII as Python writes it.
fn compact(value: &Json) -> String {
    let mut text = String::new();
    for c in value.to_string().chars() {
        if c < '\u{7f}' {
            text.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                text.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    text
}

/// Assert that two JSON values are the same, reading numbers as [`normalized`] does. In rewrite
/// mode, save `actual` in place of `expected` instead.
pub fn assert_same(actual: &Json, expected: &Json, context: &str) {
    if !same(actual, expected) && rewriting() {
        record(expected, actual.clone());
    } else {
        assert_unchanged(actual, expected, context);
    }
}

/// [`assert_same`] for a test that only reads what another test records.
pub fn assert_unchanged(actual: &Json, expected: &Json, context: &str) {
    assert!(
        same(actual, expected),
        "{context}\n  expected: {expected}\n    actual: {actual}"
    );
}

pub fn same(actual: &Json, expected: &Json) -> bool {
    normalized(actual) == normalized(expected)
}

/// Floats by value, as Python and Rust spell some differently, such as `1e+16`. An integer still
/// differs from a float, and `-0.0` from `0.0`.
fn normalized(value: &Json) -> Json {
    match value {
        Json::Number(number) if number.is_f64() => {
            json!({"float": format!("{:?}", number.as_f64().unwrap())})
        }
        Json::Array(list) => list.iter().map(normalized).collect(),
        Json::Object(map) => map
            .iter()
            .map(|(key, item)| (key.clone(), normalized(item)))
            .collect(),
        _ => value.clone(),
    }
}

pub fn text(value: &Json) -> &str {
    value.as_str().expect("a string")
}

pub fn list(value: &Json) -> &[Json] {
    value.as_array().expect("a list")
}

pub fn entries(value: &Json) -> impl Iterator<Item = (&String, &Json)> {
    value.as_object().expect("an object").iter()
}
