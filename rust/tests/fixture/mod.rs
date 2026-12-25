//! Loading the fixtures of what the Python version does, and comparing with them.

#![allow(dead_code)] // Each test binary uses its own part of this.

pub mod server;
pub mod storage;

use std::fs;
use std::path::Path;

use serde_json::{Value as Json, json};

/// The fixture `tests/fixtures/<name>.json`.
pub fn load(name: &str) -> Json {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("{name}.json"));
    let text = fs::read_to_string(path).expect("a fixture");
    serde_json::from_str(&text).expect("valid JSON")
}

/// Assert that two JSON values are the same, reading numbers as [`normalized`] does.
pub fn assert_same(actual: &Json, expected: &Json, context: &str) {
    assert!(
        normalized(actual) == normalized(expected),
        "{context}\n  expected: {expected}\n    actual: {actual}"
    );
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
