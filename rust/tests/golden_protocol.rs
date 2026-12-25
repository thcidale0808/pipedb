//! Replays the conversations the Python version's Server has with its clients, and its query log.

mod fixture;

use fancy_regex::Regex;
use serde_json::Value as Json;

use fixture::server::{Server, replay};
use fixture::{assert_same, entries, load};

/// Replay each conversation of a fixture against a new Server.
fn converse(fixture: &str) {
    for (name, events) in entries(&load(fixture)) {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let mut server = Server::start(&data_dir, &[]);
        replay(events, name, &mut server, &data_dir, |_| {});
        server.interrupt();
    }
}

#[test]
fn conversations_are_answered_as_recorded() {
    converse("protocol");
}

#[test]
fn integer_parameters_are_answered_as_recorded() {
    converse("protocol_integers");
}

#[test]
fn float_boolean_and_text_parameters_are_answered_as_recorded() {
    converse("protocol_plain");
}

#[test]
fn remaining_and_refused_parameters_are_answered_as_recorded() {
    converse("protocol_remaining");
}

#[test]
fn values_are_encoded_as_recorded() {
    converse("protocol_values");
}

#[test]
fn catalog_values_are_answered_as_recorded() {
    converse("protocol_catalog_values");
}

#[test]
fn the_first_catalog_queries_are_answered_as_recorded() {
    converse("protocol_catalog_1");
}

#[test]
fn catalog_queries_107_to_124_are_answered_as_recorded() {
    converse("protocol_catalog_5");
}

#[test]
fn more_catalog_queries_are_answered_as_recorded() {
    converse("protocol_catalog_2");
}

#[test]
fn catalog_queries_48_to_69_are_answered_as_recorded() {
    converse("protocol_catalog_3");
}

#[test]
fn catalog_queries_70_to_106_are_answered_as_recorded() {
    converse("protocol_catalog_4");
}

#[test]
fn the_query_log_has_every_statement() {
    let recorded = load("query_log");
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let mut server = Server::start(&data_dir, &["--log-queries"]);
    let mut log = String::new();
    let events = &recorded["events"];
    replay(events, "the query log", &mut server, &data_dir, |server| {
        log = server.interrupt();
    });
    let time = Regex::new(r"(?m)^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} ").unwrap();
    let client = Regex::new(r"\('127\.0\.0\.1', \d+\)").unwrap();
    let log = time.replace_all(&log, "<time> ");
    let log = client.replace_all(&log, "<client>");
    assert_same(
        &log.lines().collect::<Json>(),
        &recorded["lines"],
        "serve --log-queries",
    );
}
