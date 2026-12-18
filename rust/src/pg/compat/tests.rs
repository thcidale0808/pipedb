//! Checked against what Python pipedb does; see `tests/parity/compat_cases.py`.

use std::sync::LazyLock;

use serde_json::Value as Json;

use crate::pg::compat::answers::matches;
use crate::pg::compat::find_rule;
use crate::pg::compat::grid::GridQuery;
use crate::pg::compat::rules::RULES;
use crate::pg::compat::text::{blank_literals, repr};

static CASES: LazyLock<Json> = LazyLock::new(|| {
    let text = include_str!("../../../../tests/parity/compat_cases.json");
    serde_json::from_str(text).expect("valid JSON")
});

fn cases(name: &str) -> &'static [Json] {
    CASES[name].as_array().expect("a list")
}

fn text(value: &Json) -> &str {
    value.as_str().expect("a string")
}

#[test]
fn every_query_matches_its_rule() {
    for case in cases("rules") {
        let sql = text(&case["sql"]);
        assert_eq!(find_rule(sql), case["rule"].as_str(), "{sql}");
    }
}

#[test]
fn every_rule_has_a_query() {
    for rule in RULES.iter() {
        let found = cases("rules").iter().any(|case| case["rule"] == rule.name);
        assert!(found, "{}", rule.name);
    }
}

#[test]
fn grid_queries_are_rewritten() {
    for case in cases("grid") {
        let sql = text(&case["sql"]);
        let grid = GridQuery::rewrite(sql).expect(sql);
        assert_eq!(grid.sql, text(&case["rewritten"]), "{sql}");
        assert_eq!(grid.offset.to_string(), text(&case["offset"]), "{sql}");
    }
}

#[test]
fn patterns_match_the_same_names() {
    for case in cases("patterns") {
        let literal = text(&case["literal"]);
        let found: Result<Vec<&str>, _> = cases("names")
            .iter()
            .map(text)
            .filter_map(|name| {
                matches(Some(literal), name)
                    .map(|found| found.then_some(name))
                    .transpose()
            })
            .collect();
        match case["matched"].as_array() {
            Some(names) => {
                let names: Vec<&str> = names.iter().map(text).collect();
                assert_eq!(found.expect(literal), names, "{literal}");
            }
            None => {
                let error = found.expect_err(literal);
                assert_eq!(error.code.as_str(), "VALUE_INVALID", "{literal}");
            }
        }
    }
}

#[test]
fn an_unclosed_comment_is_a_syntax_error_at_its_character() {
    let error = blank_literals("é /* /* */").expect_err("unclosed");
    assert_eq!(error.position, Some(2));
    assert_eq!(error.message, "unterminated comment at position 2");
}

#[test]
fn strings_are_quoted_as_python_does() {
    assert_eq!(repr("it's"), r#""it's""#);
    assert_eq!(repr("'\"\\\n\u{a0}é\u{200b}"), r#"'\'"\\\n\xa0é\u200b'"#);
}
