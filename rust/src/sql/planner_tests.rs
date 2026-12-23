//! Ports `test_sql_planner.py`.

use super::*;
use crate::sql::ast::Statement;
use crate::sql::parser::{parse, parse_expression};
use crate::sql::testing::MemoryCatalog;
use crate::types::Value;

use ColumnType::{Bool, Float, Int, Str};

/// A Table `t` with two Active Parts, and an empty Table with a quoted name.
fn catalog() -> MemoryCatalog {
    let catalog = MemoryCatalog::default();
    catalog.add_table(
        "t",
        &[("a", Int), ("b", Str), ("c", Float), ("d", Bool)],
        &["a", "b"],
    );
    for a in [1, 2] {
        let row = vec![
            Value::Int(a),
            Value::Str("x".into()),
            Value::Float(1.5),
            Value::Bool(true),
        ];
        catalog.add_part("t", vec![row]);
    }
    catalog.add_table("Order", &[("Id", Int)], &["Id"]);
    catalog
}

fn plan(catalog: &MemoryCatalog, sql: &str) -> Result<PlanNode> {
    let Statement::Select(select) = parse(sql)? else {
        panic!("not a SELECT: {sql}");
    };
    Planner::plan(&select, catalog, &Session::default())
}

fn lines(catalog: &MemoryCatalog, sql: &str) -> Vec<String> {
    plan(catalog, sql)
        .unwrap()
        .operators()
        .map(PlanNode::describe)
        .collect()
}

fn scan(node: &PlanNode) -> &Scan {
    match node.operators().last() {
        Some(PlanNode::Scan(scan)) => scan,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_full_query_stacks_every_operator() {
    let catalog = catalog();
    let sql = "SELECT b FROM t WHERE c > 1 AND b <> 'it''s' ORDER BY d DESC, a LIMIT 10";
    assert_eq!(
        lines(&catalog, sql),
        [
            "Project (b)",
            "Limit (10)",
            "Sort (d DESC, a)",
            "Filter (c > 1 AND b <> 'it''s')",
            "Scan t (parts 2) cols=[a, b, c, d]",
        ]
    );
    assert_eq!(
        lines(&catalog, "SELECT \"Id\" FROM \"Order\" LIMIT ?"),
        [
            "Project (\"Id\")",
            "Limit ($1)",
            "Scan \"Order\" (parts 0) cols=[\"Id\"]"
        ]
    );
    let sql = "SELECT relname FROM pg_class WHERE relkind = 'r' ORDER BY relname";
    assert_eq!(
        lines(&catalog, sql),
        [
            "Project (relname)",
            "Sort (relname)",
            "Filter (relkind = 'r')",
            "Scan pg_catalog.pg_class cols=[relname, relkind]",
        ]
    );
}

#[test]
fn the_scan_reads_only_the_columns_the_query_uses() {
    let catalog = catalog();
    for (sql, columns) in [
        ("SELECT a FROM t", &["a"][..]),
        ("SELECT c FROM t", &["c"]),
        ("SELECT a FROM t WHERE c > 1", &["a", "c"]),
        ("SELECT a FROM t ORDER BY d", &["a", "d"]),
        (
            "SELECT d FROM t WHERE NOT (b = 'x' OR c = 1) ORDER BY a",
            &["a", "b", "c", "d"],
        ),
        ("SELECT c, a, c FROM t", &["a", "c"]),
    ] {
        assert_eq!(
            scan(&plan(&catalog, sql).unwrap()).columns,
            columns,
            "{sql}"
        );
    }
}

#[test]
fn only_an_order_by_beyond_the_sort_key_sorts() {
    let catalog = catalog();
    for order_by in ["a", "a ASC", "a, b", "a, a", "a, a DESC, b"] {
        let found = lines(&catalog, &format!("SELECT a, b FROM t ORDER BY {order_by}"));
        assert_eq!(found.len(), 2, "{order_by}");
    }
    for (order_by, keys) in [
        ("b", "b"),
        ("b, a", "b, a"),
        ("a DESC", "a DESC"),
        ("a, b DESC", "a, b DESC"),
        ("a, b, c", "a, b, c"),
        ("c, c DESC", "c"),
    ] {
        let found = lines(&catalog, &format!("SELECT a FROM t ORDER BY {order_by}"));
        assert_eq!(found[1], format!("Sort ({keys})"));
    }
}

#[test]
fn the_range_on_the_first_sort_key_column_prunes_parts() {
    let catalog = MemoryCatalog::default();
    catalog.add_table("r", &[("b", Int), ("a", Int)], &["a", "b"]);
    for start in [0, 10, 20] {
        let rows = [start, start + 9].map(|a| vec![Value::Int(5), Value::Int(a)]);
        catalog.add_part("r", rows.to_vec());
    }
    let starts = |condition: &str| -> (Vec<Value>, usize) {
        let node = plan(&catalog, &format!("SELECT * FROM r WHERE {condition}")).unwrap();
        let scan = scan(&node);
        let parts = scan.parts.iter();
        (
            parts
                .map(|part| part.stats.as_ref().unwrap().min[0].clone())
                .collect(),
            scan.pruned,
        )
    };
    for (condition, expected) in [
        ("a = 10", &[10][..]),
        ("a = 19", &[10]),
        ("a = 9.5", &[]),
        ("a < 10", &[0]),
        ("a <= 10", &[0, 10]),
        ("a > 19", &[20]),
        ("a >= 19", &[10, 20]),
        ("10 > a", &[0]),
        ("10 >= a", &[0, 10]),
        ("19 < a", &[20]),
        ("19 <= a", &[10, 20]),
        ("10 = a", &[10]),
        ("a > 9 AND a < 20", &[10]),
        ("b = 5 AND (b > 1 AND a < 10)", &[0]),
        ("a >= 20 AND (a = 1 OR b = 5)", &[20]),
        ("a > 100", &[]),
        ("a = 3 AND a = 7", &[]),
        ("a > 5 AND a < 3", &[]),
        ("a > 5 AND a <= 5", &[]),
        ("a >= 5 AND a < 5", &[]),
        ("a >= 5 AND a <= 5", &[0]),
        ("a >= 9 AND a > 9 AND a < 20 AND a <= 20", &[10]),
        ("a > 9 AND a >= 9 AND a <= 20 AND a < 20", &[10]),
        ("a > 3 AND a > 15 AND a < 100 AND a < 18", &[10]),
        ("a > 100000000000000000000", &[]),
        ("a < -100000000000000000000", &[]),
        ("a < 100000000000000000000", &[0, 10, 20]),
    ] {
        let expected: Vec<Value> = expected.iter().map(|&a| Value::Int(a)).collect();
        let pruned = 3 - expected.len();
        assert_eq!(starts(condition), (expected, pruned), "{condition}");
    }
    for condition in [
        "a = 10 OR a = 100",
        "a = 100 OR b = 100",
        "NOT a < 100",
        "a <> 100",
        "100 <> a",
        "b = 100",
        "a = b",
        "a = $1",
        "(a = 100) = FALSE",
    ] {
        assert_eq!(starts(condition).1, 0, "{condition}");
    }
    assert_eq!(
        lines(&catalog, "SELECT * FROM r WHERE a = 10")[2],
        "Scan r (parts 1 of 3, 2 pruned) cols=[b, a]"
    );
    catalog.tables.lock().unwrap()[0].1[0].entry.stats = None;
    assert_eq!(
        scan(&plan(&catalog, "SELECT * FROM r WHERE a > 100").unwrap())
            .parts
            .len(),
        1
    );
}

#[test]
fn types_and_names_are_checked_at_plan_time() {
    let catalog = catalog();
    for condition in [
        "a = 'x'",
        "b > 1",
        "'x' = a",
        "d = 1",
        "a = TRUE",
        "a = b",
        "1 = 'x'",
        "(a = 1) = 1",
        "a = 1 AND b = 2",
        "a = 1 OR NOT b = 2",
        "a",
        "1",
        "NOT b",
        "d AND a",
    ] {
        let error = plan(&catalog, &format!("SELECT a FROM t WHERE {condition}")).unwrap_err();
        assert_eq!(error.code, Code::ValueInvalid, "{condition}");
    }
    for condition in [
        "a = 1.5",
        "c = 1",
        "a < c",
        "b = 'x'",
        "d",
        "NOT d",
        "TRUE",
        "d = (a = 1)",
        "a = ?",
        "? = b",
        "? = ?",
        "?",
        "d AND ?",
    ] {
        let node = plan(&catalog, &format!("SELECT a FROM t WHERE {condition}")).unwrap();
        let filter = node.operators().nth(1).unwrap();
        let expected = format_expr(&parse_expression(condition).unwrap());
        assert_eq!(filter.describe(), format!("Filter ({expected})"));
    }
    let message = |sql: &str| plan(&catalog, sql).unwrap_err().to_string();
    assert_eq!(
        message("SELECT a FROM t WHERE a = 'x'"),
        "[VALUE_INVALID] Cannot compare int = str in a = 'x'"
    );
    assert_eq!(
        message("SELECT a FROM t WHERE NOT b"),
        "[VALUE_INVALID] Expected a bool condition, got str b"
    );
    assert_eq!(
        message("SELECT \"A\" FROM t"),
        "[SCHEMA_INVALID] Unknown column 'A'"
    );
    assert_eq!(
        message("SELECT a FROM t ORDER BY a, nope"),
        "[SCHEMA_INVALID] Unknown column 'nope'"
    );
    assert_eq!(
        message("SELECT a FROM nope"),
        "[TABLE_NOT_FOUND] Table 'nope' does not exist"
    );
}

#[test]
fn long_chains_and_deep_nesting_plan() {
    let catalog = catalog();
    for word in ["AND", "OR"] {
        let condition = vec!["a = 1"; 5000].join(&format!(" {word} "));
        let found = lines(&catalog, &format!("SELECT a FROM t WHERE {condition}"));
        assert_eq!(found[1], format!("Filter ({condition})"));
    }
    let mut condition = String::from("d");
    for _ in 0..crate::sql::parser::MAX_DEPTH {
        condition = format!("({condition}) = TRUE AND d OR d");
    }
    // The parser drops only the parentheses around the innermost plain column.
    let expected = condition.replacen("(d)", "d", 1);
    let found = lines(&catalog, &format!("SELECT a FROM t WHERE {condition}"));
    assert_eq!(found[1], format!("Filter ({expected})"));
}
