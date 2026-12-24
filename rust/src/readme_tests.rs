//! The README's SQL runs as it says, and its reference lists match the code.

use std::collections::BTreeSet;

use crate::core::database::Database;
use crate::error::{Code, Result};
use crate::pg::catalog::Session;
use crate::pg::server::sqlstate;
use crate::sql::lexer::UNSUPPORTED_OPERATORS;
use crate::sql::parser::{
    COLUMN_CONSTRAINT_WORDS, PREDICATE_WORDS, TABLE_CONSTRAINT_WORDS, TABLE_OPTION_WORDS,
    UNSUPPORTED_CLAUSE_WORDS, UNSUPPORTED_CLAUSES, UNSUPPORTED_STATEMENT_WORDS,
    UNSUPPORTED_STATEMENTS,
};

const README: &str = include_str!("../../README.md");

/// The text under a heading, up to the next heading of the same or a higher level.
fn section(title: &str) -> &'static str {
    let heading = README
        .lines()
        .find(|line| line.starts_with('#') && line.trim_start_matches(['#', ' ']) == title)
        .unwrap_or_else(|| panic!("no section {title}"));
    let level = heading.len() - heading.trim_start_matches('#').len();
    let rest = &README[README.find(&format!("\n{heading}\n")).unwrap() + heading.len() + 2..];
    let end = (1..=level)
        .filter_map(|level| rest.find(&format!("\n{} ", "#".repeat(level))))
        .min();
    &rest[..end.unwrap_or(rest.len())]
}

/// The statements in a section's SQL blocks, which have one on each line.
fn statements(text: &str) -> Vec<&str> {
    let mut inside = false;
    let mut statements = Vec::new();
    for line in text.lines() {
        if line.starts_with("```") {
            inside = line == "```sql";
        } else if inside && !line.is_empty() && !line.starts_with("--") {
            statements.push(line);
        }
    }
    assert!(!statements.is_empty());
    statements
}

/// The rows of the Markdown table whose header starts with `first_column`.
fn table(text: &'static str, first_column: &str) -> Vec<Vec<&'static str>> {
    let header = format!("\n| {first_column} |");
    let rows: Vec<Vec<&str>> = text[text.find(&header).expect("the table") + 1..]
        .lines()
        .skip(2)
        .take_while(|line| line.starts_with('|'))
        .map(|line| line.trim_matches('|').split('|').map(str::trim).collect())
        .collect();
    assert!(!rows.is_empty());
    rows
}

/// The parts of a text between backticks.
fn quoted(text: &str) -> impl Iterator<Item = &str> {
    text.split('`').skip(1).step_by(2)
}

fn run(db: &Database, sql: &str) -> Result<()> {
    for row in db.execute(sql, &[], &Session::default())? {
        row?;
    }
    Ok(())
}

fn database() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path()).unwrap();
    (dir, db)
}

#[test]
fn the_supported_statements_run() {
    let (_dir, db) = database();
    // The Table of the walkthrough, which the DBeaver queries read.
    run(
        &db,
        "CREATE TABLE events (ts INT, user TEXT, score FLOAT) ORDER BY (ts)",
    )
    .unwrap();
    let sql = section("SQL").split("### Unsupported SQL").next().unwrap();
    for sql in statements(section("DBeaver"))
        .into_iter()
        .chain(statements(sql))
    {
        run(&db, sql).unwrap_or_else(|error| panic!("{sql}: {}", error.message));
    }
}

#[test]
fn the_unsupported_examples_are_refused() {
    let (_dir, db) = database();
    let examples = statements(section("Unsupported SQL"));
    for sql in examples.into_iter().chain(["DROP TABLE t"]) {
        let code = run(&db, sql).err().map(|error| error.code);
        assert_eq!(code, Some(Code::SqlUnsupported), "{sql}");
    }
}

#[test]
fn the_unsupported_words_match_the_parser() {
    let cases: [(&str, &[&[&str]]); 6] = [
        (
            "Statements that start with",
            &[UNSUPPORTED_STATEMENTS, UNSUPPORTED_STATEMENT_WORDS],
        ),
        (
            "- Clauses:",
            &[UNSUPPORTED_CLAUSES, UNSUPPORTED_CLAUSE_WORDS],
        ),
        ("- Predicates:", &[PREDICATE_WORDS, &["NOT"]]),
        ("- Table constraints:", &[TABLE_CONSTRAINT_WORDS]),
        (
            "- Column constraints:",
            &[&["NULL", "NOT NULL"], COLUMN_CONSTRAINT_WORDS],
        ),
        ("- Table options:", &[&["AS", "ON"], TABLE_OPTION_WORDS]),
    ];
    let text = section("Unsupported SQL");
    for (start, words) in cases {
        let item = &text[text.find(start).expect(start)..];
        let end = ["\n\n", "\n- "]
            .iter()
            .filter_map(|end| item.find(end))
            .min()
            .unwrap();
        let mut documented: Vec<_> = quoted(&item[..end]).map(str::to_string).collect();
        let mut expected: Vec<_> = words
            .concat()
            .iter()
            .map(|word| word.to_uppercase())
            .collect();
        documented.sort();
        expected.sort();
        assert_eq!(documented, expected, "{start}");
    }
}

#[test]
fn the_unsupported_operators_match_the_lexer() {
    let text = section("Unsupported SQL");
    let item = &text[text.find("\nOperators,").expect("the operators") + 1..];
    let documented: BTreeSet<_> = quoted(&item[..item.find("\n\n").unwrap()]).collect();
    assert_eq!(documented, UNSUPPORTED_OPERATORS.iter().copied().collect());
}

#[test]
fn every_documented_type_name_makes_its_column_type() {
    let (_dir, db) = database();
    let mut tables = 0;
    for row in table(section("SQL"), "Type") {
        let expected = quoted(row[2]).next().unwrap();
        for name in quoted(row[0]).chain(quoted(row[1])) {
            // `n` stands for the length in `VARCHAR(n)`.
            if name == "n" {
                continue;
            }
            let name = name.replace("(n)", "(8)");
            let table = format!("t{tables}");
            tables += 1;
            run(
                &db,
                &format!("CREATE TABLE {table} (a {name}) ORDER BY (a)"),
            )
            .unwrap();
            let description = db.describe(&format!("SELECT a FROM {table}")).unwrap();
            assert_eq!(description.columns[0].1.name(), expected, "{name}");
        }
    }
    assert!(tables >= 10, "{tables}");
}

#[test]
fn the_error_codes_match_their_sqlstates() {
    use Code::*;
    let codes = [
        Internal,
        Locked,
        TableExists,
        TableNotFound,
        SchemaInvalid,
        ValueInvalid,
        DataCorrupt,
        PartWriteFailed,
        ParamCount,
        SqlSyntax,
        SqlUnsupported,
    ];
    let expected: Vec<_> = codes.map(|code| (code.as_str(), sqlstate(code))).to_vec();
    let documented: Vec<_> = table(section("Errors"), "Code")
        .iter()
        .map(|row| (row[0].trim_matches('`'), row[1].trim_matches('`')))
        .collect();
    assert_eq!(documented, expected);
}

#[test]
fn the_server_sqlstates_match_the_server() {
    let documented: BTreeSet<_> = table(section("Errors"), "SQLSTATE")
        .iter()
        .flat_map(|row| quoted(row[0]))
        .collect();
    // Its constants of five characters, each of which is an SQLSTATE.
    let constants: BTreeSet<_> = include_str!("pg/server.rs")
        .lines()
        .filter(|line| line.starts_with("const ") && line.contains(": &str = \""))
        .filter_map(|line| line.split('"').nth(1))
        .filter(|value| value.len() == 5)
        .collect();
    assert_eq!(documented, constants);
}
