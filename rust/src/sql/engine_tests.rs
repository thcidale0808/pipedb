//! Ports `test_sql_executor.py`, `test_sql_explain.py` and `test_pg_catalog.py`.

use super::*;
use crate::sql::testing::{MemoryDb, compare_rows};

use Value::{Bool, Float, Int, Null};

fn s(value: &str) -> Value {
    Value::Str(value.into())
}

/// A database with a Table `t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN)`.
fn database() -> MemoryDb {
    let db = MemoryDb::default();
    db.run("CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a, b)")
        .unwrap();
    db
}

/// `parts` Parts of ten rows each, covering a = 0 upwards.
fn filled(parts: i64) -> MemoryDb {
    let db = database();
    for start in (0..parts * 10).step_by(10) {
        let rows: Vec<_> = (start..start + 10)
            .map(|a| format!("({a}, 'x', 0.5, TRUE)"))
            .collect();
        db.run(&format!(
            "INSERT INTO t (a, b, c, d) VALUES {}",
            rows.join(", ")
        ))
        .unwrap();
    }
    db
}

/// Parts with overlapping Sort Key ranges, and their rows in Sort Key order.
fn mixed() -> (MemoryDb, Vec<Row>) {
    let db = database();
    let mut all = Vec::new();
    let mut state: u64 = 27;
    let mut random = |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) % bound
    };
    for size in [1, 40, 7, 100, 3] {
        let mut part: Vec<Row> = (0..size)
            .map(|_| {
                let a = random(19) as i64 - 9;
                let b = ["x", "y", "z", "é"][random(4) as usize];
                vec![
                    Int(a),
                    s(b),
                    Float(random(8) as f64 / 2.0),
                    Bool(random(2) == 0),
                ]
            })
            .collect();
        let columns = ["a", "b", "c", "d"].map(String::from);
        let inputs: Vec<Input> = part
            .iter()
            .map(|row| Input::List(row.iter().map(Input::from).collect()))
            .collect();
        db.insert("t", &columns, &inputs).unwrap();
        part.sort_by(|x, y| compare_rows(&x[..2].to_vec(), &y[..2].to_vec()));
        all.extend(part);
    }
    all.sort_by(|x, y| compare_rows(&x[..2].to_vec(), &y[..2].to_vec()));
    (db, all)
}

fn rows_of(result: Result<QueryResult>) -> Vec<Row> {
    result.unwrap().collect::<Result<_>>().unwrap()
}

fn rows(db: &MemoryDb, sql: &str) -> Vec<Row> {
    rows_of(db.run(sql))
}

fn error(db: &MemoryDb, sql: &str) -> Error {
    match db.run(sql) {
        Err(error) => error,
        Ok(mut result) => result.find_map(|row| row.err()).expect(sql),
    }
}

fn lines(db: &MemoryDb, sql: &str) -> Vec<String> {
    let line = |mut row: Row| match row.remove(0) {
        Value::Str(line) => line,
        other => panic!("{other:?}"),
    };
    rows(db, sql).into_iter().map(line).collect()
}

fn int(value: &Value) -> i64 {
    match value {
        Int(value) => *value,
        other => panic!("{other:?}"),
    }
}

fn text(value: &Value) -> &str {
    match value {
        Value::Str(value) => value,
        other => panic!("{other:?}"),
    }
}

// -- queries against a Rust reference -----------------------------------------------------

#[test]
fn where_matches_the_reference() {
    let (db, all) = mixed();
    type Test = fn(i64, &str, f64, bool) -> bool;
    let cases: &[(&str, &[Value], Test)] = &[
        ("a = 3", &[], |a, _, _, _| a == 3),
        ("a <> 3", &[], |a, _, _, _| a != 3),
        ("a <= 0", &[], |a, _, _, _| a <= 0),
        ("c > 2", &[], |_, _, c, _| c > 2.0),
        ("c >= 1.5", &[], |_, _, c, _| c >= 1.5),
        ("a > c", &[], |a, _, c, _| a as f64 > c),
        ("b = 'é'", &[], |_, b, _, _| b == "é"),
        ("d", &[], |_, _, _, d| d),
        ("NOT d AND a > 0", &[], |a, _, _, d| !d && a > 0),
        ("a = 1 OR b = 'x' AND d", &[], |a, b, _, d| {
            a == 1 || b == "x" && d
        }),
        ("(a = 1 OR b = 'x') AND d", &[], |a, b, _, d| {
            (a == 1 || b == "x") && d
        }),
        ("d = (a > 0)", &[], |a, _, _, d| d == (a > 0)),
        ("FALSE", &[], |_, _, _, _| false),
        ("a < 100000000000000000000", &[], |_, _, _, _| true),
        (
            "c > -100000000000000000000 AND c > 100000000000000000000",
            &[],
            |_, _, _, _| false,
        ),
        (
            "a >= ? AND b <> ?",
            &[Int(2), Value::Str(String::new())],
            |a, _, _, _| a >= 2,
        ),
        ("? OR c = ?", &[Bool(false), Int(1)], |_, _, c, _| c == 1.0),
    ];
    for (condition, params, test) in cases {
        let found = rows_of(db.run_with(&format!("SELECT * FROM t WHERE {condition}"), params));
        let expected: Vec<Row> = all
            .iter()
            .filter(|row| match (&row[0], &row[1], &row[2], &row[3]) {
                (Int(a), Value::Str(b), Float(c), Bool(d)) => test(*a, b, *c, *d),
                other => panic!("{other:?}"),
            })
            .cloned()
            .collect();
        assert_eq!(found, expected, "{condition}");
    }
}

#[test]
fn order_by_keeps_ties_in_scan_order() {
    let (db, all) = mixed();
    for (order_by, keys) in [
        ("a", &[(0, false)][..]),
        ("a DESC", &[(0, true)]),
        ("b", &[(1, false)]),
        ("c DESC, a", &[(2, true), (0, false)]),
        ("d, a DESC, b", &[(3, false), (0, true), (1, false)]),
    ] {
        let mut expected = all.clone();
        for &(index, descending) in keys.iter().rev() {
            expected.sort_by(|x, y| {
                let order = compare_rows(&vec![x[index].clone()], &vec![y[index].clone()]);
                if descending { order.reverse() } else { order }
            });
        }
        assert_eq!(
            rows(&db, &format!("SELECT * FROM t ORDER BY {order_by}")),
            expected
        );
    }
}

#[test]
fn a_float_beyond_int64_limits_like_the_int_it_is_in_python() {
    let (db, all) = mixed();
    let sql = "SELECT * FROM t LIMIT ?";
    for number in [1e30, 1e300, 9_223_372_036_854_775_808.0] {
        assert_eq!(rows_of(db.run_with(sql, &[Float(number)])), all);
    }
    for (number, digits) in [
        (-1e30, "-1000000000000000019884624838656"),
        (-9_223_372_036_854_777_856.0, "-9223372036854777856"),
    ] {
        let error = db.run_with(sql, &[Float(number)]).err().unwrap();
        let message = format!("LIMIT must be a non-negative int, got {digits}");
        assert_eq!((error.code, error.message), (Code::ValueInvalid, message));
    }
    let error = db.run_with(sql, &[Float(f64::INFINITY)]).err().unwrap();
    assert_eq!(error.message, "LIMIT must be a non-negative int, got inf");
}

#[test]
fn a_float_beyond_int64_in_an_int_column_is_an_int_outside_the_range() {
    let db = database();
    for number in [1e30, -1e30, 1e300, 9_223_372_036_854_775_808.0] {
        let error = db
            .run_with(
                "INSERT INTO t (a, b, c, d) VALUES (?, 'x', 1, TRUE)",
                &[Float(number)],
            )
            .err()
            .unwrap();
        assert_eq!(
            (error.code, error.message.as_str()),
            (Code::ValueInvalid, "Integer is outside the int64 range")
        );
    }
    // A float column keeps the float.
    db.run_with(
        "INSERT INTO t (a, b, c, d) VALUES (1, 'x', ?, TRUE)",
        &[Float(1e30)],
    )
    .unwrap();
    assert_eq!(rows(&db, "SELECT c FROM t"), [[Float(1e30)]]);
}

#[test]
fn limits() {
    let (db, all) = mixed();
    for limit in [0, 1, 150, 151, 152] {
        let expected = &all[..all.len().min(limit)];
        assert_eq!(
            rows(&db, &format!("SELECT * FROM t LIMIT {limit}")),
            expected
        );
        let found = rows_of(db.run_with("SELECT * FROM t LIMIT ?", &[Int(limit as i64)]));
        assert_eq!(found, expected);
    }
    let huge = "SELECT * FROM t LIMIT 1000000000000000000000000000000";
    assert_eq!(rows(&db, huge), all);
    assert_eq!(
        lines(&db, &format!("EXPLAIN {huge}"))[1],
        "  ->  Limit (1000000000000000000000000000000)"
    );
}

#[test]
fn a_long_condition_with_parameters() {
    let (db, all) = mixed();
    let condition = vec!["a = ?"; 5000].join(" OR ");
    let params = vec![Int(3); 5000];
    let found = rows_of(db.run_with(&format!("SELECT * FROM t WHERE {condition}"), &params));
    let expected: Vec<_> = all.into_iter().filter(|row| row[0] == Int(3)).collect();
    assert_eq!(found, expected);
}

// -- reading Parts ------------------------------------------------------------------------

fn read(db: &MemoryDb) -> Vec<String> {
    let mut reads = db.reads.lock().unwrap().clone();
    reads.sort();
    reads
}

#[test]
fn parts_are_read_only_as_rows_are_pulled() {
    for sql in [
        "SELECT * FROM t LIMIT 1",
        "SELECT c FROM t ORDER BY a LIMIT 1",
    ] {
        let db = filled(50);
        assert_eq!(rows(&db, sql).len(), 1);
        assert_eq!(read(&db).len(), 1);
    }
    let db = filled(2);
    assert!(rows(&db, "SELECT * FROM t LIMIT 0").is_empty());
    assert!(read(&db).is_empty());
    let db = filled(5);
    let mut result = db.run("SELECT a FROM t WHERE NOT a < 10").unwrap();
    assert!(read(&db).is_empty());
    assert_eq!(result.next().unwrap().unwrap(), [Int(10)]);
    assert_eq!(read(&db).len(), 2);
}

#[test]
fn a_query_opens_only_the_parts_that_may_match() {
    for (condition, opened) in [
        ("a >= 420 AND a < 450", 3),
        ("a > 419 AND a <= 450", 4),
        ("a = 425", 1),
        ("a < 0", 0),
        ("a = 425 OR a = 5", 100),
        ("c > 1", 100),
    ] {
        let db = filled(100);
        rows(&db, &format!("SELECT * FROM t WHERE {condition}"));
        assert_eq!(read(&db).len(), opened, "{condition}");
    }
}

#[test]
fn a_select_reads_a_snapshot() {
    let db = filled(1);
    let result = db.run("SELECT a FROM t").unwrap();
    db.run("INSERT INTO t (a, b, c, d) VALUES (-1, 'x', 1, TRUE)")
        .unwrap();
    assert_eq!(rows_of(Ok(result)).len(), 10);
}

// -- results ------------------------------------------------------------------------------

#[test]
fn each_statement_has_its_tag_and_columns() {
    let db = database();
    let inserted = db.run_with(
        "INSERT INTO t (b, a, d, c) VALUES ('b', 2, TRUE, 1), (?, ?, FALSE, 2.5)",
        &[s("a"), Int(1)],
    );
    assert_eq!(inserted.unwrap().tag(), Some("INSERT 0 2"));
    let mut selected = db.run("SELECT b, a, b FROM t").unwrap();
    let names: Vec<_> = selected
        .columns
        .iter()
        .map(|column| column.0.as_str())
        .collect();
    assert_eq!(names, ["b", "a", "b"]);
    assert_eq!(selected.next().unwrap().unwrap(), [s("a"), Int(1), s("a")]);
    assert_eq!(selected.tag(), None);
    assert_eq!(selected.by_ref().count(), 1);
    assert_eq!(selected.tag(), Some("SELECT 2"));
    assert!(selected.next().is_none());

    for (sql, tag) in [
        ("BEGIN", "BEGIN"),
        ("COMMIT;", "COMMIT"),
        ("ROLLBACK", "ROLLBACK"),
        ("DEALLOCATE ALL", "DEALLOCATE ALL"),
        ("DEALLOCATE s", "DEALLOCATE"),
        ("SET extra_float_digits = 3", "SET"),
        ("SET TRANSACTION READ ONLY", "SET"),
        ("CREATE TABLE u (a INT) ORDER BY (a)", "CREATE TABLE"),
    ] {
        let mut result = db.run(sql).unwrap();
        assert_eq!(
            (result.tag(), result.columns.len()),
            (Some(tag), 0),
            "{sql}"
        );
        assert!(result.next().is_none());
    }
}

#[test]
fn errors_are_raised_by_execute_itself() {
    let db = database();
    for (sql, code) in [
        ("SELEC 1", Code::SqlSyntax),
        ("SHOW nope", Code::SqlUnsupported),
        ("SELECT * FROM nope", Code::TableNotFound),
        ("SELECT nope FROM t", Code::SchemaInvalid),
        ("SELECT a FROM t WHERE a = 'x'", Code::ValueInvalid),
        ("CREATE TABLE t (a INT) ORDER BY (a)", Code::TableExists),
        ("INSERT INTO t (a) VALUES (1)", Code::SchemaInvalid),
        ("EXPLAIN SELECT a FROM nope", Code::TableNotFound),
    ] {
        assert_eq!(
            db.run(sql).err().map(|error| error.code),
            Some(code),
            "{sql}"
        );
    }
    assert_eq!(error(&db, "\n\n  SHOW nope").position, Some(4));
    let two = "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 0.5, TRUE); SELECT * FROM t";
    assert_eq!(error(&db, two).code, Code::SqlSyntax);
    assert!(rows(&db, "SELECT * FROM t").is_empty());
}

#[test]
fn ints_beyond_int64_are_rejected_as_the_insert_would() {
    let db = database();
    let big = "9223372036854775808";
    let huge = "1".repeat(400);
    for (values, message) in [
        (
            format!("{big}, 'x', 1, TRUE"),
            "Integer is outside the int64 range",
        ),
        (format!("1, {big}, 1, TRUE"), "Expected str, got int"),
        (
            format!("1, 'x', {huge}, TRUE"),
            "Number is outside the float64 range",
        ),
        (format!("1, 'x', 1, {big}"), "Expected bool, got int"),
        (format!("'a', 'x', {big}, TRUE"), "Expected int, got str"),
    ] {
        let error = error(
            &db,
            &format!("INSERT INTO t (a, b, c, d) VALUES ({values})"),
        );
        assert_eq!(
            (error.code, error.message.as_str()),
            (Code::ValueInvalid, message)
        );
    }
    db.run(&format!(
        "INSERT INTO t (a, b, c, d) VALUES (1, 'x', {big}, TRUE)"
    ))
    .unwrap();
    assert_eq!(rows(&db, "SELECT c FROM t"), [[Float(2f64.powi(63))]]);
}

#[test]
fn parameters_are_counted_and_typed() {
    let db = database();
    let count = |sql: &str, params: &[Value]| {
        let error = db.run_with(sql, params).err().expect(sql);
        assert_eq!(error.code, Code::ParamCount, "{sql}");
        error.message
    };
    assert_eq!(
        count("SELECT * FROM t WHERE a = $2", &[Int(1)]),
        "Statement takes 2 parameters, got 1"
    );
    count("SELECT * FROM t LIMIT ?", &[]);
    count("SELECT * FROM t", &[Int(1)]);
    count("BEGIN", &[Int(1)]);
    for (sql, param, message) in [
        (
            "SELECT * FROM t WHERE a = ?",
            s("1"),
            "Cannot compare int = str in a = '1'",
        ),
        (
            "SELECT * FROM t WHERE a = ?",
            Null,
            "Parameters must be int, float, str or bool, got NoneType",
        ),
        (
            "SELECT * FROM t WHERE ?",
            Int(1),
            "Expected a bool condition, got int 1",
        ),
        (
            "SELECT * FROM t WHERE c < ?",
            Float(f64::NAN),
            "Parameters must not be NaN",
        ),
        (
            "SELECT * FROM t LIMIT ?",
            Int(-1),
            "LIMIT must be a non-negative int, got -1",
        ),
        (
            "SELECT * FROM t LIMIT ?",
            Float(1.0),
            "LIMIT must be a non-negative int, got 1.0",
        ),
        (
            "SELECT * FROM t LIMIT ?",
            Bool(true),
            "LIMIT must be a non-negative int, got True",
        ),
        (
            "SELECT * FROM t LIMIT ?",
            s("it's"),
            "LIMIT must be a non-negative int, got \"it's\"",
        ),
    ] {
        let error = db.run_with(sql, &[param]).err().expect(sql);
        assert_eq!(
            (error.code, error.message.as_str()),
            (Code::ValueInvalid, message)
        );
    }
}

#[test]
fn an_error_while_reading_stays() {
    let db = filled(1);
    let mut result = db.run("SELECT a FROM t").unwrap();
    assert_eq!(result.next().unwrap().unwrap(), [Int(0)]);
    db.close();
    for _ in 0..2 {
        let error = result.next().unwrap().unwrap_err();
        assert_eq!(error.code, Code::Locked);
        assert!(error.message.starts_with("Database is closed"));
    }
    assert_eq!(result.tag(), None);
}

#[test]
fn closing_stops_every_kind_of_result() {
    let db = filled(1);
    let results: Vec<_> = [
        "SELECT a FROM t ORDER BY a DESC",
        "SELECT oid FROM pg_class",
        "SELECT version()",
        "SHOW server_version",
        "EXPLAIN SELECT a FROM t",
    ]
    .map(|sql| (sql, db.run(sql).unwrap()))
    .into();
    db.close();
    for (sql, mut result) in results {
        assert_eq!(
            result.next().unwrap().unwrap_err().code,
            Code::Locked,
            "{sql}"
        );
    }
    for sql in ["SELECT * FROM t", "BEGIN", "EXPLAIN SELECT a FROM t"] {
        assert_eq!(
            db.run(sql).err().map(|e| e.code),
            Some(Code::Locked),
            "{sql}"
        );
    }
    assert_eq!(
        Engine(&db).describe("BEGIN").err().map(|e| e.code),
        Some(Code::Locked)
    );
}

#[test]
fn sorted_rows_are_not_returned_after_closing() {
    let db = filled(1);
    let mut result = db.run("SELECT a FROM t ORDER BY a DESC").unwrap();
    assert_eq!(result.next().unwrap().unwrap(), [Int(9)]);
    db.close();
    assert_eq!(result.next().unwrap().unwrap_err().code, Code::Locked);
}

// -- describe -----------------------------------------------------------------------------

#[test]
fn describe_infers_parameter_types() {
    use ColumnType as T;
    let db = MemoryDb::default();
    db.run("CREATE TABLE typed (a BIGINT, s TEXT) ORDER BY (a)")
        .unwrap();
    for (condition, types) in [
        ("$1", &[T::Bool][..]),
        ("NOT $1 OR $2", &[T::Bool, T::Bool]),
        ("$1 = 5 AND 1.5 < $2", &[T::Int, T::Float]),
        ("(a = 1) = $1", &[T::Bool]),
        ("$1 = $2", &[T::Str, T::Str]),
        ("a = $3", &[T::Str, T::Str, T::Int]),
        ("a = $1 OR s = $1", &[T::Int]),
    ] {
        let sql = format!("SELECT s FROM typed WHERE {condition}");
        let description = Engine(&db).describe(&sql).unwrap();
        assert_eq!(description.param_types, types, "{condition}");
        assert_eq!(description.columns, [("s".to_string(), T::Str)]);
    }
    let described = |sql: &str| Engine(&db).describe(sql).unwrap();
    assert_eq!(
        described("INSERT INTO typed (s, a) VALUES (?, ?)").param_types,
        [T::Str, T::Int]
    );
    assert_eq!(
        described("EXPLAIN SELECT a FROM typed LIMIT ?").param_types,
        [T::Int]
    );
    assert_eq!(
        described("EXPLAIN SELECT a FROM typed").columns[0].0,
        "QUERY PLAN"
    );
    assert_eq!(described("SHOW datestyle").columns[0].0, "DateStyle");
    assert!(
        described("CREATE TABLE u (a INT) ORDER BY (a)")
            .columns
            .is_empty()
    );
    for sql in [
        "SHOW nope",
        "INSERT INTO nope (a) VALUES (1)",
        "INSERT INTO pg_type (a) VALUES (1)",
    ] {
        assert!(Engine(&db).describe(sql).is_err(), "{sql}");
    }
}

// -- EXPLAIN ------------------------------------------------------------------------------

const EVERY_OPERATOR: &str = "SELECT b FROM t WHERE a >= 10 AND c < 4 ORDER BY c DESC LIMIT 5";

/// Three Parts of ten rows, with `c` counting from 0 in each.
fn explained() -> MemoryDb {
    let db = database();
    for start in [0, 10, 20] {
        let rows: Vec<_> = (0..10)
            .map(|n| format!("({}, 'x', {n}, TRUE)", start + n))
            .collect();
        db.run(&format!(
            "INSERT INTO t (a, b, c, d) VALUES {}",
            rows.join(", ")
        ))
        .unwrap();
    }
    db
}

#[test]
fn explain_indents_one_line_per_operator() {
    let db = explained();
    assert_eq!(
        lines(&db, &format!("EXPLAIN {EVERY_OPERATOR}")),
        [
            "Project (b)",
            "  ->  Limit (5)",
            "        ->  Sort (c DESC)",
            "              ->  Filter (a >= 10 AND c < 4)",
            "                    ->  Scan t (parts 2 of 3, 1 pruned) cols=[a, b, c] key_cols=[]",
        ]
        .map(|line| line.replace(" key_cols=[]", ""))
    );
    assert!(read(&db).is_empty());
    assert_eq!(
        db.run("EXPLAIN SELECT a FROM t").unwrap().tag(),
        Some("EXPLAIN")
    );
    assert!(lines(&db, "EXPLAIN SELECT c FROM t")[1].ends_with("cols=[c] key_cols=[a, b]"));
    let bound = db.run_with(
        "EXPLAIN SELECT a FROM t WHERE a = ? LIMIT ?",
        &[Int(25), Int(1)],
    );
    assert_eq!(rows_of(bound)[2], [s("        ->  Filter (a = 25)")]);
}

#[test]
fn analyze_adds_what_each_operator_did() {
    let db = explained();
    let mut found = lines(&db, &format!("EXPLAIN ANALYZE {EVERY_OPERATOR}"));
    assert!(found.pop().unwrap().starts_with("Execution Time: "));
    assert!(found.pop().unwrap().starts_with("Planning Time: "));
    let plain = lines(&db, &format!("EXPLAIN {EVERY_OPERATOR}"));
    let number = |line: &str, name: &str| -> u64 {
        let after = line.split(&format!("{name}=")).nth(1).unwrap();
        after.split([' ', ')']).next().unwrap().parse().unwrap()
    };
    let counts: Vec<u64> = found.iter().map(|line| number(line, "rows")).collect();
    assert_eq!(counts, [5, 5, 5, 8, 20]);
    for (line, plain) in found.iter().zip(&plain) {
        assert!(
            line.starts_with(&format!("{plain} (actual rows=")),
            "{line}"
        );
    }
    let scan = found.pop().unwrap();
    assert_eq!(
        (number(&scan, "parts_read"), number(&scan, "bytes_read")),
        (2, 160)
    );
    assert!(found.iter().all(|line| !line.contains("_read")));
}

// -- the virtual tables -------------------------------------------------------------------

fn catalog_database() -> MemoryDb {
    let db = MemoryDb::default();
    db.run("CREATE TABLE events (ts BIGINT, name TEXT, score FLOAT, ok BOOLEAN) ORDER BY (ts)")
        .unwrap();
    db.run("CREATE TABLE users (id BIGINT) ORDER BY (id)")
        .unwrap();
    db
}

#[test]
fn the_virtual_tables_describe_the_user_tables() {
    let db = catalog_database();
    for table in [
        "pg_namespace",
        "pg_database",
        "pg_class",
        "pg_attribute",
        "pg_type",
        "information_schema.tables",
        "information_schema.columns",
    ] {
        assert!(
            !rows(&db, &format!("SELECT * FROM {table}")).is_empty(),
            "{table}"
        );
    }
    let tables = "SELECT table_name FROM information_schema.tables";
    let before = db.run(tables).unwrap();
    db.run("CREATE TABLE later (a INT) ORDER BY (a)").unwrap();
    assert_eq!(rows_of(Ok(before)), [[s("events")], [s("users")]]);
    assert_eq!(rows(&db, tables).len(), 3);

    let oids = rows(&db, "SELECT relname, oid FROM pg_class");
    let events = int(&oids[0][1]);
    let sql = "SELECT attnum, attname, atttypid, attlen FROM pg_attribute WHERE attrelid = ?";
    assert_eq!(
        rows_of(db.run_with(sql, &[Int(events)])),
        [
            [Int(1), s("ts"), Int(20), Int(8)],
            [Int(2), s("name"), Int(25), Int(-1)],
            [Int(3), s("score"), Int(701), Int(8)],
            [Int(4), s("ok"), Int(16), Int(1)],
        ]
    );
    let sql = "SELECT column_name, ordinal_position, data_type, numeric_precision \
               FROM information_schema.columns \
               WHERE table_schema = current_schema() AND table_name = 'events'";
    assert_eq!(
        rows(&db, sql),
        [
            [s("ts"), Int(1), s("bigint"), Int(64)],
            [s("name"), Int(2), s("text"), Null],
            [s("score"), Int(3), s("double precision"), Int(53)],
            [s("ok"), Int(4), s("boolean"), Null],
        ]
    );
}

#[test]
fn a_user_table_can_share_a_virtual_table_name() {
    let db = catalog_database();
    db.run("CREATE TABLE tables (a INT) ORDER BY (a)").unwrap();
    db.run("INSERT INTO tables (a) VALUES (1)").unwrap();
    assert_eq!(rows(&db, "SELECT * FROM tables"), [[Int(1)]]);
    db.run("CREATE TABLE public.pg_class (a INT) ORDER BY (a)")
        .unwrap();
    db.run("INSERT INTO public.pg_class (a) VALUES (2)")
        .unwrap();
    assert_eq!(rows(&db, "SELECT * FROM public.pg_class"), [[Int(2)]]);
    for sql in [
        "CREATE TABLE pg_type (id INT) ORDER BY (id)",
        "  INSERT INTO pg_type (id) VALUES (1)",
    ] {
        let error = error(&db, sql);
        assert!(
            error.message.contains("as in public.pg_type"),
            "{}",
            error.message
        );
        assert_eq!(error.position, Some(sql.len() - sql.trim_start().len()));
    }
    for table in ["information_schema.users", "pg_catalog.users", "nope.users"] {
        for sql in [
            format!("SELECT * FROM {table}"),
            format!("INSERT INTO {table} (id) VALUES (1)"),
        ] {
            assert_eq!(error(&db, &sql).code, Code::TableNotFound, "{sql}");
        }
    }
}

#[test]
fn nulls_follow_three_valued_logic_and_sort_greatest() {
    let db = catalog_database();
    let names = |rest: &str| -> Vec<String> {
        let sql = format!(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'events' {rest}"
        );
        rows(&db, &sql)
            .iter()
            .map(|row| text(&row[0]).to_string())
            .collect()
    };
    let all = &["ts", "name", "score", "ok"][..];
    for (condition, expected) in [
        ("numeric_precision = 64", &["ts"][..]),
        ("numeric_precision <> 64", &["score"]),
        ("numeric_precision > 0", &["ts", "score"]),
        ("NOT numeric_precision = 64", &["score"]),
        ("numeric_precision = numeric_precision", &["ts", "score"]),
        ("numeric_precision = 64 OR TRUE", all),
        ("NOT (numeric_precision = 64 AND FALSE)", all),
        ("NOT (numeric_precision = 64 AND TRUE)", &["score"]),
        ("NOT (numeric_precision = 64 OR FALSE)", &["score"]),
    ] {
        assert_eq!(
            names(&format!("AND ({condition})")),
            expected,
            "{condition}"
        );
    }
    for (order_by, expected) in [
        ("numeric_precision", ["score", "ts", "name", "ok"]),
        ("numeric_precision DESC", ["name", "ok", "ts", "score"]),
        (
            "numeric_precision, column_name DESC",
            ["score", "ts", "ok", "name"],
        ),
    ] {
        assert_eq!(
            names(&format!("ORDER BY {order_by}")),
            expected,
            "{order_by}"
        );
    }
}

#[test]
fn session_names_appear_everywhere() {
    let db = catalog_database();
    let session = Session {
        database: "mydb".into(),
        user: "ann".into(),
    };
    let run = |sql: &str| rows_of(Engine(&db).execute(sql, &[], &session));
    let sql = "SELECT current_database(), current_catalog, current_user, session_user";
    assert_eq!(run(sql), [[s("mydb"), s("mydb"), s("ann"), s("ann")]]);
    assert_eq!(run("SHOW session_authorization"), [[s("ann")]]);
    assert_eq!(run("SELECT datname FROM pg_database"), [[s("mydb")]]);
    let sql = "SELECT table_name FROM information_schema.tables \
               WHERE table_name = 'users' AND table_catalog = current_database()";
    assert_eq!(run(sql), [[s("users")]]);
    assert_eq!(
        db.run("SHOW \"DATESTYLE\"").unwrap().columns[0].0,
        "DateStyle"
    );
}
