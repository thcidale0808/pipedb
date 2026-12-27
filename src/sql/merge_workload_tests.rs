//! A fixed selective workload, run before and after its Parts are merged. Both times are printed
//! by `cargo test --release merge_workload -- --nocapture`.

use std::path::Path;

use super::*;
use crate::core::merge::MergePolicy;

/// The default policy merges all of them into one Part.
const PARTS: i64 = 32;
const ROWS: i64 = 2_000;
const RUNS: usize = 7;

const QUERIES: [&str; 2] = [
    "SELECT ts, \"user\", score FROM events WHERE ts >= 32000 AND ts < 32100",
    "SELECT ts, \"user\" FROM events WHERE ts >= 12340 AND ts < 12345",
];

/// What `EXPLAIN ANALYZE` reports of a Query's Scan, and the median time of the Query.
struct Measured {
    rows: Vec<Row>,
    parts_read: u64,
    bytes_read: u64,
    milliseconds: f64,
}

fn run(db: &Database, sql: &str) -> Vec<Row> {
    let result = Engine(db).execute(sql, &[], &Session::default());
    result.unwrap().collect::<Result<_>>().unwrap()
}

fn measure(db: &Database, sql: &str) -> Measured {
    let mut times = Vec::new();
    let (mut parts_read, mut bytes_read) = (0, 0);
    for _ in 0..RUNS {
        for row in run(db, &format!("EXPLAIN ANALYZE {sql}")) {
            let Value::Str(line) = &row[0] else {
                unreachable!("a plan is text");
            };
            let number = |name: &str| {
                let rest = line.split_once(name)?.1;
                rest.split([' ', ')']).next().map(str::to_owned)
            };
            if let Some(found) = number("parts_read=") {
                parts_read = found.parse().unwrap();
                bytes_read = number("bytes_read=").unwrap().parse().unwrap();
            }
            if let Some(found) = number("Execution Time: ") {
                times.push(found.parse::<f64>().unwrap());
            }
        }
    }
    times.sort_by(f64::total_cmp);
    Measured {
        rows: run(db, sql),
        parts_read,
        bytes_read,
        milliseconds: times[times.len() / 2],
    }
}

/// A number that looks random, the same on every run (SplitMix64).
fn scrambled(number: i64) -> u64 {
    let mut mixed = (number as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

/// A Database of `PARTS` Parts, where `ts` gives the key of a row of a Part. The other values
/// depend only on the key, not on the Part a row arrives in.
fn database(dir: &Path, ts: impl Fn(i64, i64) -> i64) -> Database {
    let db = Database::open(dir).unwrap();
    run(
        &db,
        "CREATE TABLE events (ts BIGINT, \"user\" TEXT, score DOUBLE PRECISION) ORDER BY (ts)",
    );
    let columns = ["ts", "user", "score"].map(String::from);
    for part in 0..PARTS {
        let rows: Vec<Row> = (0..ROWS)
            .map(|row| {
                let ts = ts(part, row);
                vec![
                    Value::Int(ts),
                    Value::Str(format!("user-{}", scrambled(ts) % 1000)),
                    Value::Float((scrambled(-ts) % 10_000) as f64 / 100.0),
                ]
            })
            .collect();
        db.insert_from_statement("events", &columns, &rows).unwrap();
    }
    db
}

/// Measure every Query before and after merging, and print both.
fn compare(name: &str, ts: impl Fn(i64, i64) -> i64) -> Vec<(Measured, Measured)> {
    let dir = tempfile::tempdir().unwrap();
    let db = database(dir.path(), ts);
    let before: Vec<Measured> = QUERIES.iter().map(|sql| measure(&db, sql)).collect();
    let policy = MergePolicy::default();
    db.merge("events", |parts| policy.select(parts))
        .unwrap()
        .unwrap();
    let after = QUERIES.iter().map(|sql| measure(&db, sql));
    let measured: Vec<(Measured, Measured)> = before.into_iter().zip(after).collect();
    for (sql, (before, after)) in QUERIES.iter().zip(&measured) {
        println!("{name}: {sql}");
        for (when, m) in [("before", before), ("after", after)] {
            println!(
                "  {when:6} rows={} parts_read={} bytes_read={} time={:.3} ms",
                m.rows.len(),
                m.parts_read,
                m.bytes_read,
                m.milliseconds
            );
        }
        assert!(!before.rows.is_empty());
        assert_eq!(after.rows, before.rows, "{name}: {sql}");
        assert!(after.parts_read <= before.parts_read, "{name}: {sql}");
    }
    measured
}

#[test]
fn merging_overlapping_parts_opens_fewer_and_reads_no_more() {
    // Keys in no order, so every Part spans the whole range and may hold a match. Bytes can
    // still grow where the rows of one Part compress better than they do among others, as
    // evenly spaced keys or a value repeated through a batch would.
    let scrambled_key = |part, row| (scrambled(part * ROWS + row) % (PARTS * ROWS) as u64) as i64;
    for (before, after) in compare("overlapping", scrambled_key) {
        assert_eq!((before.parts_read, after.parts_read), (PARTS as u64, 1));
        assert!(after.bytes_read <= before.bytes_read);
    }
}

#[test]
fn merging_parts_in_key_order_reads_more_for_a_selective_query() {
    // Each Part has its own range of keys, so pruning already skipped all but one. This is the
    // cost of reading Parts whole, which the policy's `max_rows` bounds.
    for (before, after) in compare("in key order", |part, row| part * ROWS + row) {
        assert_eq!((before.parts_read, after.parts_read), (1, 1));
        assert!(after.bytes_read > before.bytes_read);
    }
}
