//! The synthetic input: what a coding agent's workbench would record. Nothing is read from disk.

use std::fmt::Write as _;

use pipedb::types::{ColumnType, Row, Value};
use sha2::{Digest as _, Sha256};

pub struct Table {
    pub name: &'static str,
    pub columns: &'static [(&'static str, ColumnType)],
    /// In ascending order of [`Table::KEY`], which no two rows share.
    pub rows: Vec<Row>,
}

impl Table {
    /// The first two columns of every table: when it happened, then a unique ID.
    pub const KEY: [&'static str; 2] = ["ts", "id"];

    /// SHA-256 of the rows. Text is prefixed with its length, so that no two inputs look alike.
    pub fn hash(&self) -> String {
        let mut hasher = Sha256::new();
        for value in self.rows.iter().flatten() {
            match value {
                Value::Null => hasher.update(b"n"),
                Value::Int(number) => {
                    hasher.update(b"i");
                    hasher.update(number.to_le_bytes());
                }
                Value::Float(number) => {
                    hasher.update(b"f");
                    hasher.update(number.to_bits().to_le_bytes());
                }
                Value::Bool(flag) => hasher.update([b'b', u8::from(*flag)]),
                Value::Str(text) => {
                    hasher.update(b"s");
                    hasher.update((text.len() as u64).to_le_bytes());
                    hasher.update(text);
                }
            }
        }
        hasher.finalize().iter().fold(String::new(), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
    }
}

/// SplitMix64, written out so that a seed gives the same data whatever the dependencies' versions.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> i64 {
        (self.next() % limit) as i64
    }

    fn pick(&mut self, choices: &[&str]) -> String {
        choices[self.below(choices.len() as u64) as usize].to_owned()
    }

    /// From 1 to 2^`bits`, where small numbers are the most common, as with sizes and times.
    fn skewed(&mut self, bits: u64) -> i64 {
        let limit = 1 << (1 + self.below(bits));
        1 + self.below(limit)
    }

    fn session(&mut self) -> String {
        format!("session-{:04}", self.below(2_000))
    }
}

pub struct Dataset {
    pub events: Table,
    pub tool_calls: Table,
    pub token_usage: Table,
    /// Events later than those in `events`, to insert one at a time.
    pub single_events: Vec<Row>,
}

impl Dataset {
    const START: i64 = 1_760_000_000_000;
    const WORDS: [&str; 12] = [
        "read", "the", "plan", "ran", "tests", "for", "review", "edited", "module", "waiting",
        "on", "build",
    ];

    /// `rows` rows in each table, and `singles` more events. The same arguments always give the
    /// same data.
    pub fn generate(seed: u64, rows: usize, singles: usize) -> Self {
        // One generator per table, so that the size of one does not change the next.
        let mut seeds = Rng(seed);
        let mut events = Self::table(
            "events",
            &[
                ("ts", ColumnType::Int),
                ("id", ColumnType::Int),
                ("session", ColumnType::Str),
                ("kind", ColumnType::Str),
                ("actor", ColumnType::Str),
                ("bytes", ColumnType::Int),
                ("detail", ColumnType::Str),
            ],
            seeds.next(),
            rows + singles,
            |rng| {
                let words: Vec<_> = (0..4 + rng.below(8))
                    .map(|_| rng.pick(&Self::WORDS))
                    .collect();
                vec![
                    Value::Str(rng.session()),
                    Value::Str(rng.pick(&[
                        "message",
                        "tool_use",
                        "tool_result",
                        "status",
                        "error",
                    ])),
                    Value::Str(rng.pick(&["engineer", "reviewer", "planner", "owner"])),
                    Value::Int(rng.skewed(16)),
                    Value::Str(words.join(" ")),
                ]
            },
        );
        let single_events = events.rows.split_off(rows);
        let tool_calls = Self::table(
            "tool_calls",
            &[
                ("ts", ColumnType::Int),
                ("id", ColumnType::Int),
                ("session", ColumnType::Str),
                ("tool", ColumnType::Str),
                ("duration_ms", ColumnType::Int),
                ("ok", ColumnType::Bool),
            ],
            seeds.next(),
            rows,
            |rng| {
                vec![
                    Value::Str(rng.session()),
                    Value::Str(rng.pick(&["bash", "read", "edit", "write", "search", "fetch"])),
                    Value::Int(rng.skewed(17)),
                    Value::Bool(rng.below(20) > 0),
                ]
            },
        );
        let token_usage = Self::table(
            "token_usage",
            &[
                ("ts", ColumnType::Int),
                ("id", ColumnType::Int),
                ("session", ColumnType::Str),
                ("model", ColumnType::Str),
                ("input_tokens", ColumnType::Int),
                ("output_tokens", ColumnType::Int),
                ("cost_usd", ColumnType::Float),
            ],
            seeds.next(),
            rows,
            |rng| {
                let (input, output) = (rng.skewed(17), rng.skewed(13));
                vec![
                    Value::Str(rng.session()),
                    Value::Str(rng.pick(&["model-large", "model-medium", "model-small"])),
                    Value::Int(input),
                    Value::Int(output),
                    Value::Float((input * 3 + output * 15) as f64 / 1e6),
                ]
            },
        );
        Self {
            events,
            tool_calls,
            token_usage,
            single_events,
        }
    }

    /// `rest` makes the columns after the key.
    fn table(
        name: &'static str,
        columns: &'static [(&'static str, ColumnType)],
        seed: u64,
        rows: usize,
        rest: impl Fn(&mut Rng) -> Row,
    ) -> Table {
        let mut rng = Rng(seed);
        let mut ts = Self::START;
        let rows = (1..=rows as i64)
            .map(|id| {
                // Often 0, so that rows share a time as they do in real logs.
                ts += rng.below(4) * rng.below(500);
                let mut row = vec![Value::Int(ts), Value::Int(id)];
                row.extend(rest(&mut rng));
                row
            })
            .collect();
        Table {
            name,
            columns,
            rows,
        }
    }

    pub fn tables(&self) -> [&Table; 3] {
        [&self.events, &self.tool_calls, &self.token_usage]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hashes(seed: u64) -> Vec<String> {
        let data = Dataset::generate(seed, 500, 5);
        data.tables().iter().map(|table| table.hash()).collect()
    }

    #[test]
    fn a_seed_always_gives_the_same_rows() {
        assert_eq!(hashes(7), hashes(7));
        assert_ne!(hashes(7), hashes(8));
        // Pinned, so that a change to the generator is noticed: old reports stop being comparable.
        assert_eq!(
            hashes(42)[0],
            "0dd8964f08bc8351b497baf9eea14c72c680311a8430e74dadcf829fb72c293a"
        );
    }

    #[test]
    fn rows_are_in_ascending_and_unique_key_order() {
        let data = Dataset::generate(1, 2_000, 20);
        assert_eq!(data.single_events.len(), 20);
        let mut events = data.events.rows.clone();
        events.extend(data.single_events);
        for rows in [&events, &data.tool_calls.rows, &data.token_usage.rows] {
            assert!(
                rows.windows(2)
                    .all(|pair| Value::compare_rows(&pair[0][..2], &pair[1][..2]).is_lt())
            );
        }
    }
}
