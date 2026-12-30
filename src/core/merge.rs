//! Replacing several of a Table's Parts with one that holds the same rows.
//!
//! A merge is an Operation. It writes the new Part while it is inactive, then publishes it with a
//! single Part Registry record, which commits it: after that record a crash is finished at the next
//! start, and before it the merge counts as failed.
//!
//! The replaced Parts are retired, not deleted: their files stay and they are no longer Active.

use std::ops::Range;

use serde_json::json;

use crate::core::database::{PartEntry, PartStats, TableDef};
use crate::core::hooks::Hooks;
use crate::core::part::Part;
use crate::core::remote::files::PartFiles;
use crate::core::system::SystemTables;
use crate::error::{Error, Result};
use crate::types::Row;

/// Which run of a Table's Parts is merged next.
///
/// A run is adjacent in Snapshot order, so that a merge never reorders rows with equal Sort
/// Keys, and no Part in it holds more rows than the others together, so that each merge at least
/// doubles the Part a row is in. A Part over half of `max_rows` is therefore left as it is.
#[derive(Debug, Clone, Copy)]
pub struct MergePolicy {
    /// The most rows of a merged Part, which also bounds the memory a merge needs. A Part is
    /// read whole, so a bigger one makes a query that needs few of its rows slower.
    pub max_rows: u64,
    /// The fewest and the most Parts in one merge.
    pub min_parts: usize,
    pub max_parts: usize,
}

impl Default for MergePolicy {
    fn default() -> Self {
        Self {
            max_rows: 65_536,
            min_parts: 4,
            max_parts: 64,
        }
    }
}

impl MergePolicy {
    /// The longest run that may be merged, and of those the one with the fewest rows.
    pub fn select(&self, parts: &[PartEntry]) -> Option<Range<usize>> {
        let mut best: Option<(Range<usize>, u64)> = None;
        for start in 0..parts.len() {
            let (mut total, mut largest) = (0u64, 0u64);
            for (end, part) in (start + 1..).zip(&parts[start..]).take(self.max_parts) {
                total = total.saturating_add(part.row_count);
                largest = largest.max(part.row_count);
                if total > self.max_rows {
                    break;
                }
                let length = end - start;
                let better = best.as_ref().is_none_or(|(run, rows)| {
                    length > run.len() || (length == run.len() && total < *rows)
                });
                if length >= self.min_parts && largest <= total - largest && better {
                    best = Some((start..end, total));
                }
            }
        }
        best.map(|(run, _)| run)
    }
}

/// Fail if the Operation of one of `inputs` has not committed. Its Part is Active only because
/// marking it failed did not work either, until the next start deactivates it, and merging it
/// would keep its rows for good.
pub(crate) fn check_committed(system: &mut SystemTables, inputs: &[PartEntry]) -> Result<()> {
    for input in inputs {
        let part = system.parts.records()?.get(&input.part_id);
        // A merged Part is committed by the record that published it.
        if part.is_some_and(|part| part.contains_key("replaces")) {
            continue;
        }
        let op_id = part
            .and_then(|part| part.get("op_id"))
            .map(ToString::to_string);
        let operation = match op_id {
            Some(op_id) => system.log.records()?.get(&op_id),
            None => None,
        };
        if operation.and_then(|operation| operation.get("status")) != Some(&json!("committed")) {
            let part_id = &input.part_id;
            let message = format!("Part {part_id} is of an Operation that has not committed");
            return Err(Error::validation(message));
        }
    }
    Ok(())
}

/// A started merge, whose Part is registered and not yet published.
pub(crate) struct MergeOperation {
    op_id: u64,
    part_id: String,
    path: String,
    replaced: Vec<String>,
}

impl MergeOperation {
    /// Log the Operation and register the Part that will replace `inputs`.
    pub fn start(
        system: &mut SystemTables,
        files: &PartFiles,
        table: &TableDef,
        inputs: &[PartEntry],
    ) -> Result<Self> {
        let op_id = system.next_op_id()?;
        let part_id = system.next_part_id()?;
        let operation = Self {
            op_id,
            path: files.new_path(&table.name, &part_id),
            part_id,
            replaced: inputs.iter().map(|part| part.part_id.clone()).collect(),
        };
        let rows = inputs.iter().map(|part| part.row_count).sum();
        let source = json!({"kind": "merge", "parts": operation.replaced});
        let registered = system
            .log
            .start(op_id, &table.name, "merge", Some(source))
            .and_then(|()| {
                let (name, path) = (&table.name, &operation.path);
                system
                    .parts
                    .add_part(&operation.part_id, name, path, op_id, rows)
            });
        match registered {
            Ok(()) => Ok(operation),
            Err(error) => {
                operation.abandon(system, files, table);
                Err(error)
            }
        }
    }

    pub fn op_id(&self) -> u64 {
        self.op_id
    }

    /// Where the merged Part is to be written, relative to the data directory.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Replace the inputs with the written Part.
    pub fn publish(&self, system: &mut SystemTables, stats: &PartStats) -> Result<()> {
        system
            .parts
            .replace_parts(&self.part_id, &self.replaced, &stats.min, &stats.max)?;
        // The merge is committed. Should this fail, the next start records it.
        let _ = system.log.set_status(self.op_id, "committed");
        Ok(())
    }

    /// Fail the Operation and delete what it wrote, which no reader has seen, unless its Part
    /// was published after all. The Parts it was to replace are left as they are.
    pub fn abandon(&self, system: &mut SystemTables, files: &PartFiles, table: &TableDef) {
        system.parts.reload();
        let published = system.parts.records().map(|parts| {
            let flag = parts.get(&self.part_id).and_then(|part| part.get("active"));
            flag == Some(&json!(true))
        });
        // If it was, or that cannot be told, leave everything to the next start.
        if matches!(published, Ok(false)) {
            // Startup recovery finishes a cleanup that fails.
            let _ = system
                .log
                .set_status(self.op_id, "failed")
                .and_then(|()| system.finish_failed(self.op_id));
            files.remove(
                &self.path,
                table.columns.iter().map(|(name, _)| name.as_str()),
            );
        }
    }
}

/// Writes one Part that holds the rows of several Parts of one Table.
pub struct PartMerge<'a> {
    pub files: &'a PartFiles,
    pub table: &'a TableDef,
    pub hooks: &'a Hooks,
}

impl PartMerge<'_> {
    /// Every row of `parts`, in the order the Parts are given. Fails if a Part does not hold
    /// the Table's columns and as many rows as the Part Registry says.
    pub fn read(&self, parts: &[PartEntry]) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        for entry in parts {
            let read = self.part(&entry.path)?.read()?;
            if read.len() as u64 != entry.row_count {
                let message = format!("Row count does not match the Part in {}", entry.path);
                return Err(Error::corruption(message));
            }
            rows.extend(read);
        }
        Ok(rows)
    }

    /// Write `rows` as a new Part at `path`, sorted by the Sort Key, and return its stats.
    /// Rows with equal Sort Keys keep the order they are given in.
    pub fn write(&self, path: &str, rows: Vec<Row>) -> Result<PartStats> {
        let (first, last) = self
            .part(path)?
            .write(&self.table.sort_key, rows)?
            .ok_or_else(|| Error::validation("A merge needs at least one row"))?;
        Ok(PartStats {
            min: self.table.key_of(&first),
            max: self.table.key_of(&last),
        })
    }

    fn part(&self, path: &str) -> Result<Part> {
        let part = Part::at(self.files.part(path), &self.table.schema())?;
        Ok(part.with_hooks(self.hooks.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnType, Value};

    fn table() -> TableDef {
        TableDef {
            name: "t".into(),
            columns: vec![
                ("label".into(), ColumnType::Str),
                ("id".into(), ColumnType::Int),
                ("score".into(), ColumnType::Float),
                ("ok".into(), ColumnType::Bool),
            ],
            sort_key: vec!["id".into(), "label".into()],
            op_id: 1,
        }
    }

    fn row(part: i64, index: i64) -> Row {
        // Keys repeat within a Part and across Parts, and some whole rows do too.
        let id = (index * 7 + part) % 5;
        vec![
            Value::Str(["a", "b"][(index % 2) as usize].into()),
            Value::Int(id),
            Value::Float((index % 3) as f64),
            Value::Bool(part % 2 == 0),
        ]
    }

    fn entry(path: &str, row_count: usize, stats: PartStats) -> PartEntry {
        PartEntry {
            part_id: "000000000001".into(),
            path: path.into(),
            row_count: row_count as u64,
            stats: Some(stats),
        }
    }

    fn selected(rows: &[u64]) -> Option<Range<usize>> {
        let policy = MergePolicy {
            max_rows: 100,
            min_parts: 3,
            max_parts: 5,
        };
        let parts: Vec<PartEntry> = rows
            .iter()
            .map(|&row_count| {
                let stats = PartStats {
                    min: Vec::new(),
                    max: Vec::new(),
                };
                entry("p", row_count as usize, stats)
            })
            .collect();
        policy.select(&parts)
    }

    #[test]
    fn a_policy_picks_a_bounded_run_of_similar_parts() {
        for (rows, expected) in [
            (&[][..], None),
            // Too few.
            (&[1, 1], None),
            (&[1, 1, 1], Some(0..3)),
            // At most `max_parts`, the fewest rows first.
            (&[2, 2, 2, 2, 2, 1], Some(1..6)),
            // At most `max_rows`.
            (&[40, 40, 40], None),
            (&[30, 30, 30, 30], Some(0..3)),
            // A Part is not rewritten to add a few rows to it.
            (&[50, 1, 1], None),
            (&[50, 1, 1, 1], Some(1..4)),
            (&[3, 1, 1, 1], Some(0..4)),
            // A big Part splits the runs, which are never joined over it.
            (&[1, 1, 90, 1, 1], None),
            (&[1, 1, 90, 1, 1, 1], Some(3..6)),
            (&[u64::MAX, u64::MAX, u64::MAX], None),
        ] {
            assert_eq!(selected(rows), expected, "{rows:?}");
        }
    }

    #[test]
    fn a_merged_part_matches_a_reference_sort() {
        let dir = tempfile::tempdir().unwrap();
        let (table, hooks) = (table(), Hooks::default());
        let merge = PartMerge {
            files: &PartFiles::local(dir.path()),
            table: &table,
            hooks: &hooks,
        };

        let mut inputs = Vec::new();
        let mut reference = Vec::new();
        for part in 0..4 {
            let rows: Vec<Row> = (0..20 + part).map(|index| row(part, index)).collect();
            reference.extend(rows.clone());
            let path = format!("p{part}");
            let count = rows.len();
            let stats = merge.write(&path, rows).unwrap();
            inputs.push(entry(&path, count, stats));
        }
        // What one stable sort of every row, in the order inserted, gives.
        reference.sort_by(|a, b| Value::compare_rows(&table.key_of(a), &table.key_of(b)));

        let rows = merge.read(&inputs).unwrap();
        let stats = merge.write("merged", rows).unwrap();
        let merged = merge.part("merged").unwrap().read().unwrap();

        assert_eq!(merged, reference);
        assert_eq!(stats.min, table.key_of(&reference[0]));
        assert_eq!(stats.max, table.key_of(reference.last().unwrap()));
    }

    #[test]
    fn a_part_with_another_row_count_is_not_merged() {
        let dir = tempfile::tempdir().unwrap();
        let (table, hooks) = (table(), Hooks::default());
        let merge = PartMerge {
            files: &PartFiles::local(dir.path()),
            table: &table,
            hooks: &hooks,
        };
        let stats = merge.write("p", vec![row(0, 0)]).unwrap();
        let error = merge.read(&[entry("p", 2, stats)]).unwrap_err();
        assert_eq!(error.code, crate::error::Code::DataCorrupt);
    }
}
