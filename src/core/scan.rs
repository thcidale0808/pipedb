//! Reading a Table's rows in Sort Key order, by merging its Parts. A Part is read only when its
//! first row is due.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value as Json;

use crate::core::database::{OpenGuard, PartEntry, PartStats, TableDef};
use crate::core::encoding::ColumnFile;
use crate::core::hooks::{Hooks, Step};
use crate::core::jsonl::Record;
use crate::core::merge::PartPin;
use crate::core::python::{PyJson, PyPath};
use crate::error::{Error, IoContext, Result};
use crate::types::{Input, Row, Value};

/// Called after each Part is read, with the bytes of the column files read.
pub type OnRead = Box<dyn FnMut(u64) + Send>;

impl PartEntry {
    /// Read a Part's entry from its folded Part Registry record.
    pub(crate) fn from_record(record: &Record) -> Result<Self> {
        let field = |key: &str| record.get(key).ok_or_else(|| Error::key(key));
        let text = |key: &str| {
            field(key)?
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::internal(format!("Part {key} must be a string")))
        };
        let stats = record.get("stats").filter(|stats| PyJson(stats).truthy());
        Ok(Self {
            part_id: text("part_id")?,
            path: text("path")?,
            row_count: PyJson(field("row_count")?).unsigned().unwrap_or(u64::MAX),
            stats: stats.map(PartStats::from_json).transpose()?,
            pin: None,
        })
    }
}

impl PartStats {
    fn from_json(stats: &Json) -> Result<Self> {
        let key = |name: &str| -> Result<Row> {
            stats
                .get(name)
                .ok_or_else(|| Error::key(name))?
                .as_array()
                .ok_or_else(|| Error::internal("Part stats must hold lists"))?
                .iter()
                .map(|value| match Input::from(value) {
                    Input::None => Ok(Value::Null),
                    Input::Int(number) => Ok(Value::Int(number)),
                    Input::Float(number) => Ok(Value::Float(number)),
                    Input::Str(text) => Ok(Value::Str(text)),
                    Input::Bool(flag) => Ok(Value::Bool(flag)),
                    _ => Err(Error::internal("Part stats must hold column values")),
                })
                .collect()
        };
        Ok(Self {
            min: key("min")?,
            max: key("max")?,
        })
    }
}

/// Rows of a snapshot in Sort Key order, read lazily.
///
/// Creating it checks the projection but reads nothing. Iterating merges the Parts: a Part is
/// read whole, but only once the merge reaches its first row. It ends after the first error,
/// and one from [`crate::core::database::Database::scan`] fails once the Database closes.
pub struct SnapshotScan {
    parts: Vec<PartRows>,
    /// The number of columns in the Sort Key.
    key_width: usize,
    output_positions: Vec<usize>,
    on_read: Option<OnRead>,
    hooks: Hooks,
    guard: Option<OpenGuard>,
    heap: BinaryHeap<Reverse<Entry>>,
    resume: Resume,
}

impl SnapshotScan {
    pub fn new(
        data_dir: &Path,
        table: &TableDef,
        parts: Vec<PartEntry>,
        columns: Option<&[String]>,
        on_read: Option<OnRead>,
    ) -> Result<Self> {
        let schema: Vec<&String> = table.columns.iter().map(|(name, _)| name).collect();
        let projection: Vec<&String> = match columns {
            Some(columns) => columns.iter().collect(),
            None => schema.clone(),
        };
        let valid = projection
            .iter()
            .enumerate()
            .all(|(index, name)| !projection[..index].contains(name) && schema.contains(name));
        if projection.is_empty() || !valid {
            return Err(Error::schema(
                "Scan requires distinct columns from the Table",
            ));
        }

        // Read the Sort Key columns first, so that a row's key is its first values.
        let mut needed: Vec<String> = Vec::new();
        for name in table.sort_key.iter().chain(projection.iter().copied()) {
            if !needed.contains(name) {
                needed.push(name.clone());
            }
        }
        let output_positions = projection
            .iter()
            .filter_map(|name| needed.iter().position(|column| column == *name))
            .collect();
        let parts = parts
            .into_iter()
            .map(|part| PartRows::new(data_dir, part, needed.clone()))
            .collect::<Result<_>>()?;
        Ok(Self {
            parts,
            key_width: table.sort_key.len(),
            output_positions,
            on_read,
            hooks: Hooks::default(),
            guard: None,
            heap: BinaryHeap::new(),
            resume: Resume::Start,
        })
    }

    pub(crate) fn with_hooks(mut self, hooks: Hooks) -> Self {
        self.hooks = hooks;
        self
    }

    /// Fail every later read once the Database closes.
    pub(crate) fn guarded(mut self, guard: OpenGuard) -> Self {
        self.guard = Some(guard);
        self
    }

    /// The next row of a Part, reading the Part on first use.
    fn pull(&mut self, part: usize) -> Result<Option<Row>> {
        let rows = &mut self.parts[part];
        if rows.values.is_none() {
            let (values, size) = rows.load(self.on_read.is_some(), &self.hooks)?;
            rows.values = Some(values);
            // The rows are in memory, so a merge may delete the files.
            rows.pin = None;
            if let Some(on_read) = &mut self.on_read {
                on_read(size);
            }
        }
        Ok(rows.next_row())
    }

    fn start(&mut self) -> Result<()> {
        for part in 0..self.parts.len() {
            // A Part without stats is read first, because its smallest Sort Key is unknown.
            let (key, row) = match &self.parts[part].smallest_key {
                Some(key) => (key.clone(), None),
                None => match self.pull(part)? {
                    Some(row) => (row[..self.key_width].to_vec(), Some(row)),
                    None => continue,
                },
            };
            self.heap.push(Reverse(Entry { key, part, row }));
        }
        Ok(())
    }

    fn output(&self, row: &[Value]) -> Row {
        let positions = &self.output_positions;
        positions.iter().map(|&index| row[index].clone()).collect()
    }

    fn merge(&mut self) -> Result<Option<Row>> {
        loop {
            match self.resume {
                Resume::Start => {
                    self.start()?;
                    self.resume = Resume::Merge;
                }
                Resume::Merge => {
                    let remaining = self.heap.len();
                    let Some(mut top) = self.heap.peek_mut() else {
                        self.resume = Resume::Done;
                        continue;
                    };
                    let row = top.0.row.take();
                    let part = top.0.part;
                    drop(top);
                    if remaining > 1 {
                        self.resume = Resume::Advance;
                    } else {
                        self.heap.clear();
                        self.resume = Resume::Drain(part);
                    }
                    if let Some(row) = row {
                        return Ok(Some(self.output(&row)));
                    }
                }
                Resume::Advance => {
                    if let Some(part) = self.heap.peek().map(|top| top.0.part) {
                        let row = self.pull(part)?;
                        let width = self.key_width;
                        if let Some(mut top) = self.heap.peek_mut() {
                            match row {
                                Some(row) => {
                                    top.0.key = row[..width].to_vec();
                                    top.0.row = Some(row);
                                }
                                None => {
                                    PeekMut::pop(top);
                                }
                            }
                        }
                    }
                    self.resume = Resume::Merge;
                }
                Resume::Drain(part) => {
                    let row = self.pull(part)?;
                    return Ok(row.map(|row| self.output(&row)));
                }
                Resume::Done => return Ok(None),
            }
        }
    }

    fn check_open(&self) -> Result<()> {
        self.guard.as_ref().map_or(Ok(()), OpenGuard::check)
    }

    fn guarded_row(&mut self) -> Result<Option<Row>> {
        self.check_open()?;
        let row = self.merge()?;
        if row.is_some() {
            self.check_open()?;
        }
        Ok(row)
    }
}

impl Iterator for SnapshotScan {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        if matches!(self.resume, Resume::Done) {
            return None;
        }
        let row = self.guarded_row().transpose();
        if !matches!(row, Some(Ok(_))) {
            self.resume = Resume::Done;
            self.heap.clear();
        }
        row
    }
}

/// The next row of one Part. It is None until the Part is read; the entry then reaches the top
/// of the heap exactly when its first row is due.
struct Entry {
    key: Row,
    part: usize,
    row: Option<Row>,
}

/// Entries are ordered by Sort Key, then by the order of the Snapshot.
impl Ord for Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        Value::compare_rows(&self.key, &other.key).then(self.part.cmp(&other.part))
    }
}

impl PartialOrd for Entry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Entry {}

#[derive(Clone, Copy)]
enum Resume {
    Start,
    /// Choose the next row from the heap.
    Merge,
    /// Replace the top of the heap with the next row of its Part.
    Advance,
    /// Only one Part is left: yield the rest of it.
    Drain(usize),
    Done,
}

/// The sorted rows of one Part, read from disk when the first row is pulled.
struct PartRows {
    path: PathBuf,
    row_count: u64,
    columns: Vec<String>,
    smallest_key: Option<Row>,
    /// The values of each column that are still to be yielded, once read.
    values: Option<Vec<std::vec::IntoIter<Value>>>,
    pin: Option<PartPin>,
}

impl PartRows {
    fn new(data_dir: &Path, part: PartEntry, columns: Vec<String>) -> Result<Self> {
        Ok(Self {
            // pathlib drops the separators and `.` components that a plain join keeps.
            path: PyPath(&data_dir.join(part.path)).absolute()?,
            row_count: part.row_count,
            columns,
            smallest_key: part.stats.map(|stats| stats.min),
            values: None,
            pin: part.pin,
        })
    }

    /// Read the columns, returning their values and the size of their files, which is 0 when
    /// nobody asked for it.
    fn load(&self, measure: bool, hooks: &Hooks) -> Result<(Vec<std::vec::IntoIter<Value>>, u64)> {
        let mut values = Vec::with_capacity(self.columns.len());
        let mut total_size = 0;
        for name in &self.columns {
            let path = self.path.join(format!("{name}.col"));
            hooks.hit(Step::ReadColumn(&path))?;
            if measure {
                total_size += match fs::metadata(&path) {
                    Ok(metadata) => metadata.len(),
                    // Reading it reports what is wrong.
                    Err(error) if ColumnFile::is_bad_path(&error) => 0,
                    Err(error) => return Err(error).at(&path),
                };
            }
            let (_, column) = ColumnFile(&path).read_in_part()?;
            if column.len() as u64 != self.row_count {
                return Err(Error::corruption(format!(
                    "Column row count does not match the Part in {}",
                    path.display()
                )));
            }
            values.push(column.into_iter());
        }
        Ok((values, total_size))
    }

    fn next_row(&mut self) -> Option<Row> {
        let columns = self.values.get_or_insert_default();
        let row: Row = columns.iter_mut().filter_map(Iterator::next).collect();
        (row.len() == self.columns.len()).then_some(row)
    }
}
