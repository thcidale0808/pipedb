//! Write immutable Parts and read them for internal use.

use std::path::PathBuf;

use crate::core::batch::Column;
use crate::core::encoding::ColumnFile;
use crate::core::hooks::{Hooks, Step};
use crate::core::python::PyRepr;
use crate::core::remote::files::PartDir;
use crate::error::{Error, Result};
use crate::types::{ColumnType, Identifier, Row};

/// An immutable Part in one place, with columns in Table order.
#[derive(Debug)]
pub struct Part {
    dir: PartDir,
    columns: Vec<(String, ColumnType)>,
    hooks: Hooks,
}

impl Part {
    /// The Part in a local directory.
    pub fn new(path: impl Into<PathBuf>, schema: &[(String, String)]) -> Result<Self> {
        Self::at(PartDir::Local(path.into()), schema)
    }

    pub(crate) fn at(dir: PartDir, schema: &[(String, String)]) -> Result<Self> {
        let mut columns: Vec<(String, ColumnType)> = Vec::new();
        for (name, type_name) in schema {
            Identifier(name).validate()?;
            if columns.iter().any(|(seen, _)| seen == name) {
                return Err(Error::schema(format!("Duplicate column {}", PyRepr(name))));
            }
            let column_type = ColumnType::from_name(type_name).ok_or_else(|| {
                Error::schema(format!("Unknown column type {}", PyRepr(type_name)))
            })?;
            columns.push((name.clone(), column_type));
        }
        if columns.is_empty() {
            return Err(Error::schema("A Table must have at least one column"));
        }
        Ok(Self {
            dir,
            columns,
            hooks: Hooks::default(),
        })
    }

    pub fn with_hooks(mut self, hooks: Hooks) -> Self {
        self.hooks = hooks;
        self
    }

    /// Write the Part and return its first and last sorted rows, or None if empty.
    pub fn write(&self, sort_key: &[String], mut rows: Vec<Row>) -> Result<Option<(Row, Row)>> {
        let distinct = sort_key
            .iter()
            .enumerate()
            .all(|(index, name)| !sort_key[..index].contains(name));
        if sort_key.is_empty() || !distinct {
            return Err(Error::schema("Sort Key must contain distinct columns"));
        }
        let sort_positions = sort_key
            .iter()
            .map(|name| {
                self.columns
                    .iter()
                    .position(|(column, _)| column == name)
                    .ok_or_else(|| {
                        Error::schema(format!("Unknown Sort Key column {}", PyRepr(name)))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        if rows.iter().any(|row| row.len() != self.columns.len()) {
            return Err(Error::validation(
                "Row width does not match the Table schema",
            ));
        }

        self.dir.create()?;
        // A stable sort, so that rows with equal keys keep their order.
        rows.sort_by(|a, b| {
            sort_positions
                .iter()
                .map(|&index| a[index].compare(&b[index]))
                .find(|order| order.is_ne())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        for (index, (name, column_type)) in self.columns.iter().enumerate() {
            let data = ColumnFile::encode(*column_type, rows.iter().map(|row| &row[index]))?;
            self.dir.write(name, data)?;
            let path = self.dir.column(name);
            self.hooks.hit(Step::ColumnWritten(&path))?;
            self.dir.sync_column(name)?;
        }
        self.dir.sync()?;
        self.hooks.hit(Step::PartWritten(&self.dir.path()))?;
        Ok(rows.first().cloned().zip(rows.last().cloned()))
    }

    /// Read the Part in Table column order for internal use.
    pub fn read(&self) -> Result<Vec<Row>> {
        let columns: Vec<PartColumn> = self
            .columns
            .iter()
            .map(|(name, column_type)| (name.clone(), Some(*column_type)))
            .collect();
        let (rows, _) = PartRows::load(&self.dir, &columns, None, &self.hooks)?;
        Ok(rows.collect())
    }
}

/// The name of a column to read, and the type that its file must have, if that is known.
pub(crate) type PartColumn = (String, Option<ColumnType>);

/// The rows of a Part, built one at a time from its decoded columns.
pub(crate) struct PartRows {
    columns: Vec<Column>,
    row_count: usize,
    next: usize,
}

impl PartRows {
    /// Read and check these columns, and return their rows and the size of their files. Without a
    /// `row_count` to expect, the columns only have to agree.
    pub fn load(
        dir: &PartDir,
        columns: &[PartColumn],
        mut row_count: Option<u64>,
        hooks: &Hooks,
    ) -> Result<(Self, u64)> {
        let mut decoded = Vec::with_capacity(columns.len());
        let mut total_size = 0;
        for (name, expected_type) in columns {
            let path = dir.column(name);
            hooks.hit(Step::ReadColumn(&path))?;
            let data = dir.read(name)?;
            total_size += data.len() as u64;
            let (column_type, column) = ColumnFile::decode(&data)?;
            if expected_type.is_some_and(|expected| expected != column_type) {
                return Err(Error::corruption(format!(
                    "Unexpected column type in {}",
                    path.display()
                )));
            }
            let rows = column.len() as u64;
            if *row_count.get_or_insert(rows) != rows {
                return Err(Error::corruption(format!(
                    "Column row count does not match the Part in {}",
                    path.display()
                )));
            }
            decoded.push(column);
        }
        let rows = Self {
            row_count: decoded.first().map_or(0, Column::len),
            columns: decoded,
            next: 0,
        };
        Ok((rows, total_size))
    }
}

impl Iterator for PartRows {
    type Item = Row;

    fn next(&mut self) -> Option<Row> {
        if self.next == self.row_count {
            // A Scan keeps its Parts until it ends, so free the memory of this one now.
            self.columns = Vec::new();
            return None;
        }
        let row = self.columns.iter().map(|column| column.value(self.next));
        let row = row.collect();
        self.next += 1;
        Some(row)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let left = self.row_count - self.next;
        (left, Some(left))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;

    fn schema(columns: &[(&str, &str)]) -> Vec<(String, String)> {
        columns
            .iter()
            .map(|&(name, kind)| (name.into(), kind.into()))
            .collect()
    }

    fn row(key: i64, label: &str) -> Row {
        vec![Value::Int(key), Value::Str(label.into())]
    }

    #[test]
    fn round_trip_in_stable_sort_order() {
        let dir = tempfile::tempdir().unwrap();
        let part = Part::new(
            dir.path().join("p"),
            &schema(&[("key", "int"), ("label", "str")]),
        )
        .unwrap();
        let rows = vec![row(2, "first"), row(1, "low"), row(2, "second")];
        let ends = part.write(&["key".into()], rows).unwrap();
        assert_eq!(ends, Some((row(1, "low"), row(2, "second"))));
        assert_eq!(
            part.read().unwrap(),
            [row(1, "low"), row(2, "first"), row(2, "second")]
        );
        // A Part is immutable.
        let again = part.write(&["key".into()], vec![]).unwrap_err();
        assert!(again.message.starts_with("[Errno 17] File exists"));
    }

    fn part(path: PathBuf) -> Part {
        Part::new(path, &schema(&[("key", "int"), ("label", "str")])).unwrap()
    }

    #[test]
    fn an_empty_part_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let part = part(dir.path().join("p"));
        assert_eq!(part.write(&["key".into()], vec![]).unwrap(), None);
        assert!(part.read().unwrap().is_empty());
    }

    #[test]
    fn a_bad_sort_key_or_row_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p");
        for sort_key in [&[][..], &["unknown"], &["key", "key"]] {
            let sort_key: Vec<String> = sort_key.iter().map(|&name| name.into()).collect();
            let error = part(path.clone()).write(&sort_key, vec![]).unwrap_err();
            assert_eq!(error.code, crate::error::Code::SchemaInvalid);
        }
        let narrow = vec![vec![Value::Int(1)]];
        let error = part(path.clone())
            .write(&["key".into()], narrow)
            .unwrap_err();
        assert_eq!(error.code, crate::error::Code::ValueInvalid);
        assert!(!path.exists());
    }

    #[test]
    fn a_failed_write_keeps_its_files_and_cannot_be_retried() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p");
        let failing = part(path.clone()).with_hooks(Hooks::new(|step| match step {
            Step::ColumnWritten(_) => Err(Error::internal("interrupted")),
            _ => Ok(()),
        }));
        let write = |part: Part| part.write(&["key".into()], vec![row(1, "x")]);
        assert_eq!(write(failing).unwrap_err().message, "interrupted");
        assert!(path.join("key.col").is_file());
        let retried = write(part(path)).unwrap_err().message;
        assert!(retried.starts_with("[Errno 17] File exists"), "{retried}");
    }

    #[test]
    fn inconsistent_columns_are_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let ids = Part::new(dir.path(), &schema(&[("id", "int")])).unwrap();
        ColumnFile(&dir.path().join("id.col"))
            .write(ColumnType::Int, [&Value::Int(1)])
            .unwrap();
        ids.read().unwrap();
        let both = Part::new(dir.path(), &schema(&[("id", "int"), ("value", "str")])).unwrap();
        let value = dir.path().join("value.col");
        let corrupt = || {
            assert_eq!(
                both.read().unwrap_err().code,
                crate::error::Code::DataCorrupt
            )
        };
        corrupt(); // missing
        ColumnFile(&value)
            .write(ColumnType::Bool, [&Value::Bool(true)])
            .unwrap();
        corrupt(); // another type
        ColumnFile(&value)
            .write(ColumnType::Str, std::iter::empty::<&Value>())
            .unwrap();
        corrupt(); // another number of rows
    }
}
