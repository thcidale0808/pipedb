//! Write immutable Parts and read them for internal use.

use std::path::PathBuf;

use crate::core::encoding::ColumnFile;
use crate::core::hooks::{Hooks, Step};
use crate::core::python::PyRepr;
use crate::core::remote::files::PartDir;
use crate::error::{Error, Result};
use crate::types::{ColumnType, Identifier, Row, Value};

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
        let mut columns: Vec<Vec<Value>> = Vec::new();
        for (name, expected_type) in &self.columns {
            let path = self.dir.column(name);
            self.hooks.hit(Step::ReadColumn(&path))?;
            let (column_type, values) = ColumnFile::decode(&self.dir.read(name)?)?;
            if column_type != *expected_type {
                return Err(Error::corruption(format!(
                    "Unexpected column type in {}",
                    path.display()
                )));
            }
            if columns
                .first()
                .is_some_and(|first| first.len() != values.len())
            {
                return Err(Error::corruption(format!(
                    "Column row count does not match the Part in {}",
                    path.display()
                )));
            }
            columns.push(values);
        }
        let row_count = columns.first().map_or(0, Vec::len);
        let mut columns: Vec<_> = columns.into_iter().map(Vec::into_iter).collect();
        Ok((0..row_count)
            .map(|_| columns.iter_mut().filter_map(Iterator::next).collect())
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
