//! Validate and insert rows from statements and CSV files.

use std::path::Path;

use serde_json::{Value as Json, json};

use crate::core::csv::{CsvError, CsvReader};
use crate::core::database::TableDef;
use crate::core::hooks::Hooks;
use crate::core::jsonl::Record;
use crate::core::part::Part;
use crate::core::python::{PyJson, PyNumber, PyPath, PyRepr};
use crate::core::remote::files::PartFiles;
use crate::core::system::SystemTables;
use crate::error::{Code, CsvFailure, Error, Result};
use crate::types::{ColumnType, Input, Row, Value};

/// A field of a CSV record.
pub struct CsvField<'a>(pub &'a str);

impl CsvField<'_> {
    /// Parse and validate the field for the given column type.
    pub fn parse(&self, column_type: ColumnType) -> Result<Value> {
        let text = self.0;
        if text.is_empty() {
            return Err(Error::validation("Expected a non-empty CSV field"));
        }
        let invalid = || Error::validation(format!("Invalid {column_type} CSV field"));
        let value = match column_type {
            ColumnType::Int => Input::integer(PyNumber(text).int_digits().ok_or_else(invalid)?),
            ColumnType::Float => Input::Float(PyNumber(text).float().ok_or_else(invalid)?),
            ColumnType::Bool => match text.to_lowercase().as_str() {
                "true" => Input::Bool(true),
                "false" => Input::Bool(false),
                _ => return Err(Error::validation("Expected true or false in a CSV field")),
            },
            ColumnType::Str => Input::Str(text.to_owned()),
        };
        column_type.validate(&value)
    }
}

impl TableDef {
    /// Read a Table's definition from its Catalog record.
    pub(crate) fn from_record(record: &Record) -> Result<Self> {
        Self::read(record, None)
    }

    /// Read a definition, giving an unknown column type the type of `unknown` if there is one.
    fn read(record: &Record, unknown: Option<ColumnType>) -> Result<Self> {
        let list = |key: &str| {
            record
                .get(key)
                .ok_or_else(|| Error::key(key))?
                .as_array()
                .ok_or_else(|| Error::internal(format!("Table {key} must be a list")))
        };
        let columns = list("columns")?
            .iter()
            .map(|column| match column.as_array().map(Vec::as_slice) {
                Some([name, type_name]) => {
                    let column_type = type_name
                        .as_str()
                        .and_then(ColumnType::from_name)
                        .or(unknown)
                        .ok_or_else(|| {
                            let shown = PyJson(type_name);
                            Error::internal(format!("{shown} is not a valid ColumnType"))
                        })?;
                    Ok((PyJson(name).text(), column_type))
                }
                _ => Err(Error::internal("Table columns must be pairs")),
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            name: PyJson(record.get("table").unwrap_or(&Json::Null)).text(),
            columns,
            sort_key: list("sort_key")?
                .iter()
                .map(|name| PyJson(name).text())
                .collect(),
            op_id: record
                .get("op_id")
                .and_then(|op_id| PyJson(op_id).unsigned())
                .unwrap_or(0),
        })
    }

    /// The definition of a visible Table.
    pub(crate) fn find(system: &mut SystemTables, name: &str) -> Result<Self> {
        Self::read(&Self::record(system, name)?, None)
    }

    /// [`TableDef::find`] for a scan, with the columns whose type in the Catalog is unknown.
    /// Python scans such a Table, so this does too, and gives them the type `str`.
    pub(crate) fn find_for_scan(
        system: &mut SystemTables,
        name: &str,
    ) -> Result<(Self, Vec<String>)> {
        let record = Self::record(system, name)?;
        let definition = Self::read(&record, Some(ColumnType::Str))?;
        let listed = record.get("columns").and_then(Json::as_array);
        let untyped = definition
            .columns
            .iter()
            .zip(listed.into_iter().flatten())
            .filter(|(_, column)| column[1].as_str().and_then(ColumnType::from_name).is_none())
            .map(|((name, _), _)| name.clone())
            .collect();
        Ok((definition, untyped))
    }

    pub(crate) fn record(system: &mut SystemTables, name: &str) -> Result<Record> {
        system
            .committed_tables()?
            .into_iter()
            .find(|record| record.get("table").and_then(Json::as_str) == Some(name))
            .ok_or_else(|| Error::table_not_found(format!("Table {} does not exist", PyRepr(name))))
    }

    /// The columns as [`Part`] takes them.
    pub(crate) fn schema(&self) -> Vec<(String, String)> {
        self.columns
            .iter()
            .map(|(column, column_type)| (column.clone(), column_type.name().to_owned()))
            .collect()
    }

    /// The Sort Key values of a row in Table column order.
    pub(crate) fn key_of(&self, row: &[Value]) -> Row {
        self.sort_key
            .iter()
            .filter_map(|name| self.columns.iter().position(|(column, _)| column == name))
            .map(|index| row[index].clone())
            .collect()
    }

    /// Where each column of the Table is in `columns`, and its type, in Table order.
    fn ordered_fields(&self, columns: &[String]) -> Result<Vec<(usize, ColumnType)>> {
        let distinct = columns
            .iter()
            .enumerate()
            .all(|(index, name)| !columns[..index].contains(name));
        let known = columns
            .iter()
            .all(|name| self.columns.iter().any(|(column, _)| column == name));
        let fields: Vec<_> = self
            .columns
            .iter()
            .filter_map(|(name, column_type)| {
                let position = columns.iter().position(|column| column == name)?;
                Some((position, *column_type))
            })
            .collect();
        if !(distinct && known && fields.len() == self.columns.len()) {
            return Err(Error::schema(
                "Insert columns must match the Table columns without duplicates",
            ));
        }
        Ok(fields)
    }
}

/// The Table that rows are inserted into. Its column types are read only once the columns are
/// known to match, so that a corrupt type is reported as late as Python reports it.
struct InsertTarget(Record);

impl InsertTarget {
    fn find(system: &mut SystemTables, name: &str) -> Result<Self> {
        TableDef::record(system, name).map(Self)
    }

    /// The Table's definition, and where each of its columns is in `columns`.
    fn fields(&self, columns: &[String]) -> Result<(TableDef, Vec<(usize, ColumnType)>)> {
        TableDef::read(&self.0, Some(ColumnType::Str))?.ordered_fields(columns)?;
        let table = TableDef::from_record(&self.0)?;
        let fields = table.ordered_fields(columns)?;
        Ok((table, fields))
    }
}

/// How far a CSV insert has got.
struct CsvProgress {
    op_ids: Vec<u64>,
    chunk: usize,
}

impl CsvProgress {
    fn failed(&self, code: Code, message: impl Into<String>, row: Option<usize>) -> Error {
        Error {
            csv: Some(CsvFailure {
                op_ids: self.op_ids.clone(),
                chunk: self.chunk,
                row,
            }),
            ..Error::new(code, message)
        }
    }
}

/// Insert rows into Tables of a Database that this process owns.
pub struct Insertion<'a> {
    pub files: &'a PartFiles,
    pub system: &'a mut SystemTables,
    pub hooks: &'a Hooks,
}

impl Insertion<'_> {
    /// Insert rows as one Part and return the Operation ID.
    pub fn from_statement(
        &mut self,
        table_name: &str,
        columns: &[String],
        values: &[Input],
    ) -> Result<u64> {
        let target = InsertTarget::find(self.system, table_name)?;
        let (table, ordered_fields) = target.fields(columns)?;

        if values.is_empty() {
            return Err(Error::validation("Insert requires at least one row"));
        }

        let mut rows = Vec::with_capacity(values.len());
        for value in values {
            let row = value.as_row().ok_or_else(|| {
                Error::validation(format!(
                    "Row must be a tuple or list, got {}",
                    value.type_name()
                ))
            })?;
            if row.len() != columns.len() {
                return Err(Error::validation(
                    "Row width does not match the insert columns",
                ));
            }
            rows.push(
                ordered_fields
                    .iter()
                    .map(|&(index, column_type)| column_type.validate(&row[index]))
                    .collect::<Result<Row>>()?,
            );
        }

        self.commit_rows(&table, rows, json!({"kind": "statement"}))
    }

    /// Insert rows in Table column order as one Part, whose Operation has this `source`.
    pub(crate) fn insert_rows(&mut self, table: &str, rows: Vec<Row>, source: Json) -> Result<u64> {
        let table = TableDef::find(self.system, table)?;
        self.commit_rows(&table, rows, source)
    }

    /// Insert a CSV file as one Part per Chunk and return the Operation IDs.
    pub fn from_file(
        &mut self,
        table_name: &str,
        path: &Path,
        chunk_size: usize,
    ) -> Result<Vec<u64>> {
        if chunk_size < 1 {
            return Err(Error::internal("Chunk size must be at least 1"));
        }

        let target = InsertTarget::find(self.system, table_name)?;
        let path = PyPath(path).absolute()?;
        let mut reader = CsvReader::open(&path)?;
        let columns = match reader.next_record() {
            Ok(header) => header.unwrap_or_default(),
            Err(CsvError::Format) => return Err(Error::schema("Could not read CSV header")),
            Err(CsvError::Io(error)) => return Err(error),
        };
        let (table, ordered_fields) = target.fields(&columns)?;

        let mut progress = CsvProgress {
            op_ids: Vec::new(),
            chunk: 0,
        };
        let mut start = 0;
        loop {
            let mut rows: Vec<Row> = Vec::new();
            while rows.len() < chunk_size {
                let record = reader.next_record().map_err(|_| {
                    progress.failed(Code::PartWriteFailed, "Could not read CSV Chunk", None)
                })?;
                let Some(record) = record else { break };
                let row = Self::parse_record(&record, columns.len(), &ordered_fields);
                rows.push(row.map_err(|error| {
                    let number = start + rows.len() + 1;
                    progress.failed(error.code, error.message, Some(number))
                })?);
            }

            if rows.is_empty() {
                return Ok(progress.op_ids);
            }

            let end = start + rows.len();
            let source = json!({
                "kind": "csv",
                "path": path.to_string_lossy(),
                "chunk": progress.chunk,
                "rows": [start, end],
            });
            let op_id = self.commit_rows(&table, rows, source).map_err(|_| {
                progress.failed(Code::PartWriteFailed, "Could not commit CSV Chunk", None)
            })?;
            progress.op_ids.push(op_id);
            progress.chunk += 1;
            start = end;
        }
    }

    fn parse_record(
        record: &[String],
        width: usize,
        ordered_fields: &[(usize, ColumnType)],
    ) -> Result<Row> {
        if record.len() != width {
            return Err(Error::validation(
                "Row width does not match the insert columns",
            ));
        }
        ordered_fields
            .iter()
            .map(|&(index, column_type)| CsvField(&record[index]).parse(column_type))
            .collect()
    }

    fn commit_rows(&mut self, table: &TableDef, rows: Vec<Row>, source: Json) -> Result<u64> {
        let op_id = self.system.next_op_id()?;
        if let Err(error) = self.write_part(table, rows, source, op_id) {
            // Report the original error; startup recovery finishes a cleanup that fails.
            let _ = self
                .system
                .log
                .set_status(op_id, "failed")
                .and_then(|()| self.system.finish_failed(op_id));
            return Err(error);
        }
        Ok(op_id)
    }

    fn write_part(
        &mut self,
        table: &TableDef,
        rows: Vec<Row>,
        source: Json,
        op_id: u64,
    ) -> Result<()> {
        let name = &table.name;
        self.system.log.start(op_id, name, "insert", Some(source))?;
        let part_id = self.system.next_part_id()?;
        let path = self.files.new_path(name, &part_id);
        self.system
            .parts
            .add_part(&part_id, name, &path, op_id, rows.len() as u64)?;
        let (first, last) = Part::at(self.files.part(&path), &table.schema())?
            .with_hooks(self.hooks.clone())
            .write(&table.sort_key, rows)?
            .ok_or_else(|| Error::validation("Insert requires at least one row"))?;
        let stats = (&table.key_of(&first), &table.key_of(&last));
        self.system.parts.set_active(&part_id, true, Some(stats))?;
        self.system.log.set_status(op_id, "committed")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_fields_like_python() {
        for (text, column_type, expected) in [
            (" 12 ", ColumnType::Int, Value::Int(12)),
            ("1_000", ColumnType::Int, Value::Int(1000)),
            (
                "-9223372036854775808",
                ColumnType::Int,
                Value::Int(i64::MIN),
            ),
            ("-1.25e2", ColumnType::Float, Value::Float(-125.0)),
            (" café ", ColumnType::Str, Value::Str(" café ".into())),
            ("TrUe", ColumnType::Bool, Value::Bool(true)),
            ("FALSE", ColumnType::Bool, Value::Bool(false)),
            ("9223372036854775807", ColumnType::Int, Value::Int(i64::MAX)),
        ] {
            assert_eq!(CsvField(text).parse(column_type).unwrap(), expected);
        }
        for (text, column_type, message) in [
            ("", ColumnType::Str, "Expected a non-empty CSV field"),
            ("1.0", ColumnType::Int, "Invalid int CSV field"),
            (
                "9223372036854775808",
                ColumnType::Int,
                "Integer is outside the int64 range",
            ),
            ("NaN", ColumnType::Float, "Float must be finite"),
            ("1e999", ColumnType::Float, "Float must be finite"),
            (
                " true ",
                ColumnType::Bool,
                "Expected true or false in a CSV field",
            ),
            (
                "1",
                ColumnType::Bool,
                "Expected true or false in a CSV field",
            ),
            (
                "0",
                ColumnType::Bool,
                "Expected true or false in a CSV field",
            ),
            (
                "yes",
                ColumnType::Bool,
                "Expected true or false in a CSV field",
            ),
            ("bad", ColumnType::Float, "Invalid float CSV field"),
            ("inf", ColumnType::Float, "Float must be finite"),
            ("-inf", ColumnType::Float, "Float must be finite"),
        ] {
            let error = CsvField(text).parse(column_type).unwrap_err();
            assert_eq!(error.message, message);
        }
    }
}
