//! Map one record of a Stream, a JSON object, to a row of its Table.

use crate::core::database::TableDef;
use crate::core::jsonl::Record;
use crate::core::python::PyRepr;
use crate::error::{Error, Result};
use crate::types::{Input, Row};

/// Maps the records of one Table's Stream.
pub struct RowMapper {
    table: TableDef,
}

impl RowMapper {
    pub fn new(table: TableDef) -> Self {
        Self { table }
    }

    /// The row of a record, in Table column order. The record is a JSON object with exactly the
    /// Table's columns, each holding a value an `INSERT` would take for that column.
    pub fn map(&self, record: Option<&[u8]>) -> Result<Row> {
        let record = record.ok_or_else(|| Error::validation("Record has no value"))?;
        let object: Record = serde_json::from_slice(record)
            .map_err(|_| Error::validation("Record is not a JSON object"))?;
        let row = self
            .table
            .columns
            .iter()
            .map(|(name, column_type)| {
                let value = object.get(name).ok_or_else(|| {
                    Error::validation(format!("Record has no field {}", PyRepr(name)))
                })?;
                column_type.validate(&Input::from(value)).map_err(|error| {
                    let message = format!("Field {}: {}", PyRepr(name), error.message);
                    Error::validation(message)
                })
            })
            .collect::<Result<Row>>()?;
        let unknown = object
            .keys()
            .find(|key| !self.table.columns.iter().any(|(name, _)| name == *key));
        match unknown {
            Some(key) => {
                let message = format!("Record has an unknown field {}", PyRepr(key));
                Err(Error::validation(message))
            }
            None => Ok(row),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnType, Value};

    fn mapper() -> RowMapper {
        let columns = [
            ("i", ColumnType::Int),
            ("f", ColumnType::Float),
            ("s", ColumnType::Str),
            ("b", ColumnType::Bool),
        ];
        RowMapper::new(TableDef {
            name: "t".into(),
            columns: columns.map(|(name, kind)| (name.into(), kind)).to_vec(),
            sort_key: vec!["i".into()],
            op_id: 1,
        })
    }

    #[test]
    fn fields_become_typed_columns_in_table_order() {
        let record = r#"{"b":false,"s":"café","f":2,"i":-9223372036854775808}"#;
        assert_eq!(
            mapper().map(Some(record.as_bytes())).unwrap(),
            [
                Value::Int(i64::MIN),
                Value::Float(2.0),
                Value::Str("café".into()),
                Value::Bool(false),
            ]
        );
    }

    #[test]
    fn malformed_and_incompatible_records_are_refused() {
        let with = |field: &str, value: &str| {
            let fields = [("i", "1"), ("f", "1.5"), ("s", "\"a\""), ("b", "true")]
                .map(|(name, good)| {
                    let value = if name == field { value } else { good };
                    format!("\"{name}\":{value}")
                })
                .join(",");
            format!("{{{fields}}}")
        };
        let not_object = "Record is not a JSON object";
        for (record, message) in [
            ("".to_owned(), not_object),
            ("{".to_owned(), not_object),
            ("[1,1.5,\"a\",true]".to_owned(), not_object),
            ("null".to_owned(), not_object),
            (with("", "") + "{}", not_object),
            (
                r#"{"i":1,"f":1,"s":"a"}"#.to_owned(),
                "Record has no field 'b'",
            ),
            (
                with("", "").replace('}', r#","x":1}"#),
                "Record has an unknown field 'x'",
            ),
            (with("i", "1.0"), "Field 'i': Expected int, got float"),
            (with("i", "\"1\""), "Field 'i': Expected int, got str"),
            (with("i", "true"), "Field 'i': Expected int, got bool"),
            (
                with("i", "9223372036854775808"),
                "Field 'i': Integer is outside the int64 range",
            ),
            (with("f", "1e999"), "Field 'f': Float must be finite"),
            (with("f", "\"1.5\""), "Field 'f': Expected float, got str"),
            (with("s", "null"), "Field 's': Expected str, got NoneType"),
            (with("s", "{}"), "Field 's': Expected str, got dict"),
            (with("s", "[]"), "Field 's': Expected str, got list"),
            (with("b", "1"), "Field 'b': Expected bool, got int"),
        ] {
            let error = mapper().map(Some(record.as_bytes())).unwrap_err();
            assert_eq!(error.message, message, "{record}");
        }
        assert_eq!(
            mapper().map(None).unwrap_err().message,
            "Record has no value"
        );
        mapper().map(Some(b"\xff")).unwrap_err();
    }
}
