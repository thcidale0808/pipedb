//! Column types and validation.

use std::cmp::Ordering;
use std::fmt;

use serde_json::Value as Json;

use crate::core::python::{PyJson, PyRepr};
use crate::error::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Int,
    Float,
    Str,
    Bool,
}

impl ColumnType {
    pub const ALL: [Self; 4] = [Self::Int, Self::Float, Self::Str, Self::Bool];

    pub fn name(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::Float => "float",
            Self::Str => "str",
            Self::Bool => "bool",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.name() == name)
    }

    /// Return a value suitable for storage in this column type.
    pub fn validate(self, value: &Input) -> Result<Value> {
        match (self, value) {
            (Self::Int, Input::Int(number)) => return Ok(Value::Int(*number)),
            (Self::Int, Input::BigInt(_)) => {
                return Err(Error::validation("Integer is outside the int64 range"));
            }
            (Self::Float, Input::Int(number)) => return Ok(Value::Float(*number as f64)),
            (Self::Float, Input::BigInt(digits)) => {
                return match digits.parse::<f64>() {
                    Ok(number) if number.is_finite() => Ok(Value::Float(number)),
                    _ => Err(Error::validation("Number is outside the float64 range")),
                };
            }
            (Self::Float, Input::Float(number)) => {
                return if number.is_finite() {
                    Ok(Value::Float(*number))
                } else {
                    Err(Error::validation("Float must be finite"))
                };
            }
            (Self::Str, Input::Str(text)) => return Ok(Value::Str(text.clone())),
            (Self::Bool, Input::Bool(flag)) => return Ok(Value::Bool(*flag)),
            _ => {}
        }
        Err(Error::validation(format!(
            "Expected {self}, got {}",
            value.type_name()
        )))
    }
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// A stored value. `Null` only comes from the virtual catalog tables.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
}

/// A row of stored values.
pub type Row = Vec<Value>;

impl Value {
    /// About how many bytes the value takes in memory.
    pub(crate) fn size(&self) -> usize {
        size_of::<Self>()
            + match self {
                Self::Str(text) => text.len(),
                _ => 0,
            }
    }

    pub fn to_json(&self) -> Json {
        match self {
            Self::Null => Json::Null,
            Self::Int(number) => Json::from(*number),
            // Stored floats are finite, so this never gives null.
            Self::Float(number) => Json::from(*number),
            Self::Str(text) => Json::from(text.as_str()),
            Self::Bool(flag) => Json::from(*flag),
        }
    }

    /// Order values as Python does: numbers by exact value, strings by code point.
    ///
    /// Values of one column never mix numbers and strings unless its files are corrupt, where
    /// numbers sort first.
    pub fn compare(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Less,
            (_, Self::Null) => Ordering::Greater,
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            (Self::Str(_), _) => Ordering::Greater,
            (_, Self::Str(_)) => Ordering::Less,
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (Self::Float(a), b) => Self::compare_int_float(b.integer(), *a).reverse(),
            (a, Self::Float(b)) => Self::compare_int_float(a.integer(), *b),
            (a, b) => a.integer().cmp(&b.integer()),
        }
    }

    /// Compare two rows item by item, as Python compares tuples.
    pub fn compare_rows(left: &[Self], right: &[Self]) -> Ordering {
        left.iter()
            .zip(right)
            .map(|(a, b)| a.compare(b))
            .find(|order| order.is_ne())
            .unwrap_or_else(|| left.len().cmp(&right.len()))
    }

    fn integer(&self) -> i64 {
        match self {
            Self::Int(number) => *number,
            Self::Bool(flag) => i64::from(*flag),
            Self::Null | Self::Float(_) | Self::Str(_) => unreachable!("not an integer"),
        }
    }

    fn compare_int_float(int: i64, float: f64) -> Ordering {
        const LIMIT: f64 = 9_223_372_036_854_775_808.0;
        if float >= LIMIT {
            Ordering::Less
        } else if float < -LIMIT {
            Ordering::Greater
        } else {
            let whole = float.trunc();
            int.cmp(&(whole as i64))
                .then_with(|| 0.0.partial_cmp(&(float - whole)).unwrap_or(Ordering::Equal))
        }
    }
}

/// A value that a caller asks to store, of any type a Python caller could pass.
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    None,
    Bool(bool),
    Int(i64),
    /// An integer outside the int64 range, as its digits.
    BigInt(String),
    Float(f64),
    Str(String),
    List(Vec<Input>),
    Dict,
}

impl Input {
    /// The name of the Python type that holds this value.
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::None => "NoneType",
            Self::Bool(_) => "bool",
            Self::Int(_) | Self::BigInt(_) => "int",
            Self::Float(_) => "float",
            Self::Str(_) => "str",
            Self::List(_) => "list",
            Self::Dict => "dict",
        }
    }

    /// The values of a row, or None if this cannot hold one value per column.
    pub fn as_row(&self) -> Option<&[Input]> {
        match self {
            Self::List(items) => Some(items),
            _ => None,
        }
    }

    /// An integer given as a sign and ASCII digits.
    pub fn integer(digits: String) -> Self {
        match digits.parse() {
            Ok(number) => Self::Int(number),
            Err(_) => Self::BigInt(digits),
        }
    }
}

impl From<&Json> for Input {
    fn from(json: &Json) -> Self {
        match json {
            Json::Null => Self::None,
            Json::Bool(flag) => Self::Bool(*flag),
            Json::Number(number) => match PyJson(json).int_text() {
                Some(digits) => Self::integer(digits),
                None => Self::Float(number.to_string().parse().unwrap_or(f64::NAN)),
            },
            Json::String(text) => Self::Str(text.clone()),
            Json::Array(items) => Self::List(items.iter().map(Self::from).collect()),
            Json::Object(_) => Self::Dict,
        }
    }
}

impl From<&Value> for Input {
    fn from(value: &Value) -> Self {
        match value {
            Value::Null => Self::None,
            Value::Int(number) => Self::Int(*number),
            Value::Float(number) => Self::Float(*number),
            Value::Str(text) => Self::Str(text.clone()),
            Value::Bool(flag) => Self::Bool(*flag),
        }
    }
}

/// A Table or column name.
pub struct Identifier<'a>(pub &'a str);

impl Identifier<'_> {
    /// Check that the name can be used as a path component.
    pub fn validate(&self) -> Result<()> {
        let mut bytes = self.0.bytes();
        let valid = bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if valid {
            Ok(())
        } else {
            Err(Error::schema(format!(
                "Invalid Table or column name {}",
                PyRepr(self.0)
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_converts_and_rejects_like_python() {
        assert_eq!(
            ColumnType::Float.validate(&Input::Int(42)).unwrap(),
            Value::Float(42.0)
        );
        for (value, column_type, expected) in [
            (Input::Int(i64::MIN), ColumnType::Int, Value::Int(i64::MIN)),
            (Input::Int(i64::MAX), ColumnType::Int, Value::Int(i64::MAX)),
            (Input::Float(1.25), ColumnType::Float, Value::Float(1.25)),
            (
                Input::Str(String::new()),
                ColumnType::Str,
                Value::Str(String::new()),
            ),
            (
                Input::Str("café 🐍".into()),
                ColumnType::Str,
                Value::Str("café 🐍".into()),
            ),
            (Input::Bool(true), ColumnType::Bool, Value::Bool(true)),
            (Input::Bool(false), ColumnType::Bool, Value::Bool(false)),
        ] {
            assert_eq!(column_type.validate(&value).unwrap(), expected);
        }
        for column_type in [
            ColumnType::Int,
            ColumnType::Float,
            ColumnType::Str,
            ColumnType::Bool,
        ] {
            column_type.validate(&Input::None).unwrap_err();
        }
        for (value, column_type, message) in [
            (Input::Bool(true), ColumnType::Int, "Expected int, got bool"),
            (Input::None, ColumnType::Str, "Expected str, got NoneType"),
            (
                Input::integer("9223372036854775808".into()),
                ColumnType::Int,
                "Integer is outside the int64 range",
            ),
            (
                Input::integer("1".repeat(400)),
                ColumnType::Float,
                "Number is outside the float64 range",
            ),
            (
                Input::Float(f64::INFINITY),
                ColumnType::Float,
                "Float must be finite",
            ),
            (
                Input::Float(f64::NEG_INFINITY),
                ColumnType::Float,
                "Float must be finite",
            ),
            (
                Input::Float(f64::NAN),
                ColumnType::Float,
                "Float must be finite",
            ),
            (
                Input::integer("-9223372036854775809".into()),
                ColumnType::Int,
                "Integer is outside the int64 range",
            ),
            (
                Input::Float(1.0),
                ColumnType::Int,
                "Expected int, got float",
            ),
            (
                Input::Str("1".into()),
                ColumnType::Int,
                "Expected int, got str",
            ),
            (
                Input::Bool(true),
                ColumnType::Float,
                "Expected float, got bool",
            ),
            (
                Input::Str("1.0".into()),
                ColumnType::Float,
                "Expected float, got str",
            ),
            (Input::Int(1), ColumnType::Bool, "Expected bool, got int"),
            (Input::Int(0), ColumnType::Bool, "Expected bool, got int"),
            (
                Input::Str("true".into()),
                ColumnType::Bool,
                "Expected bool, got str",
            ),
        ] {
            assert_eq!(column_type.validate(&value).unwrap_err().message, message);
        }
    }

    #[test]
    fn values_compare_exactly() {
        let big = Value::Int((1 << 53) + 1);
        assert_eq!(
            big.compare(&Value::Float(9_007_199_254_740_992.0)),
            Ordering::Greater
        );
        assert_eq!(Value::Int(1).compare(&Value::Float(1.5)), Ordering::Less);
        assert_eq!(
            Value::Int(-1).compare(&Value::Float(-1.5)),
            Ordering::Greater
        );
        assert_eq!(
            Value::Float(-0.0).compare(&Value::Float(0.0)),
            Ordering::Equal
        );
    }

    #[test]
    fn identifiers() {
        for name in ["a", "_", "Event_42"] {
            Identifier(name).validate().unwrap();
        }
        for name in [
            "",
            "42event",
            "a-b",
            "a b",
            "café",
            "../events",
            "a/b",
            "a\\b",
            "name\n",
        ] {
            Identifier(name).validate().unwrap_err();
        }
    }
}
