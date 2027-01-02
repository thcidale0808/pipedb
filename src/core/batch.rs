//! Rows held by column in typed arrays, as `docs/adr/0011-typed-batches-and-block-column-files.md`
//! defines them.

use std::sync::Arc;

use crate::error::{Error, Result};
use crate::sql::ast::Datum;
use crate::types::{Row, Value};

/// A group of rows, held by column. Its columns are shared and never change.
#[derive(Debug, Clone)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Operators pass Batches from T35")
)]
pub(crate) struct Batch {
    rows: usize,
    columns: Vec<Arc<Column>>,
    /// Ascending row numbers. None selects every row.
    selection: Option<Vec<u32>>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Operators pass Batches from T35")
)]
impl Batch {
    /// The most rows that a Batch holds.
    pub const MAX_ROWS: usize = 8_192;

    /// A Batch with every row selected.
    pub fn new(rows: usize, columns: Vec<Arc<Column>>) -> Result<Self> {
        if rows > Self::MAX_ROWS {
            return Err(Error::internal(format!("A Batch cannot hold {rows} rows")));
        }
        if columns.iter().any(|column| column.len() != rows) {
            return Err(Error::internal(format!(
                "Every column of the Batch must have {rows} values"
            )));
        }
        Ok(Self {
            rows,
            columns,
            selection: None,
        })
    }

    /// The same columns with only these rows selected.
    pub fn select(self, selection: Vec<u32>) -> Result<Self> {
        let ascending = selection.is_sorted_by(|a, b| a < b);
        if !ascending
            || selection
                .last()
                .is_some_and(|&row| row as usize >= self.rows)
        {
            return Err(Error::internal(
                "Selected rows must be ascending and in the Batch",
            ));
        }
        Ok(Self {
            selection: Some(selection),
            ..self
        })
    }

    pub fn columns(&self) -> &[Arc<Column>] {
        &self.columns
    }

    /// The selected rows, in order.
    pub fn rows(&self) -> impl Iterator<Item = Row> {
        let count = self.selection.as_ref().map_or(self.rows, Vec::len);
        (0..count).map(|index| {
            let row = match &self.selection {
                Some(selection) => selection[index] as usize,
                None => index,
            };
            self.columns
                .iter()
                .map(|column| column.value(row))
                .collect()
        })
    }
}

/// The values of one column.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Column {
    values: Values,
    /// Which rows have a value. None if all do.
    valid: Option<Bitmap>,
}

#[derive(Debug, Clone, PartialEq)]
enum Values {
    Int(Vec<i64>),
    /// Always finite.
    Float(Vec<f64>),
    Bool(Vec<bool>),
    Str(Text),
    /// Integers of any size, as an optional `-` and decimal digits without leading zeros.
    WideInt(Text),
}

impl Column {
    pub fn ints(values: Vec<i64>) -> Self {
        Self::all_valid(Values::Int(values))
    }

    /// None if a value is not finite.
    pub fn floats(values: Vec<f64>) -> Option<Self> {
        values
            .iter()
            .all(|value| value.is_finite())
            .then(|| Self::all_valid(Values::Float(values)))
    }

    pub fn bools(values: Vec<bool>) -> Self {
        Self::all_valid(Values::Bool(values))
    }

    pub fn strs(values: Text) -> Self {
        Self::all_valid(Values::Str(values))
    }

    /// None if a value is not an integer in its shortest form.
    #[cfg_attr(not(test), expect(dead_code, reason = "no Operator returns one yet"))]
    pub fn wide_ints(values: Text) -> Option<Self> {
        let canonical = |text: &str| {
            let digits = text.strip_prefix('-').unwrap_or(text);
            text == "0"
                || !digits.is_empty()
                    && !digits.starts_with('0')
                    && digits.bytes().all(|byte| byte.is_ascii_digit())
        };
        (0..values.len())
            .all(|row| canonical(values.get(row)))
            .then(|| Self::all_valid(Values::WideInt(values)))
    }

    fn all_valid(values: Values) -> Self {
        Self {
            values,
            valid: None,
        }
    }

    /// The same column with NULL where `valid` has no bit. None unless it has one bit a row, and
    /// the values that it hides are zero or empty.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "columns hold no NULL before T35")
    )]
    pub fn with_valid(self, valid: Bitmap) -> Option<Self> {
        let blank = |row: usize| match &self.values {
            Values::Int(values) => values[row] == 0,
            Values::Float(values) => values[row] == 0.0,
            Values::Bool(values) => !values[row],
            Values::Str(values) => values.get(row).is_empty(),
            Values::WideInt(values) => values.get(row) == "0",
        };
        let fits =
            valid.len() == self.len() && (0..self.len()).all(|row| valid.get(row) || blank(row));
        fits.then_some(Self {
            valid: Some(valid),
            ..self
        })
    }

    /// The number of rows.
    pub fn len(&self) -> usize {
        match &self.values {
            Values::Int(values) => values.len(),
            Values::Float(values) => values.len(),
            Values::Bool(values) => values.len(),
            Values::Str(values) | Values::WideInt(values) => values.len(),
        }
    }

    pub fn datum(&self, row: usize) -> Datum<'_> {
        if self.valid.as_ref().is_some_and(|valid| !valid.get(row)) {
            return Datum::Null;
        }
        match &self.values {
            Values::Int(values) => Datum::Int(values[row]),
            Values::Float(values) => Datum::Float(values[row]),
            Values::Bool(values) => Datum::Bool(values[row]),
            Values::Str(values) => Datum::Str(values.get(row)),
            Values::WideInt(values) => {
                let digits = values.get(row);
                digits.parse().map_or(Datum::BigInt(digits), Datum::Int)
            }
        }
    }

    pub fn value(&self, row: usize) -> Value {
        match self.datum(row) {
            Datum::Null => Value::Null,
            Datum::Int(number) => Value::Int(number),
            Datum::Float(number) => Value::Float(number),
            Datum::Bool(flag) => Value::Bool(flag),
            Datum::Str(text) => Value::Str(text.to_owned()),
            Datum::BigInt(_) => unreachable!("no column of a Table or Query has wide integers"),
        }
    }
}

/// Strings end to end: value `i` is `bytes[offsets[i]..offsets[i + 1]]`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Text {
    offsets: Vec<u64>,
    bytes: Vec<u8>,
}

impl Text {
    /// No strings, with room for `rows` of them that take `bytes` together.
    pub fn with_capacity(rows: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            offsets,
            bytes: Vec::with_capacity(bytes),
        }
    }

    pub fn push(&mut self, text: &str) {
        self.bytes.extend(text.as_bytes());
        self.offsets.push(self.bytes.len() as u64);
    }

    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn get(&self, row: usize) -> &str {
        let bytes = &self.bytes[self.offsets[row] as usize..self.offsets[row + 1] as usize];
        // Only whole strings are pushed.
        std::str::from_utf8(bytes).unwrap_or_else(|_| unreachable!("not the bytes of a string"))
    }
}

/// One bit a row, lowest bit first.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Bitmap {
    bytes: Vec<u8>,
    len: usize,
}

impl Bitmap {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "columns hold no NULL before T35")
    )]
    pub fn new(bits: &[bool]) -> Self {
        let byte = |bits: &[bool]| {
            let bits = bits.iter().enumerate();
            bits.fold(0, |byte, (index, &bit)| byte | u8::from(bit) << index)
        };
        Self {
            bytes: bits.chunks(8).map(byte).collect(),
            len: bits.len(),
        }
    }

    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "columns hold no NULL before T35")
    )]
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn get(&self, row: usize) -> bool {
        self.bytes[row / 8] >> (row % 8) & 1 == 1
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;

    fn text(values: &[&str]) -> Text {
        let mut text = Text::with_capacity(0, 0);
        values.iter().for_each(|value| text.push(value));
        text
    }

    fn batch(columns: Vec<Column>) -> Batch {
        let columns: Vec<_> = columns.into_iter().map(Arc::new).collect();
        Batch::new(columns[0].len(), columns).unwrap()
    }

    #[test]
    fn a_batch_builds_its_selected_rows_in_order() {
        let batch = batch(vec![
            Column::ints(vec![i64::MIN, 0, i64::MAX]),
            Column::strs(text(&["", "é🙂", "\0"])),
            Column::bools(vec![true, false, true]),
        ]);
        let row =
            |id, name: &str, flag| vec![Value::Int(id), Value::Str(name.into()), Value::Bool(flag)];
        let expected = [
            row(i64::MIN, "", true),
            row(0, "é🙂", false),
            row(i64::MAX, "\0", true),
        ];
        assert_eq!(batch.rows().collect::<Vec<_>>(), expected);

        let shared = batch.clone().select(vec![0, 2]).unwrap();
        assert!(Arc::ptr_eq(&shared.columns()[1], &batch.columns()[1]));
        let selected: Vec<_> = shared.rows().collect();
        assert_eq!(selected, [expected[0].clone(), expected[2].clone()]);
        assert_eq!(batch.select(vec![]).unwrap().rows().count(), 0);
    }

    #[test]
    fn a_batch_checks_its_shape() {
        let ints = |rows| Arc::new(Column::ints(vec![7; rows]));
        let full = Batch::new(Batch::MAX_ROWS, vec![ints(Batch::MAX_ROWS)]).unwrap();
        assert_eq!(full.rows().count(), 8_192);
        Batch::new(8_193, vec![ints(8_193)]).unwrap_err();
        Batch::new(2, vec![ints(2), ints(3)]).unwrap_err();
        for selection in [vec![1, 0], vec![1, 1], vec![8_192]] {
            full.clone().select(selection).unwrap_err();
        }
    }

    #[test]
    fn floats_are_finite_and_keep_the_sign_of_zero() {
        for special in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(Column::floats(vec![1.0, special]), None);
        }
        let edges = [-0.0, 0.0, f64::MIN, f64::MAX, f64::MIN_POSITIVE, 5e-324];
        let column = Column::floats(edges.to_vec()).unwrap();
        for (row, edge) in edges.into_iter().enumerate() {
            let Datum::Float(value) = column.datum(row) else {
                panic!("not a float");
            };
            assert_eq!(value.to_bits(), edge.to_bits());
        }
        let zeros = column.datum(0).compare(column.datum(1));
        assert_eq!(zeros, Some(Ordering::Equal));
    }

    #[test]
    fn wide_integers_are_ints_when_they_fit() {
        let (above, below) = ("9223372036854775808", "-9223372036854775809");
        let digits = ["0", "-9223372036854775808", above, below];
        let column = Column::wide_ints(text(&digits)).unwrap();
        assert!(matches!(column.datum(0), Datum::Int(0)));
        assert!(matches!(column.datum(1), Datum::Int(i64::MIN)));
        assert!(matches!(column.datum(2), Datum::BigInt(digits) if digits == above));
        assert!(matches!(column.datum(3), Datum::BigInt(digits) if digits == below));
        let order = column.datum(3).compare(column.datum(1));
        assert_eq!(order, Some(Ordering::Less));

        for wrong in ["", "-", "-0", "007", "-07", "+1", "1.0", "1 ", "--1", "٣"] {
            assert_eq!(Column::wide_ints(text(&[wrong])), None, "{wrong:?}");
        }
    }

    #[test]
    fn null_hides_only_blank_values() {
        let valid = Bitmap::new(&[true, false]);
        for column in [
            Column::ints(vec![5, 0]),
            Column::floats(vec![5.0, 0.0]).unwrap(),
            Column::bools(vec![true, false]),
            Column::strs(text(&["5", ""])),
            Column::wide_ints(text(&["5", "0"])).unwrap(),
        ] {
            let first = column.value(0);
            let nullable = column.clone().with_valid(valid.clone()).unwrap();
            assert_eq!([nullable.value(0), nullable.value(1)], [first, Value::Null]);
            assert_eq!(column.clone().with_valid(Bitmap::new(&[false, true])), None);
            assert_eq!(column.with_valid(Bitmap::new(&[true])), None);
        }
    }

    #[test]
    fn a_bitmap_has_the_lowest_bit_first() {
        let bits = [
            true, false, false, true, false, false, false, false, false, true,
        ];
        let bitmap = Bitmap::new(&bits);
        assert_eq!(bitmap.bytes, [0b0000_1001, 0b0000_0010]);
        let read: Vec<_> = (0..bitmap.len()).map(|row| bitmap.get(row)).collect();
        assert_eq!(read, bits);
    }
}
