//! Infer the types of a parsed statement's parameters, and replace them and functions by values.
//! Mirrors `pipedb/sql/binding.py`.

use std::collections::BTreeMap;

use crate::error::{Code, Error, Result};
use crate::pg::catalog::Session;
use crate::sql::ast::{Expr, Literal, Select, Statement};
use crate::types::{ColumnType, Value};

/// The exact digits of a whole float beyond the int64 range, as Python's `int(number)` has them.
///
/// The server sends such a float on where the SQL needs an int, and Python turns it into an int
/// there. `None` for any other float.
pub(crate) fn beyond_int64(number: f64) -> Option<String> {
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    if !number.is_finite() || number.abs() < TWO_POW_63 {
        return None;
    }
    let bits = number.to_bits();
    let exponent = ((bits >> 52) & 0x7ff) as u32 - 1075;
    const BASE: u64 = 1_000_000_000;
    let mantissa = (bits & ((1 << 52) - 1)) | (1 << 52);
    // Limbs of nine digits, least significant first, so that doubling is exact.
    let mut limbs = vec![
        mantissa % BASE,
        mantissa / BASE % BASE,
        mantissa / BASE / BASE,
    ];
    for _ in 0..exponent {
        let mut carry = 0;
        for limb in &mut limbs {
            let doubled = *limb * 2 + carry;
            *limb = doubled % BASE;
            carry = doubled / BASE;
        }
        if carry > 0 {
            limbs.push(carry);
        }
    }
    let mut digits = String::new();
    if number < 0.0 {
        digits.push('-');
    }
    let mut limbs = limbs.iter().rev().skip_while(|limb| **limb == 0);
    if let Some(first) = limbs.next() {
        digits.push_str(&first.to_string());
    }
    for limb in limbs {
        digits.push_str(&format!("{limb:09}"));
    }
    Some(digits)
}

/// Infers the type each parameter of a statement needs, without its value.
///
/// As in Postgres, the first use of a parameter decides its type, and one that nothing else
/// determines is a str.
pub(crate) struct ParamTypes<'a> {
    /// The types of the columns that the statement uses.
    schema: &'a [(String, ColumnType)],
    types: BTreeMap<u32, ColumnType>,
}

impl<'a> ParamTypes<'a> {
    pub(crate) fn new(schema: &'a [(String, ColumnType)]) -> Self {
        Self {
            schema,
            types: BTreeMap::new(),
        }
    }

    /// The types from `$1` up to the highest `$n`.
    pub(crate) fn infer(mut self, statement: &Statement) -> Vec<ColumnType> {
        match statement {
            Statement::Select(select) => self.visit_select(select),
            Statement::Explain { query, .. } => self.visit_select(query),
            Statement::Insert { columns, rows, .. } => {
                // The insert itself reports an unknown column.
                let expected: Vec<_> = columns
                    .iter()
                    .map(|name| self.column(name).unwrap_or(ColumnType::Str))
                    .collect();
                for row in rows {
                    for (value, column_type) in row.iter().zip(&expected) {
                        self.visit(value, *column_type);
                    }
                }
            }
            _ => {}
        }
        let highest = self.types.keys().next_back().copied().unwrap_or(0);
        (1..=highest)
            .map(|n| self.types.get(&n).copied().unwrap_or(ColumnType::Str))
            .collect()
    }

    fn visit_select(&mut self, select: &Select) {
        if let Some(condition) = &select.condition {
            self.visit(condition, ColumnType::Bool);
        }
        if let Some(limit) = &select.limit {
            self.visit(limit, ColumnType::Int);
        }
    }

    fn visit(&mut self, expr: &Expr, expected: ColumnType) {
        match expr {
            Expr::Param(index) => {
                self.types.entry(*index).or_insert(expected);
            }
            Expr::Comparison(_, left, right) => {
                let right_type = self.known_type(right).unwrap_or(ColumnType::Str);
                self.visit(left, right_type);
                let left_type = self.known_type(left).unwrap_or(ColumnType::Str);
                self.visit(right, left_type);
            }
            Expr::Not(operand) => self.visit(operand, ColumnType::Bool),
            Expr::And(operands) | Expr::Or(operands) => {
                for operand in operands {
                    self.visit(operand, ColumnType::Bool);
                }
            }
            _ => {}
        }
    }

    fn column(&self, name: &str) -> Option<ColumnType> {
        self.schema
            .iter()
            .find(|column| column.0 == name)
            .map(|column| column.1)
    }

    fn known_type(&self, expr: &Expr) -> Option<ColumnType> {
        match expr {
            Expr::Literal(value) => Some(value.column_type()),
            Expr::Column(name) => self.column(name),
            Expr::Function(_) => Some(ColumnType::Str),
            Expr::Comparison(..) | Expr::Not(_) | Expr::And(_) | Expr::Or(_) => {
                Some(ColumnType::Bool)
            }
            Expr::Param(_) => None,
        }
    }
}

/// Replaces the parameters and functions of one statement by their values.
pub(crate) struct Binder<'a> {
    params: &'a [Value],
    session: &'a Session,
    expected: usize,
}

impl<'a> Binder<'a> {
    pub(crate) fn new(params: &'a [Value], session: &'a Session) -> Self {
        Self {
            params,
            session,
            expected: 0,
        }
    }

    /// `statement` with its values, checking that there is exactly one for each parameter; `$n`
    /// parameters need values up to the highest `n`.
    pub(crate) fn bind(mut self, mut statement: Statement) -> Result<Statement> {
        match &mut statement {
            Statement::Select(select) => self.select(select)?,
            Statement::Explain { query, .. } => self.select(query)?,
            Statement::Insert { rows, .. } => {
                for value in rows.iter_mut().flatten() {
                    self.expr(value)?;
                }
            }
            _ => {}
        }
        if self.expected != self.params.len() {
            let (expected, got) = (self.expected, self.params.len());
            let message = format!("Statement takes {expected} parameters, got {got}");
            return Err(Error::new(Code::ParamCount, message));
        }
        Ok(statement)
    }

    fn select(&mut self, select: &mut Select) -> Result<()> {
        if let Some(condition) = &mut select.condition {
            self.expr(condition)?;
        }
        match &mut select.limit {
            Some(limit @ Expr::Param(_)) => self.limit(limit),
            _ => Ok(()),
        }
    }

    fn expr(&mut self, expr: &mut Expr) -> Result<()> {
        match expr {
            Expr::Param(index) => {
                if let Some(value) = self.value(*index)? {
                    *expr = Expr::Literal(value);
                }
            }
            Expr::Function(name) => {
                *expr = Expr::Literal(Literal::Str(self.session.call(name)));
            }
            Expr::Comparison(_, left, right) => {
                self.expr(left)?;
                self.expr(right)?;
            }
            Expr::Not(operand) => self.expr(operand)?,
            Expr::And(operands) | Expr::Or(operands) => {
                for operand in operands {
                    self.expr(operand)?;
                }
            }
            Expr::Literal(_) | Expr::Column(_) => {}
        }
        Ok(())
    }

    fn limit(&mut self, limit: &mut Expr) -> Result<()> {
        self.expr(limit)?;
        let Expr::Literal(count) = limit else {
            return Ok(());
        };
        if let Literal::Float(number) = count {
            // Python makes this float an int, which no Table has that many rows for.
            match beyond_int64(*number) {
                Some(digits) if digits.starts_with('-') => {
                    let message = format!("LIMIT must be a non-negative int, got {digits}");
                    return Err(Error::new(Code::ValueInvalid, message));
                }
                Some(_) => {
                    *count = Literal::Int(i64::MAX);
                    return Ok(());
                }
                None => {}
            }
        }
        if !matches!(count, Literal::Int(0..)) {
            let message = format!("LIMIT must be a non-negative int, got {}", count.repr());
            return Err(Error::new(Code::ValueInvalid, message));
        }
        Ok(())
    }

    /// The value of parameter `index`, or `None` if it is missing, which `bind` reports.
    fn value(&mut self, index: u32) -> Result<Option<Literal>> {
        let index = index as usize;
        self.expected = self.expected.max(index);
        let Some(value) = self.params.get(index - 1) else {
            return Ok(None);
        };
        let invalid = |message: &str| Err(Error::new(Code::ValueInvalid, message));
        match Option::<Literal>::from(value) {
            None => invalid("Parameters must be int, float, str or bool, got NoneType"),
            Some(Literal::Float(number)) if number.is_nan() => {
                invalid("Parameters must not be NaN")
            }
            literal => Ok(literal),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::beyond_int64;

    #[test]
    fn the_digits_of_a_whole_float_are_exact() {
        for (number, digits) in [
            (1e30, "1000000000000000019884624838656"),
            (-1e30, "-1000000000000000019884624838656"),
            (9_223_372_036_854_775_808.0, "9223372036854775808"),
            (-9_223_372_036_854_777_856.0, "-9223372036854777856"),
            (
                f64::MAX,
                "179769313486231570814527423731704356798070567525844996598917476803157260780028538760589558632766878171540458953514382464234321326889464182768467546703537516986049910576551282076245490090389328944075868508455133942304583236903222948165808559332123348274797826204144723168738177180919299881250404026184124858368",
            ),
        ] {
            assert_eq!(beyond_int64(number).as_deref(), Some(digits));
        }
        for number in [0.0, 1.5, 9.2e18 - 1e3, f64::INFINITY, f64::NAN] {
            assert_eq!(beyond_int64(number), None);
        }
    }
}
