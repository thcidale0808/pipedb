//! Infer the types of a parsed statement's parameters, and replace them and functions by values.
//! Mirrors `pipedb/sql/binding.py`.

use std::collections::BTreeMap;

use crate::error::{Code, Error, Result};
use crate::pg::catalog::Session;
use crate::sql::ast::{Expr, Literal, Select, Statement};
use crate::types::{ColumnType, Value};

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
