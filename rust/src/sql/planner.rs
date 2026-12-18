//! Turn a parsed Query into a Query Plan without reading any Part. Mirrors
//! `pipedb/sql/planner.py`.

use std::cmp::Ordering;
use std::collections::HashSet;

use crate::core::database::{Catalog, PartEntry};
use crate::error::{Code, Error, Result};
use crate::pg::catalog::{Session, VirtualTable};
use crate::sql::ast::{CompareOp, Datum, Expr, Literal, OrderItem, Select};
use crate::sql::plan::{PlanNode, Scan, VirtualScan, format_expr};
use crate::types::ColumnType;

pub(crate) fn type_name(column_type: ColumnType) -> &'static str {
    match column_type {
        ColumnType::Int => "int",
        ColumnType::Float => "float",
        ColumnType::Str => "str",
        ColumnType::Bool => "bool",
    }
}

/// Plans one `SELECT`, which reads exactly one Table or virtual table.
///
/// A `Param` has no type yet, so it is accepted wherever a value is. Whoever binds the
/// parameters must check their types.
pub(crate) struct Planner<'a> {
    select: &'a Select,
    schema: Vec<(String, ColumnType)>,
    used: HashSet<String>,
}

impl<'a> Planner<'a> {
    /// Build the Query Plan, capturing the Table's Active Parts as its Snapshot. The caller
    /// must hold the Database's operation lock.
    pub(crate) fn plan(
        select: &'a Select,
        catalog: &dyn Catalog,
        session: &Session,
    ) -> Result<PlanNode> {
        let mut planner = Planner {
            select,
            schema: Vec::new(),
            used: HashSet::new(),
        };
        let virtual_table = VirtualTable::find(select.schema.as_deref(), &select.table)?;
        let table = match virtual_table {
            None => {
                let table = catalog.table(&select.table)?;
                planner.schema = table.columns.clone();
                Some(table)
            }
            Some(virtual_table) => {
                planner.schema = virtual_table
                    .columns
                    .iter()
                    .map(|(name, column_type)| ((*name).into(), *column_type))
                    .collect();
                None
            }
        };

        let output = planner.check()?;
        // Every column the Query uses is known only after the checks above.
        let columns: Vec<(String, ColumnType)> = planner
            .schema
            .iter()
            .filter(|(name, _)| planner.used.contains(name))
            .cloned()
            .collect();
        let names: Vec<String> = columns.iter().map(|column| column.0.clone()).collect();

        let (mut node, sort_key) = match (table, virtual_table) {
            (Some(table), _) => {
                let snapshot = catalog.active_parts(&select.table)?;
                let total = snapshot.len();
                let pruner = PartPruner::new(select.condition.as_ref(), &table.sort_key[0]);
                let parts = pruner.prune(snapshot);
                let pruned = total - parts.len();
                let sort_key = table.sort_key.clone();
                (
                    PlanNode::Scan(Scan {
                        table,
                        columns: names,
                        parts,
                        pruned,
                    }),
                    sort_key,
                )
            }
            (None, Some(virtual_table)) => {
                let rows = virtual_table.rows(&catalog.committed_tables()?, &names, session);
                let scan = VirtualScan {
                    schema: virtual_table.schema,
                    table: virtual_table.name,
                    columns,
                    rows,
                };
                // Its rows come in no promised order.
                (PlanNode::VirtualScan(scan), Vec::new())
            }
            (None, None) => unreachable!("a name means a user Table or a virtual table"),
        };

        if let Some(condition) = &select.condition {
            node = PlanNode::Filter(Box::new(node), condition.clone());
        }
        let keys = planner.sort_keys();
        if !scan_yields(&keys, &sort_key) {
            node = PlanNode::Sort(Box::new(node), keys);
        }
        if let Some(limit) = &select.limit {
            node = PlanNode::Limit(Box::new(node), limit.clone());
        }
        Ok(PlanNode::Project(Box::new(node), output))
    }

    /// Check the names and types in the Query and return its output columns.
    fn check(&mut self) -> Result<Vec<String>> {
        let select = self.select;
        let output = match &select.columns {
            Some(columns) => columns.clone(),
            None => self.schema.iter().map(|column| column.0.clone()).collect(),
        };
        for name in &output {
            self.resolve(name)?;
        }
        if let Some(condition) = &select.condition {
            self.require_bool(condition)?;
        }
        for item in &select.order_by {
            self.resolve(&item.column)?;
        }
        Ok(output)
    }

    /// The column's type; records that the Query uses it.
    fn resolve(&mut self, name: &str) -> Result<ColumnType> {
        let Some((_, column_type)) = self.schema.iter().find(|column| column.0 == name) else {
            let name = crate::sql::pytext::repr_str(name);
            return Err(Error::new(
                Code::SchemaInvalid,
                format!("Unknown column {name}"),
            ));
        };
        if !self.used.contains(name) {
            self.used.insert(name.into());
        }
        Ok(*column_type)
    }

    /// Check `expr` and return its type, or `None` for a parameter.
    fn type_of(&mut self, expr: &Expr) -> Result<Option<ColumnType>> {
        match expr {
            Expr::Literal(value) => return Ok(Some(value.column_type())),
            Expr::Column(name) => return self.resolve(name).map(Some),
            Expr::Function(_) => return Ok(Some(ColumnType::Str)),
            Expr::Param(_) => return Ok(None),
            Expr::Comparison(op, left, right) => {
                let left_type = self.type_of(left)?;
                let right_type = self.type_of(right)?;
                if let (Some(left), Some(right)) = (left_type, right_type)
                    && !comparable(left, right)
                {
                    let message = format!(
                        "Cannot compare {} {} {} in {}",
                        type_name(left),
                        op.as_str(),
                        type_name(right),
                        format_expr(expr)
                    );
                    return Err(Error::new(Code::ValueInvalid, message));
                }
            }
            Expr::Not(operand) => self.require_bool(operand)?,
            Expr::And(operands) | Expr::Or(operands) => {
                for operand in operands {
                    self.require_bool(operand)?;
                }
            }
        }
        Ok(Some(ColumnType::Bool))
    }

    fn require_bool(&mut self, expr: &Expr) -> Result<()> {
        match self.type_of(expr)? {
            None | Some(ColumnType::Bool) => Ok(()),
            Some(other) => {
                let (got, text) = (type_name(other), format_expr(expr));
                let message = format!("Expected a bool condition, got {got} {text}");
                Err(Error::new(Code::ValueInvalid, message))
            }
        }
    }

    /// Drop repeated columns: rows that reach the second mention are equal on that column.
    fn sort_keys(&self) -> Vec<OrderItem> {
        let mut seen = HashSet::new();
        let items = self.select.order_by.iter();
        items
            .filter(|item| seen.insert(item.column.as_str()))
            .cloned()
            .collect()
    }
}

fn comparable(left: ColumnType, right: ColumnType) -> bool {
    let numeric = |t| matches!(t, ColumnType::Int | ColumnType::Float);
    left == right || (numeric(left) && numeric(right))
}

/// True when `keys` is a prefix of the Sort Key, which is always ascending.
fn scan_yields(keys: &[OrderItem], sort_key: &[String]) -> bool {
    keys.len() <= sort_key.len()
        && keys
            .iter()
            .zip(sort_key)
            .all(|(key, name)| !key.descending && key.column == *name)
}

/// Each bound is its value and whether the value itself is excluded.
type Bound = (Literal, bool);

/// Drops the Parts whose Part Stats show that no row can match a `WHERE` clause.
pub(crate) struct PartPruner<'a> {
    /// The first Sort Key column, the only one whose minimum and maximum the Part Stats give.
    column: &'a str,
    low: Option<Bound>,
    high: Option<Bound>,
}

impl<'a> PartPruner<'a> {
    pub(crate) fn new(condition: Option<&Expr>, column: &'a str) -> Self {
        let mut pruner = Self {
            column,
            low: None,
            high: None,
        };
        if let Some(condition) = condition {
            pruner.narrow(condition);
        }
        pruner
    }

    /// The Parts that may hold a matching row, in order.
    pub(crate) fn prune(&self, parts: Vec<PartEntry>) -> Vec<PartEntry> {
        parts
            .into_iter()
            .filter(|part| self.may_match(part))
            .collect()
    }

    /// Narrow the range by a condition that every matching row meets. A row can match without
    /// meeting a condition under `OR` or `NOT`, so those change nothing, except that
    /// `NOT column` on a bool column means `= FALSE`.
    fn narrow(&mut self, condition: &Expr) {
        let is_column = |expr: &Expr| matches!(expr, Expr::Column(name) if name == self.column);
        match condition {
            Expr::And(operands) => {
                for operand in operands {
                    self.narrow(operand);
                }
            }
            Expr::Column(_) if is_column(condition) => {
                self.keep(CompareOp::Eq, &Literal::Bool(true));
            }
            Expr::Not(operand) if is_column(operand) => {
                self.keep(CompareOp::Eq, &Literal::Bool(false));
            }
            Expr::Comparison(op, left, right) => match (&**left, &**right) {
                (column, Expr::Literal(value)) if is_column(column) => self.keep(*op, value),
                (Expr::Literal(value), column) if is_column(column) => {
                    self.keep(op.swapped(), value);
                }
                _ => {}
            },
            _ => {}
        }
    }

    /// Keep only the values `x` for which `x op value` is true; `<>` keeps them all.
    fn keep(&mut self, op: CompareOp, value: &Literal) {
        use CompareOp::*;
        let excluded = matches!(op, Lt | Gt);
        let bound = || (value.clone(), excluded);
        if matches!(op, Eq | Gt | Ge) {
            // At equal values the excluding bound is tighter.
            let tighter = self.low.as_ref().is_none_or(|(low, low_excluded)| {
                match value.datum().compare(low.datum()) {
                    Some(Ordering::Greater) => true,
                    Some(Ordering::Equal) => excluded && !low_excluded,
                    _ => false,
                }
            });
            if tighter {
                self.low = Some(bound());
            }
        }
        if matches!(op, Eq | Lt | Le) {
            let tighter = self.high.as_ref().is_none_or(|(high, high_excluded)| {
                match value.datum().compare(high.datum()) {
                    Some(Ordering::Less) => true,
                    Some(Ordering::Equal) => excluded && !high_excluded,
                    _ => false,
                }
            });
            if tighter {
                self.high = Some(bound());
            }
        }
    }

    /// True when the range is not empty and shares values with the Part's.
    fn may_match(&self, part: &PartEntry) -> bool {
        let Some(stats) = &part.stats else {
            return true;
        };
        let low = self
            .low
            .as_ref()
            .map(|(value, excluded)| (value.datum(), *excluded));
        let high = self
            .high
            .as_ref()
            .map(|(value, excluded)| (value.datum(), *excluded));
        let smallest = Some((Datum::from(&stats.min[0]), false));
        let largest = Some((Datum::from(&stats.max[0]), false));
        ordered(low, high) && ordered(low, largest) && ordered(smallest, high)
    }
}

/// True unless `low` is above `high`, or they meet at a value that one excludes.
fn ordered(low: Option<(Datum<'_>, bool)>, high: Option<(Datum<'_>, bool)>) -> bool {
    let (Some((low, low_excluded)), Some((high, high_excluded))) = (low, high) else {
        return true;
    };
    match low.compare(high) {
        Some(Ordering::Less) => true,
        Some(Ordering::Equal) => !low_excluded && !high_excluded,
        _ => false,
    }
}

#[cfg(test)]
#[path = "planner_tests.rs"]
mod tests;
