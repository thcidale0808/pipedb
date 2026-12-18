//! Query Plan nodes: the tree of Operators the planner builds and the executor runs. Mirrors
//! `pipedb/sql/plan.py`.

use crate::core::database::{PartEntry, TableDef};
use crate::sql::ast::{BARE_FUNCTIONS, Expr, Literal, OrderItem};
use crate::sql::lexer::is_reserved_keyword;
use crate::sql::pytext;
use crate::types::{ColumnType, Row};

/// Read `columns` of `parts` in the Table's Sort Key order.
#[derive(Debug, Clone)]
pub(crate) struct Scan {
    pub table: TableDef,
    /// Only the columns the Query uses, in Table order.
    pub columns: Vec<String>,
    /// The Parts of the Snapshot.
    pub parts: Vec<PartEntry>,
    /// The Active Parts left out of `parts` because their Part Stats cannot match the Query.
    pub pruned: usize,
}

/// Yield the rows of a virtual table, such as `pg_catalog.pg_class`.
#[derive(Debug, Clone)]
pub(crate) struct VirtualScan {
    pub schema: &'static str,
    pub table: &'static str,
    pub columns: Vec<(String, ColumnType)>,
    /// The Catalog as the Query found it.
    pub rows: Vec<Row>,
}

#[derive(Debug, Clone)]
pub(crate) enum PlanNode {
    Scan(Scan),
    VirtualScan(VirtualScan),
    Filter(Box<PlanNode>, Expr),
    Sort(Box<PlanNode>, Vec<OrderItem>),
    /// The count is an int `Literal`, or a `Param` in a plan that is only described.
    Limit(Box<PlanNode>, Expr),
    /// Yield only these columns, in this order; a column may appear more than once.
    Project(Box<PlanNode>, Vec<String>),
}

impl PlanNode {
    pub(crate) fn child(&self) -> Option<&PlanNode> {
        match self {
            PlanNode::Scan(_) | PlanNode::VirtualScan(_) => None,
            PlanNode::Filter(child, _)
            | PlanNode::Sort(child, _)
            | PlanNode::Limit(child, _)
            | PlanNode::Project(child, _) => Some(child),
        }
    }

    /// The Operators from this one down to the leaf.
    pub(crate) fn operators(&self) -> impl Iterator<Item = &PlanNode> {
        std::iter::successors(Some(self), |node| node.child())
    }

    /// The name and type of each column in the rows that this node yields.
    pub(crate) fn row_columns(&self) -> Vec<(String, ColumnType)> {
        match self {
            PlanNode::Scan(scan) => typed(&scan.columns, &scan.table.columns),
            PlanNode::VirtualScan(scan) => scan.columns.clone(),
            PlanNode::Filter(child, _) | PlanNode::Sort(child, _) | PlanNode::Limit(child, _) => {
                child.row_columns()
            }
            PlanNode::Project(child, columns) => typed(columns, &child.row_columns()),
        }
    }

    /// The index of `name` in the rows that this node yields; the planner has resolved it.
    pub(crate) fn position(columns: &[(String, ColumnType)], name: &str) -> usize {
        columns
            .iter()
            .position(|column| column.0 == name)
            .expect("the planner resolved the column")
    }

    /// One line of text for EXPLAIN.
    pub(crate) fn describe(&self) -> String {
        match self {
            PlanNode::Scan(scan) => scan.describe(),
            PlanNode::VirtualScan(scan) => {
                let names = format_names(scan.columns.iter().map(|column| &column.0));
                let (schema, table) = (format_name(scan.schema), format_name(scan.table));
                format!("Scan {schema}.{table} cols=[{names}]")
            }
            PlanNode::Filter(_, expr) => format!("Filter ({})", format_expr(expr)),
            PlanNode::Sort(_, keys) => {
                let key = |key: &OrderItem| {
                    format_name(&key.column) + if key.descending { " DESC" } else { "" }
                };
                format!(
                    "Sort ({})",
                    keys.iter().map(key).collect::<Vec<_>>().join(", ")
                )
            }
            PlanNode::Limit(_, count) => format!("Limit ({})", format_expr(count)),
            PlanNode::Project(_, columns) => format!("Project ({})", format_names(columns)),
        }
    }
}

fn typed(names: &[String], schema: &[(String, ColumnType)]) -> Vec<(String, ColumnType)> {
    names
        .iter()
        .map(|name| (name.clone(), schema[PlanNode::position(schema, name)].1))
        .collect()
}

impl Scan {
    fn describe(&self) -> String {
        let table = format_name(&self.table.name);
        let mut parts = self.parts.len().to_string();
        if self.pruned > 0 {
            let total = self.parts.len() + self.pruned;
            parts += &format!(" of {total}, {} pruned", self.pruned);
        }
        let columns = format_names(&self.columns);
        let text = format!("Scan {table} (parts {parts}) cols=[{columns}]");
        // A Scan always reads the Sort Key to merge the Parts, even if the Query does not use it.
        let key_only: Vec<_> = self
            .table
            .sort_key
            .iter()
            .filter(|name| !self.columns.contains(name))
            .collect();
        if key_only.is_empty() {
            return text;
        }
        format!("{text} key_cols=[{}]", format_names(key_only))
    }
}

/// `expr` as one line of Postgres SQL, with only the parentheses it needs.
///
/// Text with control characters uses the `E'...'` and `U&"..."` escape forms, which pipedb's own
/// parser does not read.
pub(crate) fn format_expr(expr: &Expr) -> String {
    let mut text = String::new();
    write_expr(expr, &mut text);
    text
}

fn write_expr(expr: &Expr, out: &mut String) {
    let write_wrapped = |operand: &Expr, wrap: bool, out: &mut String| {
        if wrap {
            out.push('(');
        }
        write_expr(operand, out);
        if wrap {
            out.push(')');
        }
    };
    match expr {
        Expr::Literal(value) => out.push_str(&format_literal(value)),
        Expr::Column(name) => out.push_str(&format_name(name)),
        Expr::Function(name) => {
            out.push_str(name);
            if !BARE_FUNCTIONS.contains(&name.as_str()) {
                out.push_str("()");
            }
        }
        Expr::Param(index) => out.push_str(&format!("${index}")),
        Expr::Comparison(op, left, right) => {
            let nested = |operand: &Expr| {
                matches!(
                    operand,
                    Expr::Comparison(..) | Expr::Not(_) | Expr::And(_) | Expr::Or(_)
                )
            };
            write_wrapped(left, nested(left), out);
            out.push_str(&format!(" {} ", op.as_str()));
            write_wrapped(right, nested(right), out);
        }
        Expr::Not(operand) => {
            out.push_str("NOT ");
            write_wrapped(
                operand,
                matches!(**operand, Expr::And(_) | Expr::Or(_)),
                out,
            );
        }
        Expr::And(operands) => {
            for (index, operand) in operands.iter().enumerate() {
                if index > 0 {
                    out.push_str(" AND ");
                }
                let wrap = matches!(operand, Expr::Or(_) | Expr::And(_));
                write_wrapped(operand, wrap, out);
            }
        }
        Expr::Or(operands) => {
            for (index, operand) in operands.iter().enumerate() {
                if index > 0 {
                    out.push_str(" OR ");
                }
                write_wrapped(operand, index > 0 && matches!(operand, Expr::Or(_)), out);
            }
        }
    }
}

fn format_literal(value: &Literal) -> String {
    match value {
        Literal::Bool(value) => if *value { "TRUE" } else { "FALSE" }.into(),
        Literal::Str(value) => {
            let quoted = format!("'{}'", value.replace('\'', "''"));
            if value.chars().all(pytext::is_printable) {
                return quoted;
            }
            String::from("E") + &quoted.chars().map(escape_char).collect::<String>()
        }
        number => number.text(),
    }
}

fn escape_char(c: char) -> String {
    match c {
        '\\' => r"\\".into(),
        '\n' => r"\n".into(),
        '\r' => r"\r".into(),
        '\t' => r"\t".into(),
        c if pytext::is_printable(c) => c.into(),
        c if u32::from(c) <= 0xffff => format!("\\u{:04x}", u32::from(c)),
        c => format!("\\U{:08x}", u32::from(c)),
    }
}

fn format_name(name: &str) -> String {
    let mut chars = name.chars();
    let is_start = |c: char| c.is_ascii_lowercase() || c == '_';
    let plain =
        chars.next().is_some_and(is_start) && chars.all(|c| is_start(c) || c.is_ascii_digit());
    let upper = name.to_ascii_uppercase();
    let quoted_word = is_reserved_keyword(&upper)
        || upper == "TRUE"
        || upper == "FALSE"
        || BARE_FUNCTIONS.contains(&name);
    if plain && !quoted_word {
        return name.into();
    }
    let quoted = format!("\"{}\"", name.replace('"', "\"\""));
    if name.chars().all(pytext::is_printable) {
        return quoted;
    }
    String::from("U&") + &quoted.chars().map(escape_name_char).collect::<String>()
}

fn escape_name_char(c: char) -> String {
    match c {
        '\\' => r"\\".into(),
        c if pytext::is_printable(c) => c.into(),
        c if u32::from(c) <= 0xffff => format!("\\{:04x}", u32::from(c)),
        c => format!("\\+{:06x}", u32::from(c)),
    }
}

fn format_names<'a>(names: impl IntoIterator<Item = &'a String>) -> String {
    names
        .into_iter()
        .map(|name| format_name(name))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::parser::parse_expression;

    #[test]
    fn expressions_round_trip() {
        for sql in [
            "a = 1 AND b = 'x' AND d",
            "a = 1 AND b = 'x' OR d",
            "(a = 1 OR d) AND b = 'x'",
            "a = 1 OR (d OR b = 'x')",
            "a = 1 AND (d AND b = 'x')",
            "NOT (d OR a = 1)",
            "NOT NOT a = -1",
            "(a = 1) = TRUE",
            "(NOT d) = FALSE",
            "c >= 1.5",
            "\"Mixed\" = \"select\"",
            "\"true\" = 'it''s'",
            "\"a\"\"b\" = 1",
            "b = current_user AND b = version() AND b = \"current_user\"",
            "a < 100000000000000000000000000000",
        ] {
            assert_eq!(format_expr(&parse_expression(sql).unwrap()), sql);
        }
    }

    #[test]
    fn strings_and_names_stay_on_one_line() {
        for (value, text) in [
            ("x\ny", r"E'x\ny'"),
            (r"x\ny", r"'x\ny'"),
            ("\\\n", r"E'\\\n'"),
            ("it's\t", r"E'it''s\t'"),
            ("é\u{2028}\u{e0001}", r"E'é\u2028\U000e0001'"),
        ] {
            assert_eq!(
                format_expr(&Expr::Literal(Literal::Str(value.into()))),
                text
            );
        }
        for (name, text) in [
            ("a\nb", r#"U&"a\000ab""#),
            ("\\\n", r#"U&"\\\000a""#),
            ("\u{e0001}", r#"U&"\+0e0001""#),
            ("a\\b", r#""a\b""#),
            ("values", "values"),
            ("current_user", "\"current_user\""),
        ] {
            assert_eq!(format_expr(&Expr::Column(name.into())), text);
        }
    }

    #[test]
    fn floats_are_written_as_python_writes_them() {
        for (sql, text) in [("a = 1e-7", "a = 1e-07"), ("a = -1e16", "a = -1e+16")] {
            assert_eq!(format_expr(&parse_expression(sql).unwrap()), text);
        }
    }
}
