//! AST nodes produced by the SQL parser.

use std::cmp::Ordering;

use crate::sql::pytext;
use crate::types::{ColumnType, Value};

/// A constant. Python's ints have no size limit, so one beyond int64 keeps its decimal digits:
/// an optional `-`, then no leading zeros. Every `BigInt` is outside the int64 range.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Literal {
    Int(i64),
    BigInt(String),
    Float(f64),
    Str(String),
    Bool(bool),
}

impl Literal {
    /// The int written by `digits`, which are ASCII digits, negated if `negative`.
    pub(crate) fn integer(negative: bool, digits: &str) -> Self {
        let digits = digits.trim_start_matches('0');
        if digits.is_empty() {
            return Literal::Int(0);
        }
        let sign = if negative { "-" } else { "" };
        let text = format!("{sign}{digits}");
        text.parse()
            .map(Literal::Int)
            .unwrap_or(Literal::BigInt(text))
    }

    pub(crate) fn negated(&self) -> Self {
        match self {
            Literal::Int(value) => {
                let digits = value.unsigned_abs().to_string();
                Literal::integer(*value > 0, &digits)
            }
            Literal::BigInt(text) => match text.strip_prefix('-') {
                Some(digits) => Literal::integer(false, digits),
                None => Literal::integer(true, text),
            },
            Literal::Float(value) => Literal::Float(-value),
            other => other.clone(),
        }
    }

    pub(crate) fn column_type(&self) -> ColumnType {
        match self {
            Literal::Int(_) | Literal::BigInt(_) => ColumnType::Int,
            Literal::Float(_) => ColumnType::Float,
            Literal::Str(_) => ColumnType::Str,
            Literal::Bool(_) => ColumnType::Bool,
        }
    }

    /// Python's `str()` of the value.
    pub(crate) fn text(&self) -> String {
        match self {
            Literal::Int(value) => value.to_string(),
            Literal::BigInt(text) => text.clone(),
            Literal::Float(value) => pytext::repr_float(*value),
            Literal::Str(value) => value.clone(),
            Literal::Bool(value) => if *value { "True" } else { "False" }.into(),
        }
    }

    /// Python's `repr()` of the value.
    pub(crate) fn repr(&self) -> String {
        match self {
            Literal::Str(value) => pytext::repr_str(value),
            other => other.text(),
        }
    }

    pub(crate) fn datum(&self) -> Datum<'_> {
        match self {
            Literal::Int(value) => Datum::Int(*value),
            Literal::BigInt(text) => Datum::BigInt(text),
            Literal::Float(value) => Datum::Float(*value),
            Literal::Str(value) => Datum::Str(value),
            Literal::Bool(value) => Datum::Bool(*value),
        }
    }
}

impl From<&Value> for Option<Literal> {
    fn from(value: &Value) -> Self {
        match value {
            Value::Null => None,
            Value::Int(value) => Some(Literal::Int(*value)),
            Value::Float(value) => Some(Literal::Float(*value)),
            Value::Str(value) => Some(Literal::Str(value.clone())),
            Value::Bool(value) => Some(Literal::Bool(*value)),
        }
    }
}

/// A borrowed value of a row or a literal, compared as Python compares them.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Datum<'a> {
    Null,
    Int(i64),
    BigInt(&'a str),
    Float(f64),
    Str(&'a str),
    Bool(bool),
}

impl<'a> From<&'a Value> for Datum<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::Null => Datum::Null,
            Value::Int(value) => Datum::Int(*value),
            Value::Float(value) => Datum::Float(*value),
            Value::Str(value) => Datum::Str(value),
            Value::Bool(value) => Datum::Bool(*value),
        }
    }
}

impl Datum<'_> {
    /// `None` for a NULL, a NaN or values of types that have no order. Ints and floats compare
    /// exactly, without rounding the int to a float.
    pub(crate) fn compare(self, other: Datum<'_>) -> Option<Ordering> {
        use Datum::*;
        match (self, other) {
            (Int(a), Int(b)) => Some(a.cmp(&b)),
            (Float(a), Float(b)) => a.partial_cmp(&b),
            (Str(a), Str(b)) => Some(a.cmp(b)),
            (Bool(a), Bool(b)) => Some(a.cmp(&b)),
            (Int(a), Float(b)) => compare_int_float(a, b),
            (Float(a), Int(b)) => compare_int_float(b, a).map(Ordering::reverse),
            (BigInt(a), BigInt(b)) => Some(compare_big(a, b)),
            (BigInt(a), Int(_)) => Some(sign_of(a)),
            (Int(_), BigInt(b)) => Some(sign_of(b).reverse()),
            (BigInt(a), Float(b)) => compare_big_float(a, b),
            (Float(a), BigInt(b)) => compare_big_float(b, a).map(Ordering::reverse),
            _ => None,
        }
    }
}

/// 2 to the power 63: the first float above every int64.
const INT64_END: f64 = 9_223_372_036_854_775_808.0;

fn compare_int_float(int: i64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        None
    } else if float >= INT64_END {
        Some(Ordering::Less)
    } else if float < -INT64_END {
        Some(Ordering::Greater)
    } else {
        let whole = float.trunc();
        // In range, so the cast is exact.
        Some(int.cmp(&(whole as i64)).then(whole.partial_cmp(&float)?))
    }
}

/// How an int outside the int64 range compares with every int64.
fn sign_of(big: &str) -> Ordering {
    if big.starts_with('-') {
        Ordering::Less
    } else {
        Ordering::Greater
    }
}

fn compare_big(a: &str, b: &str) -> Ordering {
    let magnitude = |x: &str, y: &str| x.len().cmp(&y.len()).then_with(|| x.cmp(y));
    match (a.strip_prefix('-'), b.strip_prefix('-')) {
        (Some(a), Some(b)) => magnitude(b, a),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => magnitude(a, b),
    }
}

fn compare_big_float(big: &str, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        None
    } else if float.is_infinite() {
        Some(if float > 0.0 {
            Ordering::Less
        } else {
            Ordering::Greater
        })
    } else if float.abs() < INT64_END {
        Some(sign_of(big))
    } else {
        // A float this large is a whole number, and `{:.0}` writes all its digits.
        Some(compare_big(big, &format!("{float:.0}")))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CompareOp {
    pub(crate) fn parse(op: &str) -> Option<Self> {
        match op {
            "=" => Some(Self::Eq),
            "<>" | "!=" => Some(Self::Ne),
            "<" => Some(Self::Lt),
            "<=" => Some(Self::Le),
            ">" => Some(Self::Gt),
            ">=" => Some(Self::Ge),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Ne => "<>",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
        }
    }

    /// The operator with its sides swapped: `5 < a` is `a > 5`.
    pub(crate) fn swapped(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::Le => Self::Ge,
            Self::Gt => Self::Lt,
            Self::Ge => Self::Le,
            other => other,
        }
    }

    pub(crate) fn holds(self, order: Ordering) -> bool {
        match self {
            Self::Eq => order.is_eq(),
            Self::Ne => order.is_ne(),
            Self::Lt => order.is_lt(),
            Self::Le => order.is_le(),
            Self::Gt => order.is_gt(),
            Self::Ge => order.is_ge(),
        }
    }
}

/// Functions called as `name()`, and those Postgres also or only accepts as a bare word. A bare
/// word is reserved: a column with that name must be quoted.
pub(crate) const CALLED_FUNCTIONS: &[&str] = &["version", "current_schema", "current_database"];
pub(crate) const BARE_FUNCTIONS: &[&str] = &[
    "current_user",
    "session_user",
    "current_schema",
    "current_catalog",
];

/// An expression. `And` and `Or` hold a whole left-associative chain, so that its length never
/// adds to the depth of the tree; the first operand is never of the same kind.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Expr {
    Literal(Literal),
    Column(String),
    Function(String),
    Param(u32),
    Comparison(CompareOp, Box<Expr>, Box<Expr>),
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OrderItem {
    pub column: String,
    pub descending: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Select {
    pub table: String,
    /// `None` for `*`.
    pub columns: Option<Vec<String>>,
    pub condition: Option<Expr>,
    pub order_by: Vec<OrderItem>,
    /// An int `Literal` or a `Param`.
    pub limit: Option<Expr>,
    pub schema: Option<String>,
}

/// What a `CREATE STREAM` reads from.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum StreamSource {
    Broker {
        name: String,
        /// The lower-case name of a known Stream Engine.
        engine: String,
        /// The engine's options, in the order given.
        options: Vec<(String, String)>,
    },
    Table {
        name: String,
        schema: Option<String>,
        if_not_exists: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Statement {
    Select(Select),
    SelectFunctions(Vec<String>),
    Explain {
        query: Select,
        analyze: bool,
    },
    CreateTable {
        table: String,
        /// Names and pipedb type names.
        columns: Vec<(String, String)>,
        sort_key: Vec<String>,
        schema: Option<String>,
    },
    CreateStream {
        name: String,
        table: String,
        schema: Option<String>,
        source: StreamSource,
    },
    Insert {
        table: String,
        columns: Vec<String>,
        /// Each value is a `Literal` or a `Param`.
        rows: Vec<Vec<Expr>>,
        schema: Option<String>,
    },
    Set {
        name: String,
        values: Vec<Literal>,
        local: bool,
    },
    SetTransaction {
        modes: Vec<String>,
        session: bool,
    },
    Show(String),
    Begin(Vec<String>),
    Commit,
    Rollback,
    /// `None` for `ALL`.
    Deallocate(Option<String>),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compare(a: Datum<'_>, b: Datum<'_>) -> Ordering {
        a.compare(b).unwrap()
    }

    #[test]
    fn ints_and_floats_compare_exactly() {
        // 2**53 + 1 rounds to 2**53 as a float.
        assert_eq!(
            compare(
                Datum::Int(9_007_199_254_740_993),
                Datum::Float(2f64.powi(53))
            ),
            Ordering::Greater
        );
        assert_eq!(
            compare(Datum::Int(i64::MAX), Datum::Float(INT64_END)),
            Ordering::Less
        );
        assert_eq!(
            compare(Datum::Int(i64::MIN), Datum::Float(-INT64_END)),
            Ordering::Equal
        );
        assert_eq!(
            compare(Datum::Int(-2), Datum::Float(-2.5)),
            Ordering::Greater
        );
        assert_eq!(compare(Datum::Float(2.5), Datum::Int(2)), Ordering::Greater);
    }

    #[test]
    fn ints_beyond_int64_compare_exactly() {
        let big = Datum::BigInt("9223372036854775808");
        assert_eq!(compare(big, Datum::Float(INT64_END)), Ordering::Equal);
        assert_eq!(compare(big, Datum::Int(i64::MAX)), Ordering::Greater);
        assert_eq!(
            compare(Datum::BigInt("-9223372036854775809"), big),
            Ordering::Less
        );
        // 1e23 is 99999999999999991611392.
        let exact = Datum::BigInt("100000000000000000000000");
        assert_eq!(compare(exact, Datum::Float(1e23)), Ordering::Greater);
        assert_eq!(compare(exact, Datum::Float(f64::INFINITY)), Ordering::Less);
    }

    #[test]
    fn integers_are_normalised() {
        assert_eq!(Literal::integer(false, "007"), Literal::Int(7));
        assert_eq!(Literal::integer(true, "0"), Literal::Int(0));
        let above = Literal::integer(false, "9223372036854775808");
        assert!(matches!(above, Literal::BigInt(_)));
        assert_eq!(above.negated(), Literal::Int(i64::MIN));
        assert_eq!(Literal::Int(i64::MIN).negated(), above);
    }
}
