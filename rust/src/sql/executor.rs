//! Run a Query Plan with the Volcano model: each Operator pulls rows from its child. Mirrors
//! `pipedb/sql/executor.py`.

use std::cmp::Ordering;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use crate::core::database::{PartEntry, TableDef};
use crate::core::hooks::Hooks;
use crate::core::scan::{OnRead, SnapshotScan};
use crate::error::{Code, Error, Result};
use crate::sql::ast::{CompareOp, Datum, Expr, Literal, OrderItem};
use crate::sql::engine::Rows;
use crate::sql::plan::PlanNode;
use crate::types::{ColumnType, Row};

/// Fails once the Database is closed.
pub(crate) type Guard = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// Reads the Parts of a Snapshot, lazily and in Sort Key order.
pub(crate) trait PartReader {
    fn read(
        &self,
        table: &TableDef,
        parts: Vec<PartEntry>,
        columns: &[String],
        on_read: Option<OnRead>,
    ) -> Result<Rows>;
}

/// The Parts in a data directory, read with the hooks of its Database.
pub(crate) struct DiskParts(pub PathBuf, pub Hooks);

impl PartReader for DiskParts {
    fn read(
        &self,
        table: &TableDef,
        parts: Vec<PartEntry>,
        columns: &[String],
        on_read: Option<OnRead>,
    ) -> Result<Rows> {
        let scan = SnapshotScan::new(&self.0, table, parts, Some(columns), on_read)?;
        Ok(Box::new(scan.with_hooks(self.1.clone())))
    }
}

/// What one Operator did while its plan ran. `nanos` includes the time of its child.
#[derive(Debug, Default)]
pub(crate) struct Measurement {
    pub rows: AtomicU64,
    pub nanos: AtomicU64,
    /// These two stay 0 unless the Operator is a Scan.
    pub parts_read: AtomicU64,
    pub bytes_read: AtomicU64,
}

/// Rows that stop with `LOCKED` once the Database closes, checking before and after each read.
pub(crate) struct Guarded {
    rows: Rows,
    guard: Guard,
    done: bool,
}

impl Guarded {
    pub(crate) fn rows(rows: Rows, guard: Guard) -> Rows {
        Box::new(Guarded {
            rows,
            guard,
            done: false,
        })
    }
}

impl Iterator for Guarded {
    type Item = Result<Row>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = (self.guard)().map(|()| self.rows.next()).and_then(|item| {
            let row = item.transpose()?;
            if row.is_some() {
                (self.guard)()?;
            }
            Ok(row)
        });
        self.done = !matches!(item, Ok(Some(_)));
        item.transpose()
    }
}

/// An expression over rows, with each column resolved to its index.
enum Compiled {
    Literal(Literal),
    Column(usize),
    Compare(CompareOp, Box<Compiled>, Box<Compiled>),
    Not(Box<Compiled>),
    /// One `deciding` operand settles the result: TRUE for OR, FALSE for AND.
    Chain {
        deciding: bool,
        operands: Vec<Compiled>,
    },
}

impl Compiled {
    fn new(expr: &Expr, columns: &[(String, ColumnType)]) -> Result<Self> {
        let compile = |expr: &Expr| Compiled::new(expr, columns);
        let all = |operands: &[Expr]| operands.iter().map(compile).collect::<Result<Vec<_>>>();
        Ok(match expr {
            Expr::Literal(value) => Compiled::Literal(value.clone()),
            Expr::Column(name) => Compiled::Column(PlanNode::position(columns, name)),
            Expr::Comparison(op, left, right) => {
                Compiled::Compare(*op, Box::new(compile(left)?), Box::new(compile(right)?))
            }
            Expr::Not(operand) => Compiled::Not(Box::new(compile(operand)?)),
            Expr::And(operands) => Compiled::Chain {
                deciding: false,
                operands: all(operands)?,
            },
            Expr::Or(operands) => Compiled::Chain {
                deciding: true,
                operands: all(operands)?,
            },
            Expr::Param(index) => {
                return Err(Error::new(
                    Code::Internal,
                    format!("Parameter ${index} has no value"),
                ));
            }
            Expr::Function(name) => {
                return Err(Error::new(
                    Code::Internal,
                    format!("Function {name} has no value"),
                ));
            }
        })
    }

    /// A NULL operand makes the result NULL, unless the other operands of an AND or OR decide it.
    fn eval<'a>(&'a self, row: &'a Row) -> Datum<'a> {
        match self {
            Compiled::Literal(value) => value.datum(),
            Compiled::Column(index) => Datum::from(&row[*index]),
            Compiled::Compare(op, left, right) => {
                let order = left.eval(row).compare(right.eval(row));
                order.map_or(Datum::Null, |order| Datum::Bool(op.holds(order)))
            }
            Compiled::Not(operand) => match operand.eval(row) {
                Datum::Bool(value) => Datum::Bool(!value),
                _ => Datum::Null,
            },
            Compiled::Chain { deciding, operands } => {
                let mut result = Datum::Bool(!deciding);
                for operand in operands {
                    match operand.eval(row) {
                        Datum::Bool(value) if value == *deciding => return Datum::Bool(value),
                        Datum::Null => result = Datum::Null,
                        _ => {}
                    }
                }
                result
            }
        }
    }
}

/// Order rows by `keys`, most significant first; NULL sorts as the greatest value, as in
/// Postgres, and rows with equal keys keep their order.
fn sort(rows: &mut [Row], keys: &[(usize, bool)]) {
    rows.sort_by(|a, b| {
        let by_key = |&(index, descending): &(usize, bool)| {
            let (a, b) = (Datum::from(&a[index]), Datum::from(&b[index]));
            let order = match (a, b) {
                (Datum::Null, Datum::Null) => Ordering::Equal,
                (Datum::Null, _) => Ordering::Greater,
                (_, Datum::Null) => Ordering::Less,
                _ => a.compare(b).unwrap_or(Ordering::Equal),
            };
            if descending { order.reverse() } else { order }
        };
        keys.iter()
            .map(by_key)
            .find(|order| order.is_ne())
            .unwrap_or(Ordering::Equal)
    });
}

/// Runs a Query Plan without parameters or functions, which binding replaces.
pub(crate) struct Executor<'a, R: PartReader> {
    reader: &'a R,
    /// Wraps the rows of the Scan or VirtualScan, to stop the Query between two of them.
    guard: Guard,
    /// With these, one per Operator from the root to the leaf, filled in as rows are pulled.
    measurements: Option<Vec<Arc<Measurement>>>,
}

impl<'a, R: PartReader> Executor<'a, R> {
    pub(crate) fn new(reader: &'a R, guard: Guard) -> Self {
        Self {
            reader,
            guard,
            measurements: None,
        }
    }

    pub(crate) fn measuring(reader: &'a R, guard: Guard) -> Self {
        Self {
            reader,
            guard,
            measurements: Some(Vec::new()),
        }
    }

    pub(crate) fn measurements(self) -> Vec<Arc<Measurement>> {
        self.measurements.unwrap_or_default()
    }

    /// The rows of `node`. No Part is read before the first row is pulled, and each Operator
    /// pulls only the rows it needs.
    pub(crate) fn run(&mut self, node: &PlanNode) -> Result<Rows> {
        let Some(measurements) = &mut self.measurements else {
            return self.rows(node, None);
        };
        let measurement = Arc::new(Measurement::default());
        measurements.push(measurement.clone());
        let on_read: OnRead = {
            let measurement = measurement.clone();
            Box::new(move |size| {
                measurement.parts_read.fetch_add(1, Relaxed);
                measurement.bytes_read.fetch_add(size, Relaxed);
            })
        };
        let mut rows = self.rows(node, Some(on_read))?;
        Ok(Box::new(std::iter::from_fn(move || {
            let started = Instant::now();
            let row = rows.next();
            measurement
                .nanos
                .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
            if matches!(row, Some(Ok(_))) {
                measurement.rows.fetch_add(1, Relaxed);
            }
            row
        })))
    }

    fn rows(&mut self, node: &PlanNode, on_read: Option<OnRead>) -> Result<Rows> {
        Ok(match node {
            PlanNode::Scan(scan) => {
                let parts = scan.parts.clone();
                let rows = self
                    .reader
                    .read(&scan.table, parts, &scan.columns, on_read)?;
                Guarded::rows(rows, self.guard.clone())
            }
            PlanNode::VirtualScan(scan) => {
                let rows = Box::new(scan.rows.clone().into_iter().map(Ok));
                Guarded::rows(rows, self.guard.clone())
            }
            PlanNode::Filter(child, expr) => {
                let test = Compiled::new(expr, &child.row_columns())?;
                let rows = self.run(child)?;
                Box::new(rows.filter(move |row| match row {
                    Ok(row) => matches!(test.eval(row), Datum::Bool(true)),
                    Err(_) => true,
                }))
            }
            PlanNode::Sort(child, keys) => {
                let columns = child.row_columns();
                let key =
                    |key: &OrderItem| (PlanNode::position(&columns, &key.column), key.descending);
                let keys: Vec<_> = keys.iter().map(key).collect();
                let rows = self.run(child)?;
                Box::new(std::iter::once_with(move || sorted(rows, &keys)).flatten())
            }
            PlanNode::Limit(child, count) => {
                let count = match count {
                    // A count above any number of rows limits nothing.
                    Expr::Literal(Literal::BigInt(_)) => usize::MAX,
                    Expr::Literal(Literal::Int(count)) => {
                        usize::try_from(*count).unwrap_or(usize::MAX)
                    }
                    _ => return Err(Error::new(Code::Internal, "LIMIT has no value")),
                };
                Box::new(self.run(child)?.take(count))
            }
            PlanNode::Project(child, columns) => {
                let available = child.row_columns();
                let positions: Vec<usize> = columns
                    .iter()
                    .map(|name| PlanNode::position(&available, name))
                    .collect();
                let project = move |row: Row| positions.iter().map(|&i| row[i].clone()).collect();
                let rows = self.run(child)?;
                Box::new(rows.map(move |row| row.map(&project)))
            }
        })
    }
}

/// All of `rows` in order, or the first error.
fn sorted(rows: Rows, keys: &[(usize, bool)]) -> Rows {
    match rows.collect::<Result<Vec<Row>>>() {
        Ok(mut rows) => {
            sort(&mut rows, keys);
            Box::new(rows.into_iter().map(Ok))
        }
        Err(error) => Box::new(std::iter::once(Err(error))),
    }
}
