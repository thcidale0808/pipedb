//! Describe a Query Plan as text for EXPLAIN and EXPLAIN ANALYZE. Mirrors
//! `pipedb/sql/explain.py`.

use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

use crate::core::database::Catalog;
use crate::error::Result;
use crate::pg::catalog::Session;
use crate::sql::ast::Select;
use crate::sql::executor::{Executor, Guard, Measurement, PartReader};
use crate::sql::plan::PlanNode;
use crate::sql::planner::Planner;
use crate::types::ColumnType;

pub(crate) const COLUMN: (&str, ColumnType) = ("QUERY PLAN", ColumnType::Str);

/// Plans a Query and describes its Query Plan, with one line per Operator, each indented under
/// its parent as Postgres does.
pub(crate) struct Explainer {
    plan: PlanNode,
    planning: Duration,
}

impl Explainer {
    /// The caller must hold the Database's operation lock; the other methods need none.
    pub(crate) fn new(query: &Select, catalog: &dyn Catalog, session: &Session) -> Result<Self> {
        let started = Instant::now();
        let plan = Planner::plan(query, catalog, session)?;
        Ok(Self {
            plan,
            planning: started.elapsed(),
        })
    }

    /// Describe the plan without running it.
    pub(crate) fn explain(&self) -> Vec<String> {
        indent(self.plan.operators().map(PlanNode::describe))
    }

    /// Run the whole plan, then describe it with what each Operator did. As in Postgres, an
    /// Operator's time includes its child's. Planning has its own time, which includes building
    /// the rows of a virtual table.
    pub(crate) fn analyze<R: PartReader>(&self, reader: &R, guard: Guard) -> Result<Vec<String>> {
        let mut executor = Executor::measuring(reader, guard);
        let started = Instant::now();
        for row in executor.run(&self.plan)? {
            row?;
        }
        let elapsed = started.elapsed();
        let operators = self.plan.operators().zip(executor.measurements());
        let mut lines =
            indent(operators.map(|(node, measured)| {
                format!("{} ({})", node.describe(), actual(node, &measured))
            }));
        lines.push(format!("Planning Time: {}", milliseconds(self.planning)));
        lines.push(format!("Execution Time: {}", milliseconds(elapsed)));
        Ok(lines)
    }
}

fn indent(descriptions: impl Iterator<Item = String>) -> Vec<String> {
    let line = |(depth, text): (usize, String)| match depth {
        0 => text,
        _ => format!("{}->  {text}", " ".repeat(6 * depth - 4)),
    };
    descriptions.enumerate().map(line).collect()
}

fn actual(node: &PlanNode, measured: &Measurement) -> String {
    let time = milliseconds(Duration::from_nanos(measured.nanos.load(Relaxed)));
    let mut text = format!("actual rows={} time={time}", measured.rows.load(Relaxed));
    if matches!(node, PlanNode::Scan(_)) {
        let parts = measured.parts_read.load(Relaxed);
        let bytes = measured.bytes_read.load(Relaxed);
        text += &format!(" parts_read={parts} bytes_read={bytes}");
    }
    text
}

fn milliseconds(duration: Duration) -> String {
    format!("{:.3} ms", duration.as_secs_f64() * 1000.0)
}
