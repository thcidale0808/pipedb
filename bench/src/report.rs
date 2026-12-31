//! Prints a finished run.

use std::fmt::{self, Display, Formatter};
use std::path::Path;
use std::process::Command;
use std::thread::available_parallelism;
use std::time::Duration;

use crate::data::{Dataset, Table};
use crate::run::{Outcome, Repetitions, Report};

pub struct Printout<'a> {
    pub seed: u64,
    pub data: &'a Dataset,
    pub repetitions: Repetitions,
    pub dir: &'a Path,
    pub report: &'a Report,
    pub elapsed: Duration,
}

impl Printout<'_> {
    fn git(args: &[&str]) -> Option<String> {
        let output = Command::new("git")
            .args(["-C", env!("CARGO_MANIFEST_DIR")])
            .args(args)
            .output()
            .ok()?;
        let text = String::from_utf8(output.stdout).ok()?;
        output.status.success().then(|| text.trim().to_owned())
    }

    /// The commit of the checkout, which is what `cargo run` has just built.
    fn commit() -> String {
        let Some(commit) = Self::git(&["rev-parse", "HEAD"]) else {
            return "unknown (no git checkout)".into();
        };
        match Self::git(&["status", "--porcelain"]).as_deref() {
            Some("") => commit,
            _ => format!("{commit}, with uncommitted changes"),
        }
    }
}

impl Display for Printout<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let cores = available_parallelism().map_or("unknown".into(), |n| n.to_string());
        let Repetitions {
            bulk,
            query,
            single,
        } = self.repetitions;
        writeln!(f, "pipedb benchmark")?;
        writeln!(f, "  commit       {}", Self::commit())?;
        if cfg!(debug_assertions) {
            writeln!(f, "  WARNING      a debug build: run it with --release")?;
        }
        writeln!(
            f,
            "  machine      {} {}, {cores} cores",
            std::env::consts::OS,
            std::env::consts::ARCH
        )?;
        writeln!(f, "  databases    {} (now removed)", self.dir.display())?;
        writeln!(f, "  seed         {}", self.seed)?;
        writeln!(
            f,
            "  key order    ({}), inserted in ascending order",
            Table::KEY.join(", ")
        )?;
        writeln!(
            f,
            "  repetitions  bulk insert {bulk}, each query {query} after an untimed one, \
             one-row insert {single}"
        )?;

        writeln!(f, "\nInput")?;
        for table in self.data.tables() {
            writeln!(
                f,
                "  {:<12} {:>9} rows  sha256 {}",
                table.name,
                table.rows.len(),
                table.hash()
            )?;
        }

        writeln!(f, "\nEngines and durability")?;
        for engine in &self.report.engines {
            match &engine.about {
                Ok((version, settings)) => {
                    writeln!(f, "  {:<7} {version}\n          {settings}", engine.name)?;
                }
                Err(reason) => writeln!(f, "  {:<7} MISSING: {reason}", engine.name)?,
            }
        }

        write!(f, "\n{:<28}", "Median")?;
        for engine in &self.report.engines {
            write!(f, "{:>14}", engine.name)?;
        }
        writeln!(f)?;
        for measurement in &self.report.measurements {
            write!(f, "{:<28}", measurement.workload)?;
            for outcome in &measurement.outcomes {
                write!(f, "{:>14}", outcome.to_string())?;
            }
            writeln!(f)?;
        }

        writeln!(f, "\nWhat was measured")?;
        for measurement in &self.report.measurements {
            writeln!(f, "  {}: {}", measurement.workload, measurement.detail)?;
            for (engine, outcome) in self.report.engines.iter().zip(&measurement.outcomes) {
                if let Outcome::Unsupported(reason) = outcome {
                    writeln!(f, "    unsupported by {}: {reason}", engine.name)?;
                }
            }
        }
        writeln!(
            f,
            "\nEvery inserted row matched the input, and the answers of the engines that ran a \
             query were equal.\nFinished in {:.0} s.",
            self.elapsed.as_secs_f64()
        )
    }
}

impl Display for Outcome {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Median(time) => {
                let ms = time.as_secs_f64() * 1e3;
                let decimals = if ms < 10.0 { 3 } else { 1 };
                write!(f, "{ms:.decimals$} ms")
            }
            Self::Bytes(bytes) => write!(f, "{:.1} MB", *bytes as f64 / 1e6),
            Self::Unsupported(_) => f.write_str("unsupported"),
            Self::Missing => f.write_str("missing"),
        }
    }
}
