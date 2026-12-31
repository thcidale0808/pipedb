//! Compares pipedb, SQLite and DuckDB on synthetic data of a coding agent's workbench.

mod data;
mod engines;
mod report;
mod run;

use std::process::ExitCode;
use std::time::Instant;

use clap::Parser;

use crate::data::Dataset;
use crate::engines::{Candidate, Result};
use crate::report::Printout;
use crate::run::{Benchmark, Repetitions};

/// Compare pipedb, SQLite and DuckDB on the same synthetic data.
#[derive(Parser)]
pub struct Options {
    /// The same seed and number of rows always give the same data
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// Rows in each of the three tables
    #[arg(long, default_value_t = 1_000_000, value_parser = clap::value_parser!(u32).range(1..))]
    rows: u32,
}

impl Options {
    /// The most rows that `pipedb serve` merges into one Part, so that a bulk insert leaves Parts
    /// of the size that a Table settles at.
    const BATCH: usize = 65_536;
    const REPETITIONS: Repetitions = Repetitions {
        bulk: 3,
        query: 5,
        single: 50,
    };

    fn run(&self) -> Result<()> {
        let start = Instant::now();
        eprintln!("generating the data ...");
        let data = Dataset::generate(self.seed, self.rows as usize, Self::REPETITIONS.single);
        // Removed on success and on failure. TMPDIR chooses where.
        let dir = tempfile::Builder::new().prefix("pipedb-bench-").tempdir()?;
        let report = Benchmark {
            data: &data,
            repetitions: Self::REPETITIONS,
            batch: Self::BATCH,
            dir: dir.path(),
        }
        .run(&Candidate::all())?;
        let printout = Printout {
            seed: self.seed,
            data: &data,
            repetitions: Self::REPETITIONS,
            dir: dir.path(),
            report: &report,
            elapsed: start.elapsed(),
        };
        print!("{printout}");
        dir.close()?;
        Ok(())
    }
}

fn main() -> ExitCode {
    match Options::parse().run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}
