//! Runs the workloads. Every answer and every inserted row is checked, outside the timings, and
//! the first difference ends the run with an error, before anything is reported.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use pipedb::types::{Row, Value};

use crate::data::{Dataset, Table};
use crate::engines::{Answer, Candidate, Engine, Result};

#[derive(Debug, Clone, Copy)]
pub struct Repetitions {
    pub bulk: usize,
    pub query: usize,
    pub single: usize,
}

struct Query {
    label: &'static str,
    sql: String,
    /// Whether the query fixes the order of its rows. If not, they are compared sorted.
    ordered: bool,
}

impl Query {
    fn all(data: &Dataset) -> Vec<Self> {
        let query = |label, sql, ordered| Self {
            label,
            sql,
            ordered,
        };
        let middle = &data.events.rows[data.events.rows.len() / 2];
        let (Value::Int(ts), Value::Int(id)) = (&middle[0], &middle[1]) else {
            unreachable!("the key is two integers");
        };
        vec![
            query(
                "filter on a non-key column",
                "SELECT ts, id, tool, duration_ms, ok FROM tool_calls WHERE duration_ms > 100000"
                    .into(),
                false,
            ),
            query(
                "one row by key",
                format!("SELECT * FROM events WHERE ts = {ts} AND id = {id}"),
                true,
            ),
            query(
                "latest 10",
                "SELECT * FROM events ORDER BY ts DESC, id DESC LIMIT 10".into(),
                true,
            ),
            query(
                "top 10 by a non-key column",
                "SELECT * FROM token_usage ORDER BY cost_usd DESC, id LIMIT 10".into(),
                true,
            ),
            query(
                "GROUP BY",
                "SELECT model, count(*), sum(input_tokens), sum(output_tokens) FROM token_usage \
                 GROUP BY model"
                    .into(),
                false,
            ),
        ]
    }

    /// The answer in the order to compare it in, and how long it took.
    fn run(&self, engine: &mut dyn Engine) -> Result<(Answer, Duration)> {
        let start = Instant::now();
        let mut answer = engine.query(&self.sql)?;
        let time = start.elapsed();
        if let (Answer::Rows(rows), false) = (&mut answer, self.ordered) {
            rows.sort_by(|a, b| Value::compare_rows(a, b));
        }
        Ok((answer, time))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Median(Duration),
    Bytes(u64),
    Unsupported(String),
    Missing,
}

pub struct Measurement {
    pub workload: String,
    /// The statement, or what is measured.
    pub detail: String,
    /// One for each engine, in the order of [`Report::engines`].
    pub outcomes: Vec<Outcome>,
}

pub struct EngineInfo {
    pub name: &'static str,
    /// The version and the settings, or why the engine is missing.
    pub about: std::result::Result<(String, String), String>,
}

pub struct Report {
    pub engines: Vec<EngineInfo>,
    pub measurements: Vec<Measurement>,
}

/// An engine that is there, with its database open.
struct Running {
    name: &'static str,
    /// Its place among all engines, the missing ones included.
    column: usize,
    engine: Box<dyn Engine>,
    dir: PathBuf,
}

impl Running {
    /// Fail unless `table` holds exactly `expected`.
    fn check_rows(&mut self, table: &Table, expected: &[Row]) -> Result<()> {
        let sql = format!(
            "SELECT * FROM {} ORDER BY {}",
            table.name,
            Table::KEY.join(", ")
        );
        match self.engine.query(&sql)? {
            Answer::Rows(rows) => Difference::check(
                &format!("the rows inserted into {}", table.name),
                ("the input", expected),
                (self.name, &rows),
            ),
            Answer::Unsupported(reason) => {
                Err(format!("{} cannot read {} back: {reason}", self.name, table.name).into())
            }
        }
    }
}

struct Difference;

impl Difference {
    fn check(what: &str, expected: (&str, &[Row]), actual: (&str, &[Row])) -> Result<()> {
        if expected.1 == actual.1 {
            return Ok(());
        }
        let index = expected
            .1
            .iter()
            .zip(actual.1)
            .position(|(a, b)| a != b)
            .unwrap_or(expected.1.len().min(actual.1.len()));
        let side = |(name, rows): (&str, &[Row])| match rows.get(index) {
            Some(row) => format!("{name} has {row:?} ({} rows)", rows.len()),
            None => format!("{name} has no such row ({} rows)", rows.len()),
        };
        Err(format!(
            "MISMATCH in {what}, at row {}: {}; {}",
            index + 1,
            side(expected),
            side(actual)
        )
        .into())
    }
}

pub struct Benchmark<'a> {
    pub data: &'a Dataset,
    pub repetitions: Repetitions,
    /// The most rows in one bulk commit.
    pub batch: usize,
    /// An empty directory, which the caller removes.
    pub dir: &'a Path,
}

impl Benchmark<'_> {
    pub fn run(&self, candidates: &[Candidate]) -> Result<Report> {
        let missing = vec![Outcome::Missing; candidates.len()];
        let (mut running, bulk) = self.bulk_insert(candidates, &missing)?;
        let mut measurements = vec![bulk, self.disk_size(&mut running, &missing)?];
        for query in Query::all(self.data) {
            eprintln!("{} ...", query.label);
            measurements.push(self.query(&query, &mut running, &missing)?);
        }
        measurements.push(self.single_inserts(&mut running, &missing)?);

        let mut engines: Vec<_> = candidates
            .iter()
            .map(|candidate| EngineInfo {
                name: candidate.name,
                about: Err(candidate.open.as_ref().err().cloned().unwrap_or_default()),
            })
            .collect();
        for it in &running {
            engines[it.column].about = Ok((it.engine.version()?, it.engine.settings()?));
        }
        Ok(Report {
            engines,
            measurements,
        })
    }

    /// Fill a fresh database for every repetition, and keep the last one of each engine.
    fn bulk_insert(
        &self,
        candidates: &[Candidate],
        missing: &[Outcome],
    ) -> Result<(Vec<Running>, Measurement)> {
        let mut times = vec![Vec::new(); candidates.len()];
        let mut kept = Vec::new();
        for repetition in 1..=self.repetitions.bulk {
            eprintln!("bulk insert {repetition} of {} ...", self.repetitions.bulk);
            for Running { engine, dir, .. } in kept.drain(..) {
                drop(engine);
                fs::remove_dir_all(dir)?;
            }
            for (column, candidate) in candidates.iter().enumerate() {
                let Ok(open) = &candidate.open else { continue };
                let dir = self.dir.join(format!("{column}-{repetition}"));
                fs::create_dir(&dir)?;
                let mut it = Running {
                    name: candidate.name,
                    column,
                    engine: open(&dir)?,
                    dir,
                };
                times[column].push(self.fill(it.engine.as_mut())?);
                for table in self.data.tables() {
                    it.check_rows(table, &table.rows)?;
                }
                kept.push(it);
            }
        }
        let mut outcomes = missing.to_vec();
        for it in &kept {
            outcomes[it.column] = Outcome::Median(median(&mut times[it.column]));
        }
        let measurement = Measurement {
            workload: "bulk insert".into(),
            detail: format!(
                "all three tables, one durable commit for every {} rows",
                self.batch
            ),
            outcomes,
        };
        Ok((kept, measurement))
    }

    fn fill(&self, engine: &mut dyn Engine) -> Result<Duration> {
        for table in self.data.tables() {
            engine.create(table)?;
        }
        let start = Instant::now();
        for table in self.data.tables() {
            for rows in table.rows.chunks(self.batch) {
                engine.insert(table, rows)?;
            }
        }
        Ok(start.elapsed())
    }

    fn disk_size(&self, running: &mut [Running], missing: &[Outcome]) -> Result<Measurement> {
        let mut outcomes = missing.to_vec();
        for it in running {
            it.engine.checkpoint()?;
            outcomes[it.column] = Outcome::Bytes(size_of_dir(&it.dir)?);
        }
        Ok(Measurement {
            workload: "disk size".into(),
            detail: "all files after the bulk insert and a checkpoint".into(),
            outcomes,
        })
    }

    fn query(
        &self,
        query: &Query,
        running: &mut [Running],
        missing: &[Outcome],
    ) -> Result<Measurement> {
        let mut outcomes = missing.to_vec();
        let mut expected: Option<(&'static str, Vec<Row>)> = None;
        let mut supporting = Vec::new();
        // An untimed pass, which compares the engines and warms their caches.
        for it in running {
            match query.run(it.engine.as_mut())?.0 {
                Answer::Unsupported(reason) => {
                    outcomes[it.column] = Outcome::Unsupported(reason);
                    continue;
                }
                Answer::Rows(rows) => match &expected {
                    None => expected = Some((it.name, rows)),
                    Some((name, first)) => {
                        Difference::check(query.label, (name, first), (it.name, &rows))?;
                    }
                },
            }
            supporting.push(it);
        }

        let mut detail = query.sql.clone();
        if supporting.len() == 1 {
            detail.push_str(" [answer not compared: only one engine ran it]");
        }
        if let Some((name, expected)) = expected {
            let mut times = vec![Vec::new(); supporting.len()];
            for _ in 0..self.repetitions.query {
                for (it, times) in supporting.iter_mut().zip(&mut times) {
                    let (answer, time) = query.run(it.engine.as_mut())?;
                    let Answer::Rows(rows) = answer else {
                        return Err(format!("{} stopped running {}", it.name, query.label).into());
                    };
                    Difference::check(query.label, (name, &expected), (it.name, &rows))?;
                    times.push(time);
                }
            }
            for (it, times) in supporting.iter().zip(&mut times) {
                outcomes[it.column] = Outcome::Median(median(times));
            }
        }
        Ok(Measurement {
            workload: query.label.into(),
            detail,
            outcomes,
        })
    }

    fn single_inserts(&self, running: &mut [Running], missing: &[Outcome]) -> Result<Measurement> {
        eprintln!("durable one-row inserts ...");
        let events = &self.data.events;
        let mut times = vec![Vec::new(); running.len()];
        for row in &self.data.single_events {
            for (it, times) in running.iter_mut().zip(&mut times) {
                let start = Instant::now();
                it.engine.insert_one(events, row)?;
                times.push(start.elapsed());
            }
        }
        let mut expected = events.rows.clone();
        expected.extend(self.data.single_events.iter().cloned());
        let mut outcomes = missing.to_vec();
        for (it, times) in running.iter_mut().zip(&mut times) {
            it.check_rows(events, &expected)?;
            outcomes[it.column] = Outcome::Median(median(times));
        }
        Ok(Measurement {
            workload: "durable one-row insert".into(),
            detail: "into events, after the bulk insert, one commit per row".into(),
            outcomes,
        })
    }
}

/// The middle time, or the later of the two in the middle.
fn median(times: &mut [Duration]) -> Duration {
    times.sort();
    times[times.len() / 2]
}

fn size_of_dir(dir: &Path) -> Result<u64> {
    let mut total = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        total += if metadata.is_dir() {
            size_of_dir(&entry.path())?
        } else {
            metadata.len()
        };
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real engine whose answers, or stored rows, go wrong in one place.
    struct Broken {
        inner: Box<dyn Engine>,
        wrong_query: &'static str,
    }

    impl Engine for Broken {
        fn version(&self) -> Result<String> {
            self.inner.version()
        }

        fn settings(&self) -> Result<String> {
            self.inner.settings()
        }

        fn create(&mut self, table: &Table) -> Result<()> {
            self.inner.create(table)
        }

        fn insert(&mut self, table: &Table, rows: &[Row]) -> Result<()> {
            self.inner.insert(table, rows)
        }

        fn query(&mut self, sql: &str) -> Result<Answer> {
            let mut answer = self.inner.query(sql)?;
            if let (Answer::Rows(rows), true) = (&mut answer, sql.contains(self.wrong_query)) {
                rows.pop();
            }
            Ok(answer)
        }
    }

    fn pipedb() -> Candidate {
        Candidate::all().remove(0)
    }

    /// A second pipedb whose queries that contain `wrong_query` lose their last row.
    fn broken(wrong_query: &'static str) -> Candidate {
        let open = pipedb().open.unwrap_or_else(|reason| panic!("{reason}"));
        Candidate::new("broken", move |dir| {
            Ok(Box::new(Broken {
                inner: open(dir)?,
                wrong_query,
            }))
        })
    }

    fn run(candidates: &[Candidate]) -> Result<Report> {
        let dir = tempfile::tempdir()?;
        Benchmark {
            data: &Dataset::generate(3, 1_000, 3),
            repetitions: Repetitions {
                bulk: 2,
                query: 2,
                single: 3,
            },
            batch: 300,
            dir: dir.path(),
        }
        .run(candidates)
    }

    fn failure(candidates: &[Candidate]) -> String {
        match run(candidates) {
            Ok(_) => panic!("the run passed"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn every_engine_agrees_and_every_workload_has_an_outcome() {
        let candidates = Candidate::all();
        let report = run(&candidates).unwrap();
        assert_eq!(report.measurements.len(), 8);
        for measurement in &report.measurements {
            for (candidate, outcome) in candidates.iter().zip(&measurement.outcomes) {
                let missing = *outcome == Outcome::Missing;
                assert_eq!(missing, candidate.open.is_err(), "{}", measurement.workload);
            }
        }
    }

    #[test]
    fn a_different_answer_fails_the_run() {
        let error = failure(&[pipedb(), broken("LIMIT 10")]);
        assert!(
            error.starts_with("MISMATCH in latest 10, at row 10: pipedb has ["),
            "{error}"
        );
        assert!(
            error.ends_with("broken has no such row (9 rows)"),
            "{error}"
        );
    }

    #[test]
    fn a_lost_row_fails_the_run() {
        let error = failure(&[broken("FROM tool_calls ORDER BY")]);
        let expected = "MISMATCH in the rows inserted into tool_calls, at row 1000: the input has";
        assert!(error.starts_with(expected), "{error}");
    }

    #[test]
    fn a_missing_engine_is_reported_and_the_others_still_run() {
        let report = run(&[Candidate::not_built("SQLite", "sqlite"), pipedb()]).unwrap();
        assert_eq!(
            report.engines[0].about,
            Err("built without the `sqlite` feature".into())
        );
        assert!(report.engines[1].about.is_ok());
        for measurement in &report.measurements {
            assert_eq!(measurement.outcomes[0], Outcome::Missing);
            assert_ne!(measurement.outcomes[1], Outcome::Missing);
        }
    }

    #[test]
    fn an_unsupported_query_is_an_outcome_of_its_own() {
        struct NoLimit(Box<dyn Engine>);

        impl Engine for NoLimit {
            fn version(&self) -> Result<String> {
                self.0.version()
            }

            fn settings(&self) -> Result<String> {
                self.0.settings()
            }

            fn create(&mut self, table: &Table) -> Result<()> {
                self.0.create(table)
            }

            fn insert(&mut self, table: &Table, rows: &[Row]) -> Result<()> {
                self.0.insert(table, rows)
            }

            fn query(&mut self, sql: &str) -> Result<Answer> {
                if sql.contains("LIMIT") {
                    return Ok(Answer::Unsupported("no LIMIT".into()));
                }
                self.0.query(sql)
            }
        }

        let open = pipedb().open.unwrap_or_else(|reason| panic!("{reason}"));
        let limited = Candidate::new("limited", move |dir| Ok(Box::new(NoLimit(open(dir)?))));
        let report = run(&[limited, pipedb()]).unwrap();
        let latest = &report.measurements[4];
        assert_eq!(latest.workload, "latest 10");
        assert_eq!(latest.outcomes[0], Outcome::Unsupported("no LIMIT".into()));
        assert!(matches!(latest.outcomes[1], Outcome::Median(_)));
        assert!(latest.detail.ends_with("only one engine ran it]"));
    }
}
