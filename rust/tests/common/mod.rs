//! Shared by the tests that interrupt the storage core or watch what it reads.

#![allow(dead_code)] // Each test binary uses its own part of this.

use std::collections::BTreeSet;
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use pipedb::core::database::Database;
use pipedb::core::hooks::{Hooks, Step};
use pipedb::core::jsonl::JsonlFile;
use pipedb::error::Error;
use pipedb::types::{Row, Value};
use serde_json::Value as Json;

type Matcher = Box<dyn Fn(&Step<'_>) -> bool + Send>;

#[derive(Clone, Copy)]
enum Action {
    Fail,
    Crash,
}

#[derive(Default)]
struct State {
    faults: Vec<(Action, Matcher)>,
    seen: Vec<String>,
}

/// Faults to inject at the hook points, and a log of the points reached.
#[derive(Clone, Default)]
pub struct Faults(Arc<Mutex<State>>);

impl Faults {
    pub fn hooks(&self) -> Hooks {
        let faults = self.clone();
        Hooks::new(move |step| {
            let action = {
                let mut state = faults.0.lock().unwrap();
                state.seen.push(Self::describe(step));
                state
                    .faults
                    .iter()
                    .find(|(_, matches)| matches(step))
                    .map(|(action, _)| *action)
            };
            match action {
                Some(Action::Fail) => Err(Error::internal("interrupted")),
                Some(Action::Crash) => panic!("simulated crash"),
                None => Ok(()),
            }
        })
    }

    /// The step's name and the file it is about.
    fn describe(step: &Step<'_>) -> String {
        let path = match step {
            Step::ReadRecords(path)
            | Step::ReadSuffix(path, _)
            | Step::AppendOffset(path)
            | Step::Append(path)
            | Step::ReadColumn(path) => path.file_name().unwrap().to_string_lossy(),
            _ => return step.name().to_owned(),
        };
        match step {
            Step::ReadSuffix(_, offset) => format!("{} {path} {offset}", step.name()),
            _ => format!("{} {path}", step.name()),
        }
    }

    /// Return an error at matching steps, as an exception would.
    pub fn fail(&self, matches: impl Fn(&Step<'_>) -> bool + Send + 'static) {
        self.add(Action::Fail, matches);
    }

    /// Panic at matching steps, so that nothing cleans up.
    pub fn crash(&self, matches: impl Fn(&Step<'_>) -> bool + Send + 'static) {
        self.add(Action::Crash, matches);
    }

    fn add(&self, action: Action, matches: impl Fn(&Step<'_>) -> bool + Send + 'static) {
        self.0
            .lock()
            .unwrap()
            .faults
            .push((action, Box::new(matches)));
    }

    pub fn disarm(&self) {
        let mut state = self.0.lock().unwrap();
        state.faults.clear();
        state.seen.clear();
    }

    /// The steps reached whose name starts with `prefix`.
    pub fn seen(&self, prefix: &str) -> Vec<String> {
        let state = self.0.lock().unwrap();
        state
            .seen
            .iter()
            .filter(|step| step.starts_with(prefix))
            .cloned()
            .collect()
    }

    pub fn open(&self, data_dir: &Path) -> Database {
        Database::open_with(data_dir, self.hooks()).unwrap()
    }
}

/// Assert that `action` ends in a simulated crash.
pub fn crashes<T>(action: impl FnOnce() -> T) {
    let result = catch_unwind(AssertUnwindSafe(action));
    let panic = result.err().expect("no crash");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"simulated crash"));
}

pub fn open(data_dir: &Path) -> Database {
    Database::open(data_dir).unwrap()
}

pub fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| item.to_string()).collect()
}

pub fn schema(columns: &[(&str, &str)]) -> Vec<(String, String)> {
    columns
        .iter()
        .map(|&(name, kind)| (name.into(), kind.into()))
        .collect()
}

pub fn int(number: i64) -> Value {
    Value::Int(number)
}

pub fn text(value: &str) -> Value {
    Value::Str(value.into())
}

pub fn create(db: &Database, name: &str, columns: &[(&str, &str)], sort_key: &[&str]) -> u64 {
    db.create_table(name, &schema(columns), &strings(sort_key))
        .unwrap()
}

pub fn insert(db: &Database, table: &str, columns: &[&str], rows: &[Row]) -> u64 {
    db.insert_from_statement(table, &strings(columns), rows)
        .unwrap()
}

pub fn rows(db: &Database, table: &str) -> Vec<Row> {
    db.scan(table, None)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// The records of a file in `_system`.
pub fn records(data_dir: &Path, filename: &str) -> Vec<Json> {
    JsonlFile::new(data_dir.join("_system").join(filename))
        .read_all()
        .unwrap()
        .into_iter()
        .map(Json::Object)
        .collect()
}

pub fn recovery_state(data_dir: &Path) -> Json {
    serde_json::from_slice(&fs::read(data_dir.join("_system/recovery.json")).unwrap()).unwrap()
}

/// Every file and directory below `root`.
pub fn tree(root: &Path) -> BTreeSet<PathBuf> {
    let mut paths = BTreeSet::new();
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            paths.extend(tree(&path));
        }
        paths.insert(path);
    }
    paths
}

/// The contents of the files in `_system`.
pub fn system_files(data_dir: &Path) -> Vec<Vec<u8>> {
    ["catalog.jsonl", "log.jsonl", "parts.jsonl", "recovery.json"]
        .map(|name| fs::read(data_dir.join("_system").join(name)).unwrap())
        .to_vec()
}
