//! `pipedb storage <data-dir>` drives the storage core for the parity tests, since CSV insert
//! and scan have no SQL. It opens the Database, which recovers it, and then runs one command
//! per line of standard input until the input ends. Every step answers with a line of JSON,
//! `{"ok": ...}` or `{"error": {...}}`, starting with the open.
//!
//! A command is an object with an `op` of `create_table`, `insert`, `insert_csv` or `scan`,
//! and its arguments. `"crash": {"step": ..., "nth": 1}` ends the process at the nth time the
//! command reaches that step, as a crash would.

use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use pipedb::error::{Code, Error, Result};
use pipedb::types::{Input, Value};
use serde_json::{Value as Json, json};

const CRASH_STATUS: i32 = 86;

/// The step to crash at, and how many more times to reach it first.
#[derive(Clone, Default)]
struct Crash(Arc<Mutex<Option<(String, u64)>>>);

impl Crash {
    fn arm(&self, command: &Json) {
        let crash = command.get("crash").and_then(|crash| {
            let step = crash.get("step")?.as_str()?.to_owned();
            let nth = crash.get("nth").and_then(Json::as_u64).unwrap_or(1);
            Some((step, nth))
        });
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = crash;
    }

    fn hooks(&self) -> Hooks {
        let crash = self.clone();
        Hooks::new(move |step| {
            let mut armed = crash.0.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some((name, remaining)) = armed.as_mut()
                && name == step.name()
            {
                *remaining = remaining.saturating_sub(1);
                if *remaining == 0 {
                    // Exit without unwinding, so that nothing cleans up.
                    std::process::exit(CRASH_STATUS);
                }
            }
            Ok(())
        })
    }
}

struct Session {
    database: Database,
}

impl Session {
    fn text<'a>(command: &'a Json, key: &str) -> Result<&'a str> {
        command
            .get(key)
            .and_then(Json::as_str)
            .ok_or_else(|| Error::internal(format!("command needs a string {key}")))
    }

    fn list<'a>(command: &'a Json, key: &str) -> Result<&'a [Json]> {
        command
            .get(key)
            .and_then(Json::as_array)
            .map(Vec::as_slice)
            .ok_or_else(|| Error::internal(format!("command needs a list {key}")))
    }

    fn strings(items: &[Json]) -> Result<Vec<String>> {
        items
            .iter()
            .map(|item| item.as_str().map(str::to_owned))
            .collect::<Option<_>>()
            .ok_or_else(|| Error::internal("command needs a list of strings"))
    }

    fn run(&self, command: &Json) -> Result<Json> {
        match Self::text(command, "op")? {
            "create_table" => {
                let columns = Self::list(command, "columns")?
                    .iter()
                    .map(
                        |column| match Self::strings(column.as_array()?).ok()?.as_slice() {
                            [name, type_name] => Some((name.clone(), type_name.clone())),
                            _ => None,
                        },
                    )
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| Error::internal("columns must be pairs of strings"))?;
                let sort_key = Self::strings(Self::list(command, "sort_key")?)?;
                let name = Self::text(command, "name")?;
                let op_id = self.database.create_table(name, &columns, &sort_key)?;
                Ok(json!(op_id))
            }
            "insert" => {
                let table = Self::text(command, "table")?;
                let columns = Self::strings(Self::list(command, "columns")?)?;
                let rows: Vec<Input> = Self::list(command, "rows")?
                    .iter()
                    .map(Input::from)
                    .collect();
                Ok(json!(self.database.insert_inputs(table, &columns, &rows)?))
            }
            "insert_csv" => {
                let table = Self::text(command, "table")?;
                let path = Path::new(Self::text(command, "path")?);
                // A negative size is refused with the same message as zero.
                let chunk_size = match command.get("chunk_size") {
                    Some(size) => size.as_u64().unwrap_or(0) as usize,
                    None => 10_000,
                };
                Ok(json!(
                    self.database.insert_from_file(table, path, chunk_size)?
                ))
            }
            "scan" => {
                let table = Self::text(command, "table")?;
                let columns = match command.get("columns") {
                    None | Some(Json::Null) => None,
                    Some(_) => Some(Self::strings(Self::list(command, "columns")?)?),
                };
                let rows = self
                    .database
                    .scan(table, columns.as_deref())?
                    .map(|row| Ok(row?.iter().map(Value::to_json).collect()))
                    .collect::<Result<Vec<Vec<Json>>>>()?;
                Ok(json!(rows))
            }
            op => Err(Error::internal(format!("unknown op {op}"))),
        }
    }

    fn reply(result: Result<Json>) -> Result<()> {
        let reply = match result {
            Ok(value) => json!({"ok": value}),
            Err(error) => json!({"error": {
                "code": (error.code != Code::Internal).then(|| error.code.as_str()),
                "message": error.message,
                "csv": error.csv.map(|csv| {
                    json!({"op_ids": csv.op_ids, "chunk": csv.chunk, "row": csv.row})
                }),
            }}),
        };
        let mut output = std::io::stdout().lock();
        writeln!(output, "{reply}")?;
        output.flush()?;
        Ok(())
    }
}

pub fn run(args: &[String]) -> Result<()> {
    let [command, data_dir] = args else {
        return Err(Error::internal("usage: pipedb storage <data-dir>"));
    };
    if command != "storage" {
        return Err(Error::internal("usage: pipedb storage <data-dir>"));
    }
    let crash = Crash::default();
    let database = match Database::open_with(Path::new(data_dir), crash.hooks()) {
        Ok(database) => database,
        Err(error) => {
            Session::reply(Err(error))?;
            std::process::exit(1);
        }
    };
    Session::reply(Ok(Json::Null))?;
    let session = Session { database };
    for line in std::io::stdin().lock().lines() {
        let command: Json = serde_json::from_str(&line?)
            .map_err(|error| Error::internal(format!("invalid command: {error}")))?;
        crash.arm(&command);
        Session::reply(session.run(&command))?;
    }
    Ok(())
}
