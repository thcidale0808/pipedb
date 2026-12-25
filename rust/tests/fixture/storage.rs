//! A data directory as the fixtures hold one, and the commands run against it.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use fancy_regex::Regex;
use pipedb::core::database::Database;
use pipedb::error::{Code, Error, Result};
use pipedb::types::{Input, Value};
use serde_json::{Value as Json, json};

use super::{assert_unchanged, entries, list, record, rewriting, same, text};

/// A temporary directory that the fixtures call `<TMP>`, with a data directory in it.
pub struct Area(pub tempfile::TempDir);

impl Area {
    pub fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    pub fn data_dir(&self) -> PathBuf {
        self.0.path().join("db")
    }

    pub fn mask(&self, value: &Json) -> Json {
        let tmp = tmp_of(&self.data_dir());
        serde_json::from_str(&value.to_string().replace(&tmp, "<TMP>")).unwrap()
    }

    pub fn unmask(&self, value: &Json) -> Json {
        let tmp = tmp_of(&self.data_dir());
        serde_json::from_str(&value.to_string().replace("<TMP>", &tmp)).unwrap()
    }

    /// The files that the commands read, given as `[text, repeats]` pairs.
    pub fn write_files(&self, files: &Json) {
        for (name, pairs) in entries(files) {
            let data: Vec<u8> = list(pairs)
                .iter()
                .flat_map(|pair| {
                    let unit: Vec<u8> = text(&pair[0]).chars().map(|c| c as u8).collect();
                    unit.repeat(usize::try_from(pair[1].as_u64().unwrap()).unwrap())
                })
                .collect();
            fs::write(self.0.path().join(name), data).unwrap();
        }
    }

    /// Open the data directory, run the commands and close; return every reply.
    pub fn run(&self, commands: &[Json]) -> Json {
        self.run_at(&self.data_dir(), commands)
    }

    pub fn run_at(&self, data_dir: &Path, commands: &[Json]) -> Json {
        let mut replies = Vec::new();
        match Database::open(data_dir) {
            Ok(db) => {
                replies.push(json!({"ok": null}));
                for command in commands {
                    replies.push(reply(run(&db, &self.unmask(command))));
                }
            }
            Err(error) => replies.push(reply(Err(error))),
        }
        self.mask(&Json::from(replies))
    }
}

pub fn reply(result: Result<Json>) -> Json {
    match result {
        Ok(value) => json!({"ok": value}),
        Err(error) => json!({"error": {
            "code": (error.code != Code::Internal).then(|| error.code.as_str()),
            "message": error.message,
            "csv": error.csv.map(|csv| {
                json!({"op_ids": csv.op_ids, "chunk": csv.chunk, "row": csv.row})
            }),
        }}),
    }
}

pub fn strings(items: &Json) -> Vec<String> {
    list(items)
        .iter()
        .map(|item| text(item).to_owned())
        .collect()
}

/// A command of the fixtures: `create_table`, `insert`, `insert_csv` or `scan`.
pub fn run(db: &Database, command: &Json) -> Result<Json> {
    match text(&command["op"]) {
        "create_table" => {
            let columns: Vec<(String, String)> = list(&command["columns"])
                .iter()
                .map(|column| (text(&column[0]).into(), text(&column[1]).into()))
                .collect();
            let sort_key = strings(&command["sort_key"]);
            let op_id = db.create_table(text(&command["name"]), &columns, &sort_key)?;
            Ok(json!(op_id))
        }
        "insert" => {
            let rows: Vec<Input> = list(&command["rows"]).iter().map(Input::from).collect();
            let columns = strings(&command["columns"]);
            Ok(json!(db.insert_inputs(
                text(&command["table"]),
                &columns,
                &rows
            )?))
        }
        "insert_csv" => {
            let path = Path::new(text(&command["path"]));
            // A negative size is refused with the same message as zero.
            let chunk_size = command["chunk_size"].as_u64().unwrap_or(0);
            let chunk_size = usize::try_from(chunk_size).unwrap();
            Ok(json!(db.insert_from_file(
                text(&command["table"]),
                path,
                chunk_size
            )?))
        }
        "scan" => {
            let columns = (!command["columns"].is_null()).then(|| strings(&command["columns"]));
            let rows = db
                .scan(text(&command["table"]), columns.as_deref())?
                .map(|row| Ok(row?.iter().map(Value::to_json).collect()))
                .collect::<Result<Vec<Vec<Json>>>>()?;
            Ok(json!(rows))
        }
        op => Err(Error::internal(format!("unknown op {op}"))),
    }
}

pub fn hex(data: &[u8]) -> String {
    data.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

/// The payload of a `.col` file, if what follows the header is one whole zlib stream.
fn decompressed(stream: &[u8]) -> Option<Vec<u8>> {
    let mut decoder = flate2::bufread::ZlibDecoder::new(stream);
    let mut payload = Vec::new();
    decoder.read_to_end(&mut payload).ok()?;
    decoder.into_inner().is_empty().then_some(payload)
}

/// Every file and directory of a data directory, to compare what is in them: `.col` payloads
/// decompressed and System Tables parsed.
pub fn contents(data_dir: &Path, image: &Json) -> Json {
    let mut contents = BTreeMap::new();
    for (name, entry) in entries(image) {
        let data = match entry {
            Json::Null => {
                contents.insert(name.clone(), Json::Null);
                continue;
            }
            Json::String(text) => text.replace("<TMP>", &tmp_of(data_dir)).into_bytes(),
            _ => unhex(text(&entry["hex"])),
        };
        let parsed = |line: &[u8]| {
            let text = String::from_utf8_lossy(line).replace(&tmp_of(data_dir), "<TMP>");
            serde_json::from_str::<Json>(&text).unwrap_or(Json::from(text))
        };
        let value = if name.ends_with(".jsonl") {
            data.split(|&byte| byte == b'\n').map(parsed).collect()
        } else if name.ends_with(".json") {
            parsed(&data)
        } else if name.ends_with(".col") && data.len() >= 14 {
            match decompressed(&data[14..]) {
                Some(payload) => json!([hex(&data[..14]), hex(&payload)]),
                None => json!({"damaged": hex(&data)}),
            }
        } else {
            json!(hex(&data))
        };
        contents.insert(name.clone(), value);
    }
    contents.into_iter().collect()
}

/// Assert that the data directory holds what the recorded image does.
pub fn assert_files(data_dir: &Path, recorded: &Json, context: &str) {
    let image = image(data_dir);
    let actual = contents(data_dir, &image);
    let expected = contents(data_dir, recorded);
    if !same(&actual, &expected) && rewriting() {
        record(recorded, image);
    } else {
        assert_unchanged(&actual, &expected, context);
    }
}

/// The directory that holds `data_dir`, which the fixtures write as `<TMP>`.
pub fn tmp_of(data_dir: &Path) -> String {
    data_dir.parent().expect("a parent").display().to_string()
}

/// The data directory as the fixtures hold one.
pub fn image(data_dir: &Path) -> Json {
    fn walk(root: &Path, dir: &Path, image: &mut BTreeMap<String, Json>) {
        for entry in fs::read_dir(dir).expect("a directory") {
            let path = entry.expect("an entry").path();
            let name = path.strip_prefix(root).expect("below the root");
            let name = name.to_string_lossy().into_owned();
            if path.is_dir() {
                image.insert(name, Json::Null);
                walk(root, &path, image);
                continue;
            }
            let data = fs::read(&path).expect("a file");
            let value = match String::from_utf8(data) {
                Ok(text) if !name.ends_with(".col") => {
                    Json::from(text.replace(&tmp_of(root), "<TMP>"))
                }
                Ok(text) => json!({"hex": hex(text.as_bytes())}),
                Err(error) => json!({"hex": hex(error.as_bytes())}),
            };
            image.insert(name, value);
        }
    }
    let mut image = BTreeMap::new();
    walk(data_dir, data_dir, &mut image);
    let tmp = tmp_of(data_dir);
    shift_log_offsets(data_dir, &mut image, |log, offset| {
        let before = String::from_utf8_lossy(&log[..offset.min(log.len())]);
        before.replace(&tmp, "<TMP>").len()
    });
    image.into_iter().collect()
}

/// The offsets in `recovery.json` point into the Operation Log, which holds the paths of CSV
/// files, so an image counts them in the masked log, where they do not depend on `<TMP>`.
fn shift_log_offsets(
    data_dir: &Path,
    image: &mut BTreeMap<String, Json>,
    shift: impl Fn(&[u8], usize) -> usize,
) {
    static OFFSET: LazyLock<Regex> = LazyLock::new(|| Regex::new(r#"("log": ?)(\d+)"#).unwrap());
    let Ok(log) = fs::read(data_dir.join("_system/log.jsonl")) else {
        return;
    };
    if let Some(Json::String(recovery)) = image.get_mut("_system/recovery.json") {
        *recovery = OFFSET
            .replace_all(recovery, |found: &fancy_regex::Captures<'_>| {
                let offset = found[2].parse().expect("an offset");
                format!("{}{}", &found[1], shift(&log, offset))
            })
            .into_owned();
    }
}

/// Write the files of an image, or of the changes to one, where `false` removes a path.
pub fn restore(data_dir: &Path, image: &Json) {
    let remove = |path: &Path| {
        if path.is_dir() {
            fs::remove_dir_all(path).expect("removed");
        } else if path.exists() {
            fs::remove_file(path).expect("removed");
        }
    };
    fs::create_dir_all(data_dir).expect("created");
    for (name, entry) in entries(image) {
        let path = data_dir.join(name);
        // Below a path that the changes made a file, there is nothing left to remove.
        if *entry == Json::Bool(false) {
            remove(&path);
        }
    }
    for (name, entry) in entries(image) {
        let path = data_dir.join(name);
        match entry {
            Json::Bool(false) => {}
            Json::Null => {
                if !path.is_dir() {
                    remove(&path);
                }
                fs::create_dir_all(&path).expect("created");
            }
            entry => {
                if path.is_dir() {
                    remove(&path);
                }
                fs::create_dir_all(path.parent().expect("a parent")).expect("created");
                let data = match entry {
                    Json::String(text) => text.replace("<TMP>", &tmp_of(data_dir)).into_bytes(),
                    _ => unhex(text(&entry["hex"])),
                };
                fs::write(&path, data).expect("written");
            }
        }
    }
    if let Some(Json::String(recovery)) = image.get("_system/recovery.json") {
        let tmp = tmp_of(data_dir);
        let mut written = BTreeMap::from([(
            "_system/recovery.json".to_string(),
            Json::from(recovery.replace("<TMP>", &tmp)),
        )]);
        shift_log_offsets(data_dir, &mut written, |log, offset| {
            // The offset in the file that has as many bytes before it once masked.
            let masked = String::from_utf8_lossy(log).replace(&tmp, "<TMP>");
            let before = &masked.as_bytes()[..offset.min(masked.len())];
            String::from_utf8_lossy(before).replace("<TMP>", &tmp).len()
        });
        let recovery = text(&written["_system/recovery.json"]);
        fs::write(data_dir.join("_system/recovery.json"), recovery).expect("written");
    }
}
