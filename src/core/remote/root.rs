//! The Root Object: who owns a Database on S3 and, when all state is there, that state.

use std::time::Duration;

use indexmap::IndexMap;
use serde_json::{Value as Json, json};

use crate::core::python::{PyJson, PyRepr};
use crate::error::{Error, Result};

/// The version of the format. A Root Object with another one is refused.
const FORMAT: u64 = 1;

/// Which data a Database keeps on S3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Only its Parts.
    Hybrid,
    /// All of it.
    Full,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Hybrid => "hybrid",
            Self::Full => "s3",
        }
    }
}

/// The process that opened the Database last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Owner {
    /// Unique to one opening of the Database.
    pub token: String,
    /// The host and process, for messages.
    pub name: String,
    pub lease: Duration,
    /// False once it has closed the Database.
    pub active: bool,
}

/// A run of complete lines of a System Table, in an object of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Segment {
    pub key: String,
    pub bytes: usize,
}

/// A System Table: its segments in order, and then the lines not yet in one.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct StoredFile {
    pub segments: Vec<Segment>,
    pub tail: String,
}

/// What the System Tables hold, by their names.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct State {
    pub files: IndexMap<String, StoredFile>,
    /// The contents of the recovery file, empty before the first one.
    pub recovery: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Root {
    pub mode: Mode,
    /// The ID of the Database, which a data directory of a hybrid one also has.
    pub database: String,
    /// How many times the Database has been opened.
    pub epoch: u64,
    /// Grows with each write of one owner, so that no two contents, and no two ETags, are equal.
    pub sequence: u64,
    pub owner: Owner,
    /// None for a hybrid Database.
    pub state: Option<State>,
}

impl Root {
    pub const NAME: &'static str = "pipedb.json";

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut root = json!({
            "format": FORMAT,
            "mode": self.mode.name(),
            "database": self.database,
            "epoch": self.epoch,
            "sequence": self.sequence,
            "owner": {
                "token": self.owner.token,
                "name": self.owner.name,
                "lease_ms": self.owner.lease.as_millis() as u64,
                "active": self.owner.active,
            },
        });
        if let Some(state) = &self.state {
            let files: serde_json::Map<String, Json> = state
                .files
                .iter()
                .map(|(name, file)| {
                    let segments: Vec<Json> = file
                        .segments
                        .iter()
                        .map(|segment| json!({"key": segment.key, "bytes": segment.bytes}))
                        .collect();
                    let file = json!({"segments": segments, "tail": file.tail});
                    (name.clone(), file)
                })
                .collect();
            root["files"] = Json::Object(files);
            root["recovery"] = state.recovery.as_str().into();
        }
        root.to_string().into_bytes()
    }

    /// Read a Root Object that `url` names.
    pub fn parse(url: &str, data: &[u8]) -> Result<Self> {
        let corrupt = || Error::corruption(format!("{url}/{}: invalid Root Object", Self::NAME));
        let root: Json = serde_json::from_slice(data).map_err(|_| corrupt())?;
        let format = root.get("format").map(PyJson).and_then(|n| n.unsigned());
        match format {
            Some(FORMAT) => {}
            Some(other) => {
                let message =
                    format!("{url} has format {other}, which this version of pipedb does not read");
                return Err(Error::validation(message));
            }
            None => return Err(corrupt()),
        }
        Self::read(&root).ok_or_else(corrupt)
    }

    fn read(root: &Json) -> Option<Self> {
        let text = |value: &Json, key: &str| value.get(key)?.as_str().map(str::to_owned);
        let number = |value: &Json, key: &str| PyJson(value.get(key)?).unsigned();
        let owner = root.get("owner")?;
        let mode = match root.get("mode")?.as_str()? {
            "hybrid" => Mode::Hybrid,
            "s3" => Mode::Full,
            _ => return None,
        };
        let state = match mode {
            Mode::Hybrid => None,
            Mode::Full => {
                let mut files = IndexMap::new();
                for (name, file) in root.get("files")?.as_object()? {
                    let segments = file
                        .get("segments")?
                        .as_array()?
                        .iter()
                        .map(|segment| {
                            Some(Segment {
                                key: text(segment, "key")?,
                                bytes: usize::try_from(number(segment, "bytes")?).ok()?,
                            })
                        })
                        .collect::<Option<_>>()?;
                    let tail = text(file, "tail")?;
                    files.insert(name.clone(), StoredFile { segments, tail });
                }
                let recovery = text(root, "recovery")?;
                Some(State { files, recovery })
            }
        };
        Some(Self {
            mode,
            database: text(root, "database")?,
            epoch: number(root, "epoch")?,
            sequence: number(root, "sequence")?,
            owner: Owner {
                token: text(owner, "token")?,
                name: text(owner, "name")?,
                lease: Duration::from_millis(number(owner, "lease_ms")?),
                active: owner.get("active")?.as_bool()?,
            },
            state,
        })
    }

    /// Fail unless this is a Database of `mode`.
    pub fn check_mode(&self, url: &str, mode: Mode) -> Result<()> {
        if self.mode == mode {
            return Ok(());
        }
        let (is, asked) = (PyRepr(self.mode.name()), PyRepr(mode.name()));
        Err(Error::validation(format!(
            "{url} holds a Database with storage {is}, and cannot be opened with storage {asked}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root() -> Root {
        let file = StoredFile {
            segments: vec![Segment {
                key: "_system/log.jsonl/0-9-e1".into(),
                bytes: 9,
            }],
            tail: "{\"op_id\":1}\n".into(),
        };
        Root {
            mode: Mode::Full,
            database: "d".into(),
            epoch: 3,
            sequence: 4,
            owner: Owner {
                token: "t".into(),
                name: "host:1".into(),
                lease: Duration::from_millis(1500),
                active: true,
            },
            state: Some(State {
                files: IndexMap::from([("log.jsonl".to_owned(), file)]),
                recovery: "{}".into(),
            }),
        }
    }

    #[test]
    fn it_is_read_back_as_it_was_written() {
        let hybrid = Root {
            mode: Mode::Hybrid,
            state: None,
            ..root()
        };
        for root in [root(), hybrid] {
            assert_eq!(Root::parse("s3://b/p", &root.to_bytes()).unwrap(), root);
        }
    }

    #[test]
    fn another_format_and_damage_are_refused() {
        let text = String::from_utf8(root().to_bytes()).unwrap();
        let newer = text.replace("\"format\":1", "\"format\":2");
        let error = Root::parse("s3://b/p", newer.as_bytes()).unwrap_err();
        assert!(error.message.contains("format 2"), "{error}");
        let damaged = text.replace("\"tail\"", "\"tale\"");
        for data in [damaged.as_bytes(), b"{}", b"", &text.as_bytes()[..40]] {
            let error = Root::parse("s3://b/p", data).unwrap_err();
            assert_eq!(error.code, crate::error::Code::DataCorrupt);
        }
    }
}
