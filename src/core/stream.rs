//! Named Streams: what each one reads and the Table it inserts into, saved in
//! `_system/streams.jsonl`.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value as Json, json};

use crate::core::jsonl::{JsonlFile, Record};
use crate::core::python::PyRepr;
use crate::core::system::Directory;
use crate::error::{Error, Result};

const STREAMS_FILENAME: &str = "streams.jsonl";

/// The longest topic name Kafka accepts.
const MAX_TOPIC_LENGTH: usize = 249;

/// A Stream's definition. What differs between Stream Engines is in `engine`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDef {
    pub name: String,
    /// The Table that records are inserted into.
    pub table: String,
    /// What the engine reads from, such as a Kafka topic.
    pub source: String,
    pub engine: StreamEngine,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEngine {
    Kafka(KafkaOptions),
}

/// How a Kafka Stream reaches its topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaOptions {
    /// `host:port`, or several of them separated by commas.
    pub brokers: String,
    /// The consumer group whose committed offsets say where the Stream resumes.
    pub group_id: String,
}

impl KafkaOptions {
    /// Read the options of `CREATE STREAM` for the Stream called `stream`.
    fn from_options(stream: &str, options: &[(String, String)]) -> Result<Self> {
        let mut brokers = None;
        let mut group_id = None;
        for (name, value) in options {
            let slot = match name.as_str() {
                "brokers" => &mut brokers,
                "group_id" => &mut group_id,
                _ => {
                    let message = format!("Unknown KAFKA option {}", PyRepr(name));
                    return Err(Error::schema(message));
                }
            };
            Self::validate_text(name, value)?;
            if slot.replace(value.clone()).is_some() {
                return Err(Error::schema(format!("Duplicate KAFKA option {name}")));
            }
        }
        Ok(Self {
            brokers: brokers.ok_or_else(|| Error::schema("KAFKA needs the brokers option"))?,
            group_id: group_id.unwrap_or_else(|| Self::new_group_id(stream)),
        })
    }

    /// A group no other Stream has used, so that two data directories cannot split a topic
    /// between them, and a Stream created again does not resume from old offsets.
    fn new_group_id(stream: &str) -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("pipedb-{stream}-{nanos:x}")
    }

    fn validate_text(name: &str, value: &str) -> Result<()> {
        if value.trim().is_empty() || value.contains('\0') {
            let message = format!("KAFKA option {name} must be a non-empty text");
            return Err(Error::schema(message));
        }
        Ok(())
    }

    fn validate_topic(topic: &str) -> Result<()> {
        // A leading `^` would make librdkafka read the name as a pattern.
        let valid = !matches!(topic, "" | "." | "..")
            && topic.len() <= MAX_TOPIC_LENGTH
            && topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if valid {
            Ok(())
        } else {
            let message = format!("Invalid Kafka topic name {}", PyRepr(topic));
            Err(Error::schema(message))
        }
    }
}

impl StreamDef {
    /// The definition that `CREATE STREAM` asks for. `engine` is the engine's lower-case name.
    pub(crate) fn from_statement(
        name: &str,
        table: &str,
        source: &str,
        engine: &str,
        options: &[(String, String)],
    ) -> Result<Self> {
        let engine = match engine {
            "kafka" => StreamEngine::Kafka(KafkaOptions::from_options(name, options)?),
            _ => {
                let message = format!("Unknown stream engine {}", PyRepr(engine));
                return Err(Error::schema(message));
            }
        };
        let stream = Self {
            name: name.to_owned(),
            table: table.to_owned(),
            source: source.to_owned(),
            engine,
        };
        stream.validate()?;
        Ok(stream)
    }

    /// Check what an engine needs of a definition, however it was made.
    pub(crate) fn validate(&self) -> Result<()> {
        let StreamEngine::Kafka(kafka) = &self.engine;
        KafkaOptions::validate_topic(&self.source)?;
        KafkaOptions::validate_text("brokers", &kafka.brokers)?;
        KafkaOptions::validate_text("group_id", &kafka.group_id)
    }

    fn to_record(&self) -> Record {
        let (engine, options) = match &self.engine {
            StreamEngine::Kafka(kafka) => (
                "kafka",
                json!({"brokers": kafka.brokers, "group_id": kafka.group_id}),
            ),
        };
        Record::from_iter([
            ("stream".to_owned(), self.name.as_str().into()),
            ("table".to_owned(), self.table.as_str().into()),
            ("source".to_owned(), self.source.as_str().into()),
            ("engine".to_owned(), engine.into()),
            ("options".to_owned(), options),
        ])
    }

    fn from_record(record: &Record) -> Option<Self> {
        let text = |value: Option<&Json>| value.and_then(Json::as_str).map(str::to_owned);
        let options = record.get("options")?;
        let engine = match record.get("engine")?.as_str()? {
            "kafka" => StreamEngine::Kafka(KafkaOptions {
                brokers: text(options.get("brokers"))?,
                group_id: text(options.get("group_id"))?,
            }),
            _ => return None,
        };
        Some(Self {
            name: text(record.get("stream"))?,
            table: text(record.get("table"))?,
            source: text(record.get("source"))?,
            engine,
        })
    }
}

/// The saved definitions of a data directory whose lock is held. A directory without any has no
/// file.
pub(crate) struct StreamStore<'a>(pub &'a Path);

impl StreamStore<'_> {
    fn file(&self) -> JsonlFile {
        JsonlFile::new(self.0.join("_system").join(STREAMS_FILENAME))
    }

    /// The Streams in the order they were created.
    pub fn list(&self) -> Result<Vec<StreamDef>> {
        let file = self.file();
        file.records()?
            .map(|record| {
                StreamDef::from_record(&record?).ok_or_else(|| {
                    let path = file.path().display();
                    Error::corruption(format!("{path}: invalid Stream definition"))
                })
            })
            .collect()
    }

    /// Save a definition durably.
    pub fn add(&self, stream: &StreamDef) -> Result<()> {
        self.file().append(&stream.to_record())?;
        // The first Stream creates the file.
        Directory(&self.0.join("_system")).sync()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn define(source: &str, pairs: &[(&str, &str)]) -> Result<StreamDef> {
        StreamDef::from_statement("s", "t", source, "kafka", &options(pairs))
    }

    #[test]
    fn a_definition_is_read_back_as_it_was_saved() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("_system")).unwrap();
        let store = StreamStore(dir.path());
        assert!(store.list().unwrap().is_empty());
        let first = define("a.b-c_1", &[("brokers", "x:1,y:2"), ("group_id", "g")]).unwrap();
        let second = StreamDef {
            name: "other".into(),
            ..define("events", &[("brokers", "x:1")]).unwrap()
        };
        store.add(&first).unwrap();
        store.add(&second).unwrap();
        assert_eq!(store.list().unwrap(), [first, second]);
    }

    #[test]
    fn a_default_group_is_new_each_time() {
        let group = || {
            let StreamEngine::Kafka(kafka) = define("t", &[("brokers", "x:1")]).unwrap().engine;
            kafka.group_id
        };
        let first = group();
        assert!(first.starts_with("pipedb-s-"), "{first}");
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert_ne!(first, group());
    }

    #[test]
    fn bad_options_and_topics_are_refused() {
        let brokers = ("brokers", "x:1");
        for (source, pairs, message) in [
            ("t", &[][..], "KAFKA needs the brokers option"),
            (
                "t",
                &[("brokers", " ")],
                "KAFKA option brokers must be a non-empty text",
            ),
            ("t", &[brokers, brokers], "Duplicate KAFKA option brokers"),
            ("t", &[brokers, ("x", "y")], "Unknown KAFKA option 'x'"),
            ("", &[brokers], "Invalid Kafka topic name ''"),
            ("..", &[brokers], "Invalid Kafka topic name '..'"),
            ("^a", &[brokers], "Invalid Kafka topic name '^a'"),
            ("a b", &[brokers], "Invalid Kafka topic name 'a b'"),
        ] {
            assert_eq!(define(source, pairs).unwrap_err().message, message);
        }
        define(&"a".repeat(249), &[brokers]).unwrap();
        define(&"a".repeat(250), &[brokers]).unwrap_err();
    }

    #[test]
    fn a_damaged_definition_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("_system")).unwrap();
        for line in [
            r#"{"stream":"s"}"#,
            r#"{"stream":"s","table":"t","source":"a","engine":"x","options":{}}"#,
        ] {
            std::fs::write(
                dir.path().join("_system/streams.jsonl"),
                format!("{line}\n"),
            )
            .unwrap();
            let error = StreamStore(dir.path()).list().unwrap_err();
            assert_eq!(error.code, crate::error::Code::DataCorrupt);
        }
    }
}
