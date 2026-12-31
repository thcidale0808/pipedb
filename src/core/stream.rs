//! Named Streams: what each one reads and the Table it inserts into, saved in
//! `_system/streams.jsonl`.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::net::Ipv6Addr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value as Json, json};

use crate::core::jsonl::{JsonlFile, Record};
use crate::core::python::{PyJson, PyRepr};
use crate::core::system::{Commit, Directory};
use crate::error::{Error, Result};

pub(crate) const STREAMS_FILENAME: &str = "streams.jsonl";

/// The longest topic name Kafka accepts.
const MAX_TOPIC_LENGTH: usize = 249;

/// The longest name of an SQS queue, with `.fifo`.
const MAX_QUEUE_LENGTH: usize = 80;

/// The longest name RabbitMQ accepts, in bytes, for a stream and for a consumer.
const MAX_RABBITMQ_NAME_LENGTH: usize = 255;

/// A Stream's definition. What differs between Stream Engines is in `engine`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamDef {
    pub name: String,
    /// The Table that records are inserted into.
    pub table: String,
    /// What the engine reads from, such as a Kafka topic, a RabbitMQ stream, the URL of an SQS queue or a
    /// Table.
    pub source: String,
    pub engine: StreamEngine,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEngine {
    Kafka(KafkaOptions),
    RabbitMq(RabbitMqOptions),
    Sqs(SqsOptions),
    /// Another Table of the same Database.
    Table(TableOptions),
    /// A Staging Table, whose records are checked against the Table on the way.
    Staged(StagedOptions),
}

impl StreamEngine {
    /// Whether it reads a Table of the same Database, and not a broker.
    pub(crate) fn reads_table(&self) -> bool {
        matches!(self, Self::Table(_) | Self::Staged(_))
    }

    /// Set the last Operation before the Stream was created, if it reads a Table.
    fn start_after(&mut self, op_id: u64) {
        match self {
            Self::Table(TableOptions { start }) | Self::Staged(StagedOptions { start, .. }) => {
                *start = op_id
            }
            Self::Kafka(_) | Self::RabbitMq(_) | Self::Sqs(_) => {}
        }
    }
}

/// Where a Stream from a Table starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TableOptions {
    /// The last Operation before the Stream was created, whose rows and those before it are not
    /// copied. [`Database::create_stream`](crate::core::database::Database::create_stream)
    /// sets it.
    pub start: u64,
}

/// Where a Stream from a Staging Table starts, and where it puts the records it rejects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedOptions {
    /// As in [`TableOptions`].
    pub start: u64,
    /// The Table of the rejected records.
    pub rejected: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity<'a> {
    /// What the engine calls it, which also tells the engines' identities apart.
    pub kind: &'static str,
    pub name: Cow<'a, str>,
}

/// The options of one `CREATE STREAM`, by the names its engine knows.
struct GivenOptions<'a> {
    /// The engine's name, for messages.
    engine: &'static str,
    values: BTreeMap<&'a str, &'a str>,
}

impl<'a> GivenOptions<'a> {
    /// A message names an option but never repeats its value, which may be a secret that does
    /// not belong there.
    fn read(engine: &'static str, known: &[&str], options: &'a [(String, String)]) -> Result<Self> {
        let mut values = BTreeMap::new();
        for (name, value) in options {
            if !known.contains(&name.as_str()) {
                let message = format!("Unknown {engine} option {}", PyRepr(name));
                return Err(Error::schema(message));
            }
            Self::validate_text(engine, name, value)?;
            if values.insert(name.as_str(), value.as_str()).is_some() {
                return Err(Error::schema(format!("Duplicate {engine} option {name}")));
            }
        }
        Ok(Self { engine, values })
    }

    fn get(&self, name: &str) -> Option<String> {
        self.values.get(name).map(|value| (*value).to_owned())
    }

    fn require(&self, name: &str) -> Result<String> {
        self.get(name)
            .ok_or_else(|| Error::schema(format!("{} needs the {name} option", self.engine)))
    }

    fn validate_text(engine: &str, name: &str, value: &str) -> Result<()> {
        if value.trim().is_empty() || value.contains('\0') {
            let message = format!("{engine} option {name} must be a non-empty text");
            return Err(Error::schema(message));
        }
        Ok(())
    }

    /// An identity no other Stream has used, so that two data directories cannot share offsets,
    /// and a Stream created again does not resume from old ones.
    fn new_identity(stream: &str) -> String {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("pipedb-{stream}-{nanos:x}")
    }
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
        let given = GivenOptions::read("KAFKA", &["brokers", "group_id"], options)?;
        Ok(Self {
            brokers: given.require("brokers")?,
            group_id: given
                .get("group_id")
                .unwrap_or_else(|| GivenOptions::new_identity(stream)),
        })
    }

    fn validate(&self, topic: &str) -> Result<()> {
        Self::validate_topic(topic)?;
        GivenOptions::validate_text("KAFKA", "brokers", &self.brokers)?;
        GivenOptions::validate_text("KAFKA", "group_id", &self.group_id)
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

/// How a RabbitMQ Stream reaches its stream. It logs in as the broker's default user, so there
/// are no credentials to save.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RabbitMqOptions {
    /// `host:port` of the stream protocol, or several of them separated by commas.
    pub brokers: String,
    /// The name under which the broker keeps the offset where the Stream resumes.
    pub consumer_name: String,
}

impl RabbitMqOptions {
    /// Read the options of `CREATE STREAM` for the Stream called `stream`.
    fn from_options(stream: &str, options: &[(String, String)]) -> Result<Self> {
        let given = GivenOptions::read("RABBITMQ", &["brokers", "consumer_name"], options)?;
        Ok(Self {
            brokers: given.require("brokers")?,
            consumer_name: given
                .get("consumer_name")
                .unwrap_or_else(|| GivenOptions::new_identity(stream)),
        })
    }

    /// The `host:port` of each broker.
    pub(crate) fn addresses(&self) -> impl Iterator<Item = &str> {
        self.brokers.split(',').map(str::trim)
    }

    fn validate(&self, source: &str) -> Result<()> {
        if !Self::is_name(source) {
            let message = format!("Invalid RabbitMQ stream name {}", PyRepr(source));
            return Err(Error::schema(message));
        }
        if !self.addresses().all(Self::is_address) {
            // It may be a URL with a password, so the message does not repeat it.
            return Err(Error::schema(
                "RABBITMQ option brokers must be host:port, or several separated by commas",
            ));
        }
        if !Self::is_name(&self.consumer_name) {
            let message = format!(
                "RABBITMQ option consumer_name must be 1 to {MAX_RABBITMQ_NAME_LENGTH} bytes, \
                 without control characters or outer spaces"
            );
            return Err(Error::schema(message));
        }
        Ok(())
    }

    fn is_name(name: &str) -> bool {
        !name.is_empty()
            && name.len() <= MAX_RABBITMQ_NAME_LENGTH
            && name.trim() == name
            && !name.contains(char::is_control)
    }

    fn is_address(address: &str) -> bool {
        let Some((host, port)) = address.rsplit_once(':') else {
            return false;
        };
        let host = match host.strip_prefix('[') {
            Some(ip) => ip
                .strip_suffix(']')
                .is_some_and(|ip| ip.parse::<Ipv6Addr>().is_ok()),
            None => {
                !host.is_empty()
                    && host
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
            }
        };
        host && port.bytes().all(|b| b.is_ascii_digit())
            && port.parse::<u16>().is_ok_and(|port| port != 0)
    }
}

/// How an SQS Stream reaches its queue, whose URL is the Stream's source. The credentials are the
/// Server's own, from its environment, so there are none to save.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqsOptions {
    /// The AWS region of the queue, such as `eu-west-1`.
    pub region: String,
}

impl SqsOptions {
    /// Read the options of `CREATE STREAM` for the queue at `url`.
    fn from_options(url: &str, options: &[(String, String)]) -> Result<Self> {
        let given = GivenOptions::read("SQS", &["region"], options)?;
        let host = Self::host_of(url)?;
        let region = match given.get("region") {
            Some(region) => region,
            None => Self::region_of(host).map(str::to_owned).ok_or_else(|| {
                Error::schema("SQS needs the region option, as the queue URL does not name one")
            })?,
        };
        Ok(Self { region })
    }

    /// Whether the queue is a FIFO queue, whose name always ends like this.
    pub(crate) fn is_fifo(url: &str) -> bool {
        url.ends_with(".fifo")
    }

    /// The region, account and name of the queue at `url`. The host does not matter: AWS has
    /// several for each region, and requests do not go to the one in the URL.
    fn queue(&self, url: &str) -> String {
        let mut parts = url.rsplitn(3, '/');
        let name = parts.next().unwrap_or_default();
        let account = parts.next().unwrap_or_default();
        format!("{}/{account}/{name}", self.region)
    }

    fn validate(&self, url: &str) -> Result<()> {
        let host = Self::host_of(url)?;
        if !Self::is_region(&self.region) {
            return Err(Error::schema(
                "SQS option region must be the name of an AWS region, such as eu-west-1",
            ));
        }
        if Self::region_of(host).is_some_and(|region| region != self.region) {
            return Err(Error::schema(
                "SQS option region is not the region in the queue URL",
            ));
        }
        Ok(())
    }

    /// The host of `http[s]://HOST[:PORT]/ACCOUNT/NAME`.
    fn host_of(url: &str) -> Result<&str> {
        Self::find_host(url).ok_or_else(|| {
            // It may hold a password or a signature, so the message does not repeat it.
            Error::schema(
                "The source of an SQS Stream must be a queue URL, such as \
                 https://sqs.eu-west-1.amazonaws.com/123456789012/clicks",
            )
        })
    }

    fn find_host(url: &str) -> Option<&str> {
        let rest = url
            .strip_prefix("https://")
            .or_else(|| url.strip_prefix("http://"))?;
        let (authority, path) = rest.split_once('/')?;
        let (account, name) = path.split_once('/')?;
        let host = match authority.split_once(':') {
            Some((host, _)) if RabbitMqOptions::is_address(authority) => host,
            Some(_) => return None,
            None => authority,
        };
        let is_host = !host.is_empty()
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        let is_account = account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit());
        let stem = name.strip_suffix(".fifo").unwrap_or(name);
        let is_name = !stem.is_empty()
            && name.len() <= MAX_QUEUE_LENGTH
            && stem
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        (is_host && is_account && is_name).then_some(host)
    }

    /// The region that a host of AWS names.
    fn region_of(host: &str) -> Option<&str> {
        let labels: Vec<&str> = host.split('.').collect();
        let region = match labels[..] {
            ["sqs" | "sqs-fips", region, "amazonaws", "com"]
            | ["sqs" | "sqs-fips", region, "amazonaws", "com", "cn"]
            | ["sqs" | "sqs-fips", region, "api", "aws"]
            | [region, "queue", "amazonaws", "com"]
            | [.., "sqs", region, "vpce", "amazonaws", "com"] => region,
            ["queue", "amazonaws", "com"] => "us-east-1",
            _ => return None,
        };
        Self::is_region(region).then_some(region)
    }

    fn is_region(region: &str) -> bool {
        (1..=63).contains(&region.len())
            && region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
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
            "rabbitmq" => StreamEngine::RabbitMq(RabbitMqOptions::from_options(name, options)?),
            "sqs" => StreamEngine::Sqs(SqsOptions::from_options(source, options)?),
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

    /// A definition that copies the rows of Table `source` into `table`.
    pub fn from_table(name: &str, table: &str, source: &str) -> Self {
        Self {
            name: name.to_owned(),
            table: table.to_owned(),
            source: source.to_owned(),
            engine: StreamEngine::Table(TableOptions::default()),
        }
    }

    /// What no two Streams may share: what the broker keeps this Stream's offsets under, or the
    /// queue it takes messages from. A Stream from a Table has no broker, and is known by its own
    /// name.
    pub(crate) fn identity(&self) -> Option<Identity<'_>> {
        Some(match &self.engine {
            StreamEngine::Kafka(kafka) => Identity {
                kind: "Consumer group",
                name: kafka.group_id.as_str().into(),
            },
            StreamEngine::RabbitMq(rabbitmq) => Identity {
                kind: "Consumer",
                name: rabbitmq.consumer_name.as_str().into(),
            },
            // Two Streams would each get a part of the messages.
            StreamEngine::Sqs(sqs) => Identity {
                kind: "SQS queue",
                name: sqs.queue(&self.source).into(),
            },
            StreamEngine::Table(_) | StreamEngine::Staged(_) => return None,
        })
    }

    /// The definition that delivers the records of Table `source` into `table`, or, with the
    /// reason, into `rejected`.
    pub(crate) fn from_staging(name: &str, table: &str, source: &str, rejected: &str) -> Self {
        Self {
            engine: StreamEngine::Staged(StagedOptions {
                start: 0,
                rejected: rejected.to_owned(),
            }),
            ..Self::from_table(name, table, source)
        }
    }

    /// The same Stream, starting after the Operation `op_id` if it reads a Table.
    pub(crate) fn starting_after(mut self, op_id: u64) -> Self {
        self.engine.start_after(op_id);
        self
    }

    /// Whether both ask for the same Stream, wherever each starts.
    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.clone().starting_after(0) == other.clone().starting_after(0)
    }

    /// Check what an engine needs of a definition, however it was made.
    pub(crate) fn validate(&self) -> Result<()> {
        match &self.engine {
            StreamEngine::Kafka(kafka) => kafka.validate(&self.source),
            StreamEngine::RabbitMq(rabbitmq) => rabbitmq.validate(&self.source),
            StreamEngine::Sqs(sqs) => sqs.validate(&self.source),
            StreamEngine::Table(_) | StreamEngine::Staged(_) if self.source == self.table => {
                let table = PyRepr(&self.table);
                let message = format!("A Stream cannot copy Table {table} into itself");
                Err(Error::schema(message))
            }
            StreamEngine::Staged(staged)
                if [&self.source, &self.table].contains(&&staged.rejected) =>
            {
                let table = PyRepr(&staged.rejected);
                let message = format!("Rejected records need a Table of their own, not {table}");
                Err(Error::schema(message))
            }
            StreamEngine::Table(_) | StreamEngine::Staged(_) => Ok(()),
        }
    }

    fn to_record(&self) -> Record {
        let (engine, options) = match &self.engine {
            StreamEngine::Kafka(kafka) => (
                "kafka",
                json!({"brokers": kafka.brokers, "group_id": kafka.group_id}),
            ),
            StreamEngine::RabbitMq(rabbitmq) => (
                "rabbitmq",
                json!({"brokers": rabbitmq.brokers, "consumer_name": rabbitmq.consumer_name}),
            ),
            StreamEngine::Sqs(sqs) => ("sqs", json!({"region": sqs.region})),
            StreamEngine::Table(table) => ("table", json!({"start": table.start})),
            StreamEngine::Staged(staged) => (
                "staged",
                json!({"start": staged.start, "rejected": staged.rejected}),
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
            "rabbitmq" => StreamEngine::RabbitMq(RabbitMqOptions {
                brokers: text(options.get("brokers"))?,
                consumer_name: text(options.get("consumer_name"))?,
            }),
            "sqs" => StreamEngine::Sqs(SqsOptions {
                region: text(options.get("region"))?,
            }),
            "table" => StreamEngine::Table(TableOptions {
                start: PyJson(options.get("start")?).unsigned()?,
            }),
            "staged" => StreamEngine::Staged(StagedOptions {
                start: PyJson(options.get("start")?).unsigned()?,
                rejected: text(options.get("rejected"))?,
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

/// The key of a record that takes back the definition of the Stream it names.
const WITHDRAWN: &str = "withdrawn";

/// The saved definitions of a Database that this process owns. A data directory without any has
/// no file.
#[derive(Debug)]
pub(crate) struct StreamStore {
    pub file: JsonlFile,
    pub commit: Commit,
}

impl StreamStore {
    /// The Streams in the order they were created.
    pub fn list(&self) -> Result<Vec<StreamDef>> {
        let mut streams: Vec<StreamDef> = Vec::new();
        for record in self.file.records()? {
            let record = record?;
            if let Some(name) = record.get(WITHDRAWN).and_then(Json::as_str) {
                streams.retain(|stream| stream.name != name);
                continue;
            }
            streams.push(StreamDef::from_record(&record).ok_or_else(|| {
                let path = self.file.path().display();
                Error::corruption(format!("{path}: invalid Stream definition"))
            })?);
        }
        Ok(streams)
    }

    /// Save a definition durably, whose name no saved one has. If that fails, there is no such
    /// Stream, and it can be tried again.
    pub fn add(&self, stream: &StreamDef) -> Result<()> {
        self.commit.before()?;
        self.file.append(&stream.to_record())?;
        self.settle().inspect_err(|_| {
            // The definition is in the file, and what is published later would still have it. Only
            // a crash before that can bring it back, as with an insert whose commit failed.
            let withdrawn =
                Record::from_iter([(WITHDRAWN.to_owned(), stream.name.as_str().into())]);
            let _ = self.file.append(&withdrawn);
        })
    }

    /// Make what was appended durable.
    fn settle(&self) -> Result<()> {
        if let Some(system_dir) = self.file.directory() {
            // The first Stream creates the file.
            Directory(system_dir).sync()?;
        }
        self.commit.after()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(data_dir: &std::path::Path) -> StreamStore {
        StreamStore {
            file: JsonlFile::new(data_dir.join("_system").join(STREAMS_FILENAME)),
            commit: Commit::Local,
        }
    }

    fn options(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn define(source: &str, pairs: &[(&str, &str)]) -> Result<StreamDef> {
        StreamDef::from_statement("s", "t", source, "kafka", &options(pairs))
    }

    fn define_rabbitmq(source: &str, pairs: &[(&str, &str)]) -> Result<StreamDef> {
        StreamDef::from_statement("s", "t", source, "rabbitmq", &options(pairs))
    }

    #[test]
    fn a_definition_is_read_back_as_it_was_saved() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("_system")).unwrap();
        let store = store(dir.path());
        assert!(store.list().unwrap().is_empty());
        let first = define("a.b-c_1", &[("brokers", "x:1,y:2"), ("group_id", "g")]).unwrap();
        let second = StreamDef {
            name: "other".into(),
            ..define("events", &[("brokers", "x:1")]).unwrap()
        };
        store.add(&first).unwrap();
        let third = StreamDef {
            name: "rabbit".into(),
            ..define_rabbitmq("café/1", &[("brokers", "x:1,y:2")]).unwrap()
        };
        let fourth = StreamDef {
            engine: StreamEngine::Table(TableOptions { start: 7 }),
            ..StreamDef::from_table("copy", "t", "u")
        };
        store.add(&second).unwrap();
        store.add(&third).unwrap();
        store.add(&fourth).unwrap();
        let fifth = StreamDef {
            name: "queue".into(),
            ..define_sqs(QUEUE, &[]).unwrap()
        };
        store.add(&fifth).unwrap();
        let sixth = StreamDef::from_staging("in", "t", "u", "v").starting_after(9);
        store.add(&sixth).unwrap();
        assert_eq!(
            store.list().unwrap(),
            [first, second, third, fourth, fifth, sixth]
        );
    }

    const QUEUE: &str = "https://sqs.eu-west-1.amazonaws.com/123456789012/clicks";

    fn define_sqs(source: &str, pairs: &[(&str, &str)]) -> Result<StreamDef> {
        StreamDef::from_statement("s", "t", source, "sqs", &options(pairs))
    }

    #[test]
    fn the_region_comes_from_the_queue_url_or_the_option() {
        let region = |url: &str, pairs: &[(&str, &str)]| -> Result<String> {
            match define_sqs(url, pairs)?.engine {
                StreamEngine::Sqs(options) => Ok(options.region),
                engine => panic!("{engine:?}"),
            }
        };
        let account = "123456789012/clicks.fifo";
        for (host, name) in [
            ("sqs.eu-west-1.amazonaws.com", "eu-west-1"),
            ("sqs-fips.us-east-2.amazonaws.com", "us-east-2"),
            ("sqs.cn-north-1.amazonaws.com.cn", "cn-north-1"),
            ("sqs.us-west-2.api.aws", "us-west-2"),
            ("queue.amazonaws.com", "us-east-1"),
            ("eu-west-1.queue.amazonaws.com", "eu-west-1"),
            ("vpce-1-a.sqs.eu-west-1.vpce.amazonaws.com", "eu-west-1"),
        ] {
            let url = format!("https://{host}/{account}");
            assert_eq!(region(&url, &[]).unwrap(), name, "{host}");
            assert_eq!(region(&url, &[("region", name)]).unwrap(), name);
            let error = region(&url, &[("region", "ap-east-1")]).unwrap_err();
            let message = "SQS option region is not the region in the queue URL";
            assert_eq!(error.message, message);
        }
        let local = format!("http://127.0.0.1:9324/{account}");
        assert_eq!(region(&local, &[("region", "x-1")]).unwrap(), "x-1");
        let message = "SQS needs the region option, as the queue URL does not name one";
        assert_eq!(region(&local, &[]).unwrap_err().message, message);
    }

    #[test]
    fn bad_queue_urls_and_sqs_options_are_refused_without_repeating_them() {
        let long = format!("https://a.b/123456789012/{}", "q".repeat(81));
        for url in [
            "clicks",
            "https://sqs.eu-west-1.amazonaws.com",
            "https://sqs.eu-west-1.amazonaws.com/123456789012",
            "https://sqs.eu-west-1.amazonaws.com/123456789012/",
            "https://sqs.eu-west-1.amazonaws.com/123456789012/.fifo",
            "https://sqs.eu-west-1.amazonaws.com/123456789012/a.b",
            "https://sqs.eu-west-1.amazonaws.com/123456789012/a/b",
            "https://sqs.eu-west-1.amazonaws.com/12345/clicks",
            "https://sqs.eu-west-1.amazonaws.com/123456789012/clicks?X-Amz-Signature=hunter2",
            "https://user:hunter2@sqs.eu-west-1.amazonaws.com/123456789012/clicks",
            "https://user@sqs.eu-west-1.amazonaws.com/123456789012/clicks",
            "https://a:0/123456789012/clicks",
            "https:///123456789012/clicks",
            "ftp://a/123456789012/clicks",
            &long,
        ] {
            let error = define_sqs(url, &[("region", "eu-west-1")]).unwrap_err();
            assert_eq!(
                error.message,
                "The source of an SQS Stream must be a queue URL, such as \
                 https://sqs.eu-west-1.amazonaws.com/123456789012/clicks",
                "{url}"
            );
        }
        define_sqs(&long[..long.len() - 1], &[("region", "x-1")]).unwrap();
        for (pairs, message) in [
            (
                &[("secret_access_key", "hunter2")][..],
                "Unknown SQS option 'secret_access_key'",
            ),
            (
                &[("region", "")],
                "SQS option region must be a non-empty text",
            ),
            (
                &[("region", "EU hunter2")],
                "SQS option region must be the name of an AWS region, such as eu-west-1",
            ),
        ] {
            assert_eq!(define_sqs(QUEUE, pairs).unwrap_err().message, message);
        }
    }

    #[test]
    fn a_default_identity_is_new_each_time() {
        let brokers = [("brokers", "x:1")];
        for define in [define, define_rabbitmq] {
            let name = || {
                let stream = define("t", &brokers).unwrap();
                stream.identity().unwrap().name.into_owned()
            };
            let first = name();
            assert!(first.starts_with("pipedb-s-"), "{first}");
            std::thread::sleep(std::time::Duration::from_millis(2));
            assert_ne!(first, name());
        }
    }

    #[test]
    fn a_saved_kafka_definition_still_opens() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("_system")).unwrap();
        // A line as it was written before there was a second engine.
        let line = r#"{"stream":"s","table":"t","source":"a","engine":"kafka","options":{"brokers":"x:1","group_id":"g"}}"#;
        let path = dir.path().join("_system/streams.jsonl");
        std::fs::write(path, format!("{line}\n")).unwrap();
        let expected = define("a", &[("brokers", "x:1"), ("group_id", "g")]).unwrap();
        assert_eq!(store(dir.path()).list().unwrap(), [expected]);
    }

    #[test]
    fn bad_rabbitmq_options_and_names_are_refused() {
        let brokers = ("brokers", "localhost:5552");
        let long = "a".repeat(256);
        let bad_name = "RABBITMQ option consumer_name must be 1 to 255 bytes, \
                        without control characters or outer spaces";
        for (source, pairs, message) in [
            ("t", &[][..], "RABBITMQ needs the brokers option"),
            (
                "t",
                &[brokers, brokers],
                "Duplicate RABBITMQ option brokers",
            ),
            (
                "t",
                &[brokers, ("password", "hunter2")],
                "Unknown RABBITMQ option 'password'",
            ),
            (
                "t",
                &[brokers, ("group_id", "g")],
                "Unknown RABBITMQ option 'group_id'",
            ),
            (
                "t",
                &[brokers, ("consumer_name", "")],
                "RABBITMQ option consumer_name must be a non-empty text",
            ),
            ("t", &[brokers, ("consumer_name", " a")], bad_name),
            ("t", &[brokers, ("consumer_name", &long)], bad_name),
            ("", &[brokers], "Invalid RabbitMQ stream name ''"),
            ("a ", &[brokers], "Invalid RabbitMQ stream name 'a '"),
            ("a\n", &[brokers], "Invalid RabbitMQ stream name 'a\\n'"),
        ] {
            let error = define_rabbitmq(source, pairs).unwrap_err();
            assert_eq!(error.message, message);
        }
        define_rabbitmq(&long, &[brokers]).unwrap_err();
        define_rabbitmq(&long[1..], &[brokers]).unwrap();
    }

    #[test]
    fn rabbitmq_brokers_are_addresses_and_never_hold_a_password() {
        for good in ["a:1", "a.b-c_d:5552, 127.0.0.1:65535", "[::1]:5552"] {
            define_rabbitmq("t", &[("brokers", good)]).unwrap();
        }
        for bad in [
            "a",
            "a:",
            ":1",
            "a:0",
            "a:65536",
            "a:+1",
            "a:1,",
            "::1:5552",
            "[x]:1",
            "guest:hunter2@a:1",
            "rabbitmq-stream://guest:hunter2@a:5552",
        ] {
            let error = define_rabbitmq("t", &[("brokers", bad)]).unwrap_err();
            assert_eq!(
                error.message,
                "RABBITMQ option brokers must be host:port, or several separated by commas",
                "{bad}"
            );
        }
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
            r#"{"stream":"s","table":"t","source":"a","engine":"table","options":{}}"#,
            r#"{"stream":"s","table":"t","source":"a","engine":"staged","options":{"start":1}}"#,
        ] {
            std::fs::write(
                dir.path().join("_system/streams.jsonl"),
                format!("{line}\n"),
            )
            .unwrap();
            let error = store(dir.path()).list().unwrap_err();
            assert_eq!(error.code, crate::error::Code::DataCorrupt);
        }
    }
}
