//! `serve` and `demo`, and their command lines. Help and usage errors are worded as Python's
//! `argparse` words them.

use std::ffi::{OsStr, OsString};
use std::io::Write as _;
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::os::unix::fs::DirBuilderExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use pipedb::core::database::Database;
use pipedb::core::python::PyRepr;
use pipedb::error::{Code, Error, Result};
use pipedb::ingest::{IngestConfig, IngestServer};
use pipedb::merge::MergeRunner;
use pipedb::pg::server::{DEFAULT_PORT, Limits, Log, Server, ShutdownHandle, os_error_message};
use pipedb::stream::runner::StreamRunner;
use pipedb::types::Value;

const USAGE: &str = "usage: pipedb [-h] {serve,demo} ...";
const SERVE_USAGE: &str =
    "usage: pipedb serve [-h] [--port PORT] [--log-queries] [--ingest FILE] DATA_DIR";
const DEMO_USAGE: &str = "usage: pipedb demo [-h]";

const SERVE_HELP: &str = "
positional arguments:
  DATA_DIR

options:
  -h, --help     show this help message and exit
  --port PORT    default: 5432; 0 picks a free port
  --log-queries  log the SQL that clients send to stderr
  --ingest FILE  accept records over HTTP as this JSON file configures
";

const HELP: &str = "
positional arguments:
  {serve,demo}
    serve       serve a Database to Postgres clients
    demo        run a short demo in a temporary directory

options:
  -h, --help    show this help message and exit
";

const DEMO_HELP: &str = "
options:
  -h, --help  show this help message and exit
";

pub fn run(args: &[OsString]) -> Result<()> {
    let args: Vec<Arg> = args.iter().map(Arg::new).collect();
    match CommandLine::parse(&args) {
        Ok(Command::Serve {
            data_dir,
            port,
            log_queries,
            ingest,
        }) => serve(&data_dir, port, log_queries, ingest.as_deref()),
        Ok(Command::Demo) => demo(),
        Ok(Command::Help(usage, help)) => {
            print!("{usage}\n{help}");
            Ok(())
        }
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    }
}

#[derive(Debug, PartialEq)]
enum Command {
    Serve {
        data_dir: PathBuf,
        port: u16,
        log_queries: bool,
        ingest: Option<PathBuf>,
    },
    Demo,
    Help(&'static str, &'static str),
}

#[derive(Debug, PartialEq)]
struct UsageError {
    usage: &'static str,
    message: String,
}

impl std::fmt::Display for UsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // "usage: pipedb serve [-h] ..." names the program that reports the error.
        let program = self
            .usage
            .trim_start_matches("usage: ")
            .split(" [")
            .next()
            .unwrap_or("");
        write!(f, "{}\n{program}: error: {}", self.usage, self.message)
    }
}

/// One argument: its text for matching, and its bytes for a path.
struct Arg {
    text: String,
    raw: OsString,
}

impl Arg {
    fn new(raw: &OsString) -> Self {
        Self {
            text: raw.to_string_lossy().into_owned(),
            raw: raw.clone(),
        }
    }
}

/// The command line, without the program's name.
struct CommandLine<'a> {
    rest: std::iter::Peekable<std::slice::Iter<'a, Arg>>,
    usage: &'static str,
    data_dir: Option<PathBuf>,
    port: u16,
    log_queries: bool,
    ingest: Option<PathBuf>,
    unrecognized: Vec<&'a str>,
}

impl<'a> CommandLine<'a> {
    fn parse(args: &'a [Arg]) -> std::result::Result<Command, UsageError> {
        let mut line = Self {
            rest: args.iter().peekable(),
            usage: USAGE,
            data_dir: None,
            port: DEFAULT_PORT,
            log_queries: false,
            ingest: None,
            unrecognized: Vec::new(),
        };
        // Options may come before the command.
        let command = loop {
            match line.rest.next() {
                None => return Err(line.error("the following arguments are required: command")),
                Some(arg) if Self::is_option(&arg.text) => {
                    if line.option(arg, false)? {
                        return Ok(Command::Help(USAGE, HELP));
                    }
                }
                Some(command) => break command,
            }
        };
        let serve = match command.text.as_str() {
            "serve" => true,
            "demo" => false,
            other => {
                return Err(line.error(format!(
                    "argument command: invalid choice: {} (choose from 'serve', 'demo')",
                    PyRepr(other)
                )));
            }
        };
        line.usage = if serve { SERVE_USAGE } else { DEMO_USAGE };
        let help = if serve { SERVE_HELP } else { DEMO_HELP };
        let mut options_ended = false;
        while let Some(arg) = line.rest.next() {
            if !options_ended && arg.text == "--" {
                options_ended = true;
            } else if !options_ended && Self::is_option(&arg.text) {
                if line.option(arg, serve)? {
                    return Ok(Command::Help(line.usage, help));
                }
            } else if serve && line.data_dir.is_none() {
                line.data_dir = Some(Self::path(&arg.raw));
            } else {
                line.unrecognized.push(&arg.text);
            }
        }
        if serve && line.data_dir.is_none() {
            return Err(line.error("the following arguments are required: DATA_DIR"));
        }
        if !line.unrecognized.is_empty() {
            let message = format!("unrecognized arguments: {}", line.unrecognized.join(" "));
            return Err(UsageError {
                usage: USAGE,
                message,
            });
        }
        Ok(match line.data_dir {
            Some(data_dir) => Command::Serve {
                data_dir,
                port: line.port,
                log_queries: line.log_queries,
                ingest: line.ingest,
            },
            None => Command::Demo,
        })
    }

    fn error(&self, message: impl Into<String>) -> UsageError {
        UsageError {
            usage: self.usage,
            message: message.into(),
        }
    }

    /// True for an argument that names an option; `-1` and `-` are values.
    fn is_option(arg: &str) -> bool {
        let Some(rest) = arg.strip_prefix('-') else {
            return false;
        };
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        let number = match rest.split_once('.') {
            Some((whole, part)) => digits(whole) && !part.is_empty() && digits(part),
            None => digits(rest),
        };
        !rest.is_empty() && !number
    }

    /// Read one option; return true if it asks for help. Long options may be abbreviated.
    fn option(&mut self, arg: &'a Arg, serve: bool) -> std::result::Result<bool, UsageError> {
        let text = arg.text.as_str();
        let (name, explicit) = if let Some(rest) = text.strip_prefix("-h") {
            ("--help", (!rest.is_empty()).then_some(rest))
        } else {
            let (given, explicit) = match text.split_once('=') {
                Some((given, value)) => (given, Some(value)),
                None => (text, None),
            };
            let options: &[&str] = if serve {
                &["--help", "--port", "--log-queries", "--ingest"]
            } else {
                &["--help"]
            };
            let found = options
                .iter()
                .find(|o| given.starts_with("--") && o.starts_with(given));
            match found {
                Some(&name) => (name, explicit),
                None => {
                    self.unrecognized.push(text);
                    return Ok(false);
                }
            }
        };
        if name == "--port" {
            let value = match explicit {
                Some(value) => value,
                None => self
                    .rest
                    .next_if(|next| !Self::is_option(&next.text))
                    .map(|next| next.text.as_str())
                    .ok_or_else(|| self.error("argument --port: expected one argument"))?,
            };
            self.port = self.parse_port(value)?;
            return Ok(false);
        }
        if name == "--ingest" {
            let file = match explicit {
                Some(_) => {
                    // The bytes after the `=`, as a path need not be UTF-8.
                    let bytes = arg.raw.as_bytes();
                    let at = bytes.iter().position(|&byte| byte == b'=');
                    OsStr::from_bytes(&bytes[at.map_or(bytes.len(), |at| at + 1)..])
                }
                None => self
                    .rest
                    .next_if(|next| !Self::is_option(&next.text))
                    .map(|next| next.raw.as_os_str())
                    .ok_or_else(|| self.error("argument --ingest: expected one argument"))?,
            };
            self.ingest = Some(Self::path(file));
            return Ok(false);
        }
        if let Some(value) = explicit {
            let name = if name == "--help" { "-h/--help" } else { name };
            let message = format!(
                "argument {name}: ignored explicit argument {}",
                PyRepr(value)
            );
            return Err(self.error(message));
        }
        self.log_queries |= name == "--log-queries";
        Ok(name == "--help")
    }

    /// Read a port as Python's `int()` would.
    fn parse_port(&self, text: &str) -> std::result::Result<u16, UsageError> {
        let trimmed = text.trim();
        let (negative, digits) = match trimmed.as_bytes().first() {
            Some(b'-') => (true, &trimmed[1..]),
            Some(b'+') => (false, &trimmed[1..]),
            _ => (false, trimmed),
        };
        let valid = digits
            .split('_')
            .all(|group| !group.is_empty() && group.bytes().all(|b| b.is_ascii_digit()));
        if !valid {
            let message = format!("argument --port: invalid _port value: {}", PyRepr(text));
            return Err(self.error(message));
        }
        let digits = digits.replace('_', "");
        let number = match digits.trim_start_matches('0') {
            "" => "0".to_owned(),
            rest if negative => format!("-{rest}"),
            rest => rest.to_owned(),
        };
        number.parse().map_err(|_| {
            self.error(format!(
                "argument --port: {number} is not between 0 and 65535"
            ))
        })
    }

    /// The path as Python's `Path` writes it: no `.` parts or repeated or trailing slashes.
    fn path(raw: &OsStr) -> PathBuf {
        let bytes = raw.as_bytes();
        let slashes = bytes.iter().take_while(|&&byte| byte == b'/').count();
        let root: &[u8] = match slashes {
            0 => b"",
            2 => b"//",
            _ => b"/",
        };
        let parts: Vec<&[u8]> = bytes
            .split(|&byte| byte == b'/')
            .filter(|part| !part.is_empty() && *part != b".")
            .collect();
        let mut path = root.to_vec();
        path.extend(parts.join(&b'/'));
        if path.is_empty() {
            ".".into()
        } else {
            OsString::from_vec(path).into()
        }
    }
}

/// Ctrl-C stops the server; a second one stops waiting for its connections.
#[derive(Clone, Default)]
struct Interrupt {
    // Whether Ctrl-C was pressed, and the server to stop.
    state: Arc<Mutex<(bool, Option<ShutdownHandle>)>>,
}

impl Interrupt {
    fn install() -> Self {
        let interrupt = Self::default();
        let handler = interrupt.clone();
        // Only fails if a handler is already set, and then Ctrl-C keeps doing what it did.
        let _ = ctrlc::set_handler(move || handler.press());
        interrupt
    }

    fn press(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.0 {
            std::process::exit(0);
        }
        state.0 = true;
        if let Some(server) = &state.1 {
            server.shutdown();
        }
    }

    fn stops(&self, server: ShutdownHandle) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.0 {
            server.shutdown();
        }
        state.1 = Some(server);
    }
}

/// Serve the Database in `data_dir` until interrupted.
fn serve(data_dir: &Path, port: u16, log_queries: bool, ingest: Option<&Path>) -> Result<()> {
    let interrupt = Interrupt::install();
    let fail = |reason: String| -> ! {
        eprintln!(
            "Cannot serve {} on port {port}: {reason}",
            data_dir.display()
        );
        std::process::exit(1);
    };
    // Before the data directory is made, as a mistake in the file is easily fixed.
    let ingest = match ingest.map(IngestConfig::load).transpose() {
        Ok(ingest) => ingest,
        Err(error) => fail(error.to_string()),
    };
    let db = match Database::open(data_dir) {
        Ok(db) => Arc::new(db),
        // Python shows an operating system error without a code.
        Err(error) if error.code == Code::Internal => fail(error.message),
        Err(error) => fail(error.to_string()),
    };
    let log = Log::stderr(log_queries);
    let mut server = match Server::bind(db.clone(), port, Limits::default(), log) {
        Ok(server) => server,
        Err(error) => fail(os_error_message(&error)),
    };
    let paused = ingest.as_ref().is_some_and(|config| config.paused);
    // Before the Streams start, so that a pause holds from the first record.
    let api = match ingest
        .map(|config| IngestServer::start(db.clone(), config, Log::stderr(log_queries)))
        .transpose()
    {
        Ok(api) => api,
        Err(error) => fail(error.to_string()),
    };
    let start_streams = if paused {
        StreamRunner::start_without_staged
    } else {
        StreamRunner::start
    };
    let streams = match start_streams(db.clone(), Log::stderr(log_queries)) {
        Ok(streams) => streams,
        Err(error) => fail(error.to_string()),
    };
    let merges = match MergeRunner::start(db.clone(), Log::stderr(log_queries)) {
        Ok(merges) => merges,
        Err(error) => fail(error.to_string()),
    };
    interrupt.stops(server.shutdown_handle());
    let mut banner = format!(
        "Serving {} on {} (Ctrl-C stops)\n",
        data_dir.display(),
        server.address()
    );
    if let Some(api) = &api {
        let delivery = if paused { " (delivery is paused)" } else { "" };
        banner += &format!("Accepting records on http://{}{delivery}\n", api.address());
    }
    let mut stdout = std::io::stdout();
    let announced = stdout
        .write_all(banner.as_bytes())
        .and_then(|()| stdout.flush());
    if let Err(error) = announced {
        fail(os_error_message(&error));
    }
    server.serve_forever();
    server.close();
    if let Some(api) = api {
        api.shutdown();
    }
    streams.shutdown();
    merges.shutdown();
    db.close();
    Ok(())
}

/// A directory only this user can read, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn create() -> Result<Self> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|error| Error::new(Code::Internal, error.to_string()))?
            .as_nanos();
        let name = format!("pipedb-demo-{}-{nanos}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Run a short demo and print the resulting System Tables.
fn demo() -> Result<()> {
    let directory = TempDir::create()?;
    let data_dir = directory.0.join("data");
    let csv_path = directory.0.join("events.csv");
    std::fs::write(
        &csv_path,
        "ts,user,score\n4,ada,4.5\n5,bob,3.0\n6,cam,1.5\n7,ada,2.0\n8,bob,5.0\n",
    )?;

    let db = Database::open(&data_dir)?;
    let columns = [("ts", "int"), ("user", "str"), ("score", "float")];
    let names = columns.map(|(name, _)| name.to_owned());
    let columns = columns.map(|(name, column_type)| (name.to_owned(), column_type.to_owned()));
    let create_id = db.create_table("events", &columns, &["ts".to_owned()])?;
    let rows = [(3, "ada", 2.5), (1, "bob", 1.0), (2, "cam", 3.5)].map(|(ts, user, score)| {
        vec![
            Value::Int(ts),
            Value::Str(user.to_owned()),
            Value::Float(score),
        ]
    });
    let statement_id = db.insert_from_statement("events", &names, &rows)?;
    let csv_ids = db.insert_from_file("events", &csv_path, 2)?;
    db.close();

    println!("Create Table op_id: {create_id}");
    println!("Statement insert op_id: {statement_id}");
    println!("CSV insert op_ids: {csv_ids:?}");
    for filename in ["catalog.jsonl", "log.jsonl", "parts.jsonl", "recovery.json"] {
        println!("== {filename} ==");
        let contents = std::fs::read_to_string(data_dir.join("_system").join(filename))?;
        println!("{}", contents.trim_end_matches('\n'));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> std::result::Result<Command, String> {
        let args: Vec<Arg> = line.split(' ').map(|text| Arg::new(&text.into())).collect();
        CommandLine::parse(&args).map_err(|error| error.to_string())
    }

    fn served(data_dir: &str, port: u16, log_queries: bool) -> Command {
        Command::Serve {
            data_dir: data_dir.into(),
            port,
            log_queries,
            ingest: None,
        }
    }

    #[test]
    fn serve_flags() {
        assert_eq!(parse("serve d"), Ok(served("d", 5432, false)));
        assert_eq!(parse("serve ./a//b/ --port 0"), Ok(served("a/b", 0, false)));
        assert_eq!(
            parse("serve --log-queries --port=6_000 d"),
            Ok(served("d", 6000, true))
        );
        assert_eq!(
            parse("serve --po +7 --log d --port 8"),
            Ok(served("d", 8, true))
        );
        for line in ["serve d --ingest i/f.json", "serve --ing=./i//f.json d"] {
            let Ok(Command::Serve { ingest, .. }) = parse(line) else {
                panic!("{line}");
            };
            assert_eq!(ingest, Some("i/f.json".into()), "{line}");
        }
        assert_eq!(parse("serve -- -d"), Ok(served("-d", 5432, false)));
        assert_eq!(parse("serve -5"), Ok(served("-5", 5432, false)));
        assert_eq!(parse("demo"), Ok(Command::Demo));
        assert_eq!(
            parse("serve d --help"),
            Ok(Command::Help(SERVE_USAGE, SERVE_HELP))
        );
        assert_eq!(parse("demo -h"), Ok(Command::Help(DEMO_USAGE, DEMO_HELP)));
        assert_eq!(parse("--he serve"), Ok(Command::Help(USAGE, HELP)));
    }

    #[test]
    fn bad_command_lines_say_what_argparse_says() {
        let serve = |message: &str| Err(format!("{SERVE_USAGE}\npipedb serve: error: {message}"));
        let top = |message: &str| Err(format!("{USAGE}\npipedb: error: {message}"));
        let required = "the following arguments are required: DATA_DIR";
        assert_eq!(parse("serve"), serve(required));
        assert_eq!(parse("serve --zz"), serve(required));
        for port in ["70000", "-1"] {
            let message = format!("argument --port: {port} is not between 0 and 65535");
            assert_eq!(parse(&format!("serve d --port {port}")), serve(&message));
        }
        let invalid = "argument --port: invalid _port value: '1__0'";
        assert_eq!(parse("serve d --port 1__0"), serve(invalid));
        let expected = "argument --port: expected one argument";
        assert_eq!(parse("serve d --port"), serve(expected));
        assert_eq!(parse("serve d --port --log-queries"), serve(expected));
        let expected = "argument --ingest: expected one argument";
        assert_eq!(parse("serve d --ingest"), serve(expected));
        let ignored = "argument --log-queries: ignored explicit argument '1'";
        assert_eq!(parse("serve d --log-queries=1"), serve(ignored));
        assert_eq!(parse("serve d e -x"), top("unrecognized arguments: e -x"));
        assert_eq!(parse("demo x"), top("unrecognized arguments: x"));
        assert_eq!(parse("--zz demo"), top("unrecognized arguments: --zz"));
        assert_eq!(
            parse("--zz"),
            top("the following arguments are required: command")
        );
        let choice = "argument command: invalid choice: 'bogus' (choose from 'serve', 'demo')";
        assert_eq!(parse("bogus"), top(choice));
        assert_eq!(
            CommandLine::parse(&[]).map_err(|e| e.to_string()),
            top("the following arguments are required: command")
        );
    }

    #[test]
    fn a_path_keeps_bytes_that_are_not_utf8() {
        let raw = OsString::from_vec(b"caf\xe9//./dir/".to_vec());
        let args = [
            Arg::new(&"serve".into()),
            Arg {
                text: "x".into(),
                raw,
            },
        ];
        let Ok(Command::Serve { data_dir, .. }) = CommandLine::parse(&args) else {
            panic!("not a serve command");
        };
        assert_eq!(data_dir.as_os_str().as_bytes(), b"caf\xe9/dir");
    }
}
