//! Conversations with `pipedb serve`, byte for byte: what each client sends, and every reply.

use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use fancy_regex::Regex;
use serde_json::Value as Json;

use super::{list, text};

/// Replace the parts of a message that differ from run to run.
fn mask_measurements(text: &str) -> String {
    static TIME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\d+\.\d+ ms").unwrap());
    static BYTES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"bytes_read=\d+").unwrap());
    let text = TIME.replace_all(text, "<time> ms");
    BYTES.replace_all(&text, "bytes_read=<size>").into_owned()
}

/// A `pipedb serve` process on a free port.
pub struct Server {
    process: Child,
    pub port: u16,
    pub banner: String,
    errors: Arc<Mutex<Vec<u8>>>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    pub fn start(data_dir: &Path, flags: &[&str]) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_pipedb"))
            .arg("serve")
            .arg(data_dir)
            .args(["--port", "0"])
            .args(flags)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("serve starts");
        let errors = Arc::new(Mutex::new(Vec::new()));
        let mut stderr = process.stderr.take().unwrap();
        let written = errors.clone();
        let reader = std::thread::spawn(move || {
            let mut chunk = [0; 4096];
            while let Ok(read @ 1..) = stderr.read(&mut chunk) {
                written.lock().unwrap().extend_from_slice(&chunk[..read]);
            }
        });
        let mut banner = String::new();
        BufReader::new(process.stdout.take().unwrap())
            .read_line(&mut banner)
            .unwrap();
        let port = banner
            .split("127.0.0.1:")
            .nth(1)
            .and_then(|rest| rest.split(' ').next())
            .and_then(|port| port.parse().ok());
        let mut server = Self {
            process,
            port: port.unwrap_or(0),
            banner,
            errors,
            reader: Some(reader),
        };
        if port.is_none() {
            server.process.wait().unwrap();
            panic!("serve did not start: {}", server.errors());
        }
        server
    }

    pub fn errors(&self) -> String {
        String::from_utf8_lossy(&self.errors.lock().unwrap()).into_owned()
    }

    /// Stop the server as Ctrl-C does, and return what it wrote to stderr.
    pub fn interrupt(&mut self) -> String {
        // The shell's own `kill`, as not every system has the program.
        let status = Command::new("sh")
            .args(["-c", &format!("kill -INT {}", self.process.id())])
            .status()
            .unwrap();
        assert!(status.success());
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.process.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "serve did not stop");
            std::thread::sleep(Duration::from_millis(10));
        }
        self.reader.take().unwrap().join().unwrap();
        self.errors()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// The fixtures hold bytes as strings with one character for each.
fn bytes(text: &str) -> Vec<u8> {
    text.chars()
        .map(|c| u8::try_from(u32::from(c)).expect("a byte"))
        .collect()
}

fn latin1(bytes: &[u8]) -> String {
    bytes.iter().map(|&byte| char::from(byte)).collect()
}

struct Masks(Vec<String>);

impl Masks {
    fn new(data_dir: &Path) -> Self {
        // Also as the Server may spell it, where the temporary directory is a link.
        let mut paths = vec![data_dir.canonicalize().unwrap(), data_dir.to_path_buf()];
        paths.dedup();
        Self(
            paths
                .iter()
                .map(|path| latin1(path.as_os_str().as_encoded_bytes()))
                .collect(),
        )
    }

    fn text(&self, text: &str) -> String {
        let mut text = text.to_string();
        for path in &self.0 {
            text = text.replace(path, "<data>");
        }
        mask_measurements(&text)
    }

    /// Mask the values of a `DataRow` and the fields of an `ErrorResponse`, and fix the lengths.
    fn frame(&self, frame: &[u8]) -> Vec<u8> {
        let mut body = &frame[5..];
        let mut take = |count: usize| {
            let (taken, rest) = body.split_at(count);
            body = rest;
            taken
        };
        let mut masked = Vec::new();
        match frame[0] {
            b'D' => {
                let count = take(2);
                masked.extend_from_slice(count);
                for _ in 0..u16::from_be_bytes(count.try_into().unwrap()) {
                    let length = i32::from_be_bytes(take(4).try_into().unwrap());
                    let Ok(length) = usize::try_from(length) else {
                        masked.extend_from_slice(&(-1i32).to_be_bytes());
                        continue;
                    };
                    let value = bytes(&self.text(&latin1(take(length))));
                    masked.extend_from_slice(&u32::try_from(value.len()).unwrap().to_be_bytes());
                    masked.extend(value);
                }
            }
            b'E' => {
                for field in frame[5..].split_inclusive(|&byte| byte == 0) {
                    let mut field = self.text(&latin1(field));
                    // What the regular expression library says about a bad `\d` pattern is its own.
                    if let Some(at) = field.find(" is not valid: ") {
                        field.truncate(at);
                        field.push_str(" is not valid\0");
                    }
                    masked.extend(bytes(&field));
                }
            }
            _ => return frame.to_vec(),
        }
        let mut framed = vec![frame[0]];
        framed.extend_from_slice(&u32::try_from(masked.len() + 4).unwrap().to_be_bytes());
        framed.extend(masked);
        framed
    }
}

fn read(socket: &mut TcpStream, count: usize) -> Vec<u8> {
    let mut data = vec![0; count];
    socket.read_exact(&mut data).expect("a reply");
    data
}

/// Play the recorded events against the server, checking every reply.
pub fn replay(
    events: &Json,
    name: &str,
    server: &mut Server,
    data_dir: &Path,
    finish: impl FnOnce(&mut Server),
) {
    let events = list(events);
    assert!(!events.is_empty(), "{name}");
    let masks = Masks::new(data_dir);
    let mut clients = Vec::new();
    let mut finish = Some(finish);
    for (index, event) in events.iter().enumerate() {
        let kind = text(&event[0]);
        if kind == "truncate" {
            std::fs::write(data_dir.join(text(&event[1])), b"").unwrap();
            continue;
        }
        if kind == "interrupt" {
            finish.take().expect("one interrupt")(server);
            continue;
        }
        if kind == "await" {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !server.errors().contains(text(&event[1])) {
                assert!(Instant::now() < deadline, "no {} in the log", event[1]);
                std::thread::sleep(Duration::from_millis(10));
            }
            continue;
        }
        let number = usize::try_from(event[1].as_u64().unwrap()).unwrap();
        if kind == "connect" {
            let socket = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            assert_eq!(number, clients.len());
            clients.push(Some(socket));
            continue;
        }
        if kind == "close" {
            clients[number] = None;
            continue;
        }
        let socket: &mut TcpStream = clients[number].as_mut().unwrap();
        match kind {
            "send" => socket.write_all(&bytes(text(&event[2]))).unwrap(),
            "receive" => {
                let expected = bytes(text(&event[2]));
                let actual = if expected.len() == 1 {
                    read(socket, 1)
                } else {
                    let mut frame = read(socket, 5);
                    let length = u32::from_be_bytes(frame[1..].try_into().unwrap());
                    frame.extend(read(socket, usize::try_from(length).unwrap() - 4));
                    masks.frame(&frame)
                };
                assert_eq!(
                    latin1(&actual),
                    latin1(&expected),
                    "event {index} of {name}"
                );
            }
            "closed" => {
                let mut rest = Vec::new();
                socket.read_to_end(&mut rest).expect("the end");
                assert!(rest.is_empty(), "event {index} of {name}: {rest:?}");
                clients[number] = None;
            }
            kind => panic!("unknown event {kind}"),
        }
    }
}
