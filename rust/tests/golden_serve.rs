//! Replays `tests/fixtures/serve.json`: why `pipedb serve` cannot start, and what it prints when
//! it does.

mod fixture;

use std::io::{BufRead as _, BufReader};
use std::net::TcpListener;
use std::process::{Child, Command, Stdio};

use fancy_regex::Regex;
use serde_json::{Value as Json, json};

use fixture::{assert_same, load};

fn serve(data: &str, port: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_pipedb"));
    command.args(["serve", data, "--port", port]);
    command
}

/// What a `serve` that stops at once says.
fn refused(case: &str, data: &str, port: &str) -> (Json, String) {
    let output = serve(data, port).output().expect("pipedb runs");
    let message = String::from_utf8(output.stderr).unwrap();
    let message = message.replace(data, "<data>");
    (
        json!({"case": case, "status": output.status.code()}),
        message,
    )
}

/// A running Server, killed when dropped.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn serve_says_why_it_cannot_start() {
    let recorded = load("serve");
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let data = data_dir.to_str().unwrap();

    let taken = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let (mut in_use, message) = refused("port in use", data, &port);
    let errno = Regex::new(r"Errno \d+").unwrap();
    let message = message.replace(&port, "<port>");
    in_use["stderr"] = json!(errno.replace_all(&message, "Errno <n>"));
    assert_same(&in_use, &recorded[1], "a port in use");

    let mut server = Server(
        serve(data, "0")
            .stdout(Stdio::piped())
            .spawn()
            .expect("serve starts"),
    );
    let mut banner = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut banner)
        .unwrap();
    let port = Regex::new(r":\d+ ").unwrap();
    let banner = port.replace(&banner, ":<port> ").replace(data, "<data>");
    let banner = json!({"case": "banner", "stdout": banner});
    assert_same(&banner, &recorded[0], "the banner");

    let (mut locked, message) = refused("locked directory", data, "0");
    // Replacing the port alone would replace every 0 of the message.
    locked["stderr"] = json!(message.replace("port 0", "port <port>"));
    assert_same(&locked, &recorded[2], "a locked directory");
}
