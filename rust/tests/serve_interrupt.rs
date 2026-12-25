//! Ctrl-C on `pipedb serve`: it disconnects its clients and exits successfully.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// A running Server, killed when dropped.
struct Serving(Child);

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn ctrl_c_disconnects_the_clients_and_exits_successfully() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Serving(
        Command::new(env!("CARGO_BIN_EXE_pipedb"))
            .args(["serve", "data", "--port", "0"])
            .current_dir(dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    // Kept open until the Server has exited.
    let mut stdout = BufReader::new(server.0.stdout.take().unwrap());
    let mut banner = String::new();
    stdout.read_line(&mut banner).unwrap();
    let address = banner
        .strip_prefix("Serving data on ")
        .and_then(|rest| rest.strip_suffix(" (Ctrl-C stops)\n"))
        .unwrap_or_else(|| panic!("{banner:?}"));

    let mut client = TcpStream::connect(address).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let parameters = b"user\0pipedb\0\0";
    let mut startup = (8 + parameters.len() as u32).to_be_bytes().to_vec();
    startup.extend(196_608_u32.to_be_bytes());
    startup.extend(parameters);
    client.write_all(&startup).unwrap();
    let mut reply = Vec::new();
    while !reply.ends_with(b"Z\0\0\0\x05I") {
        let mut chunk = [0; 1024];
        let read = client.read(&mut chunk).unwrap();
        assert!(read > 0, "closed during startup: {reply:?}");
        reply.extend(&chunk[..read]);
    }

    // The shell's own `kill`, as minimal Linux images have no such program.
    let interrupt = Command::new("sh")
        .args(["-c", &format!("kill -INT {}", server.0.id())])
        .status()
        .unwrap();
    assert!(interrupt.success());

    client.read_to_end(&mut Vec::new()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the Server did not exit");
        thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success(), "{status}");
    let mut errors = String::new();
    server
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut errors)
        .unwrap();
    assert_eq!(errors, "");
}
