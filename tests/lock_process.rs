//! The lock between processes.
//!
//! Its own test binary: a child process holds a copy of every open lock file until it has
//! started, so a test that reopens a directory beside it could find the directory locked.

mod common;

use std::io::{BufRead as _, BufReader};
use std::process::{Child, Command, Stdio};

use common::open;
use pipedb::core::database::Database;
use pipedb::error::Code;

/// Kills the process when the test ends, also by a failed assertion.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        // Either fails only once the process is gone.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn a_killed_process_leaves_the_directory_unlocked() {
    let dir = tempfile::tempdir().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_pipedb"))
        .arg("serve")
        .arg(dir.path())
        .args(["--port", "0"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut server = KillOnDrop(child);
    let mut banner = String::new();
    BufReader::new(server.0.stdout.take().unwrap())
        .read_line(&mut banner)
        .unwrap();
    assert!(!banner.is_empty(), "serve did not start");
    assert_eq!(Database::open(dir.path()).err().unwrap().code, Code::Locked);

    drop(server);

    open(dir.path());
}
