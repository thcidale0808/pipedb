//! The lock between processes.
//!
//! Its own test binary: a child process holds a copy of every open lock file until it has
//! started, so a test that reopens a directory beside it could find the directory locked.

mod common;

use std::io::{BufRead as _, BufReader};
use std::process::{Command, Stdio};

use common::open;
use pipedb::core::database::Database;
use pipedb::error::Code;

#[test]
fn a_killed_process_leaves_the_directory_unlocked() {
    let dir = tempfile::tempdir().unwrap();
    let mut server = Command::new(env!("CARGO_BIN_EXE_pipedb"))
        .arg("serve")
        .arg(dir.path())
        .args(["--port", "0"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut banner = String::new();
    BufReader::new(server.stdout.take().unwrap())
        .read_line(&mut banner)
        .unwrap();
    assert_eq!(Database::open(dir.path()).err().unwrap().code, Code::Locked);

    server.kill().unwrap();
    server.wait().unwrap();

    open(dir.path());
}
