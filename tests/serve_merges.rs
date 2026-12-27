//! `pipedb serve` merges small Parts on its own.

mod common;

use std::io::{BufRead as _, BufReader};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use pipedb::types::Row;

#[test]
fn serve_merges_the_parts_it_finds() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path());
    create(&db, "events", &[("id", "int")], &["id"]);
    for id in (0..8).rev() {
        insert(&db, "events", &["id"], &[vec![int(id)]]);
    }
    db.close();

    let mut server = Command::new(env!("CARGO_BIN_EXE_pipedb"))
        .args(["serve", dir.path().to_str().unwrap(), "--port", "0"])
        .stdout(Stdio::piped())
        .spawn()
        .expect("serve starts");
    let mut banner = String::new();
    BufReader::new(server.stdout.take().unwrap())
        .read_line(&mut banner)
        .unwrap();

    // The Server holds the data directory, so watch its Operation Log.
    let deadline = Instant::now() + Duration::from_secs(20);
    let committed = || {
        let log = records(dir.path(), "log.jsonl");
        let merge = log.iter().find(|record| record["operation"] == "merge");
        merge.is_some_and(|merge| {
            log.iter()
                .any(|r| r["op_id"] == merge["op_id"] && r["status"] == "committed")
        })
    };
    while !committed() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    let merged = committed();
    server.kill().unwrap();
    server.wait().unwrap();

    assert!(merged, "the Server did not merge");
    let db = open(dir.path());
    let ids: Vec<Row> = (0..8).map(|id| vec![int(id)]).collect();
    assert_eq!(rows(&db, "events"), ids);
}
