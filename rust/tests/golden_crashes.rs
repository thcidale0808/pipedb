//! Replays what the Python version leaves after an Operation is interrupted, and what it recovers.

mod fixture;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use pipedb::core::database::Database;
use pipedb::core::hooks::Hooks;
use serde_json::Value as Json;

use fixture::storage::{Area, contents, image, restore, run};
use fixture::{assert_same, list, load, text};

/// Once `armed`, crash the `nth` time an Operation reaches `step`.
fn crash_at(step: String, nth: u64, armed: Arc<AtomicBool>) -> Hooks {
    let reached = AtomicU64::new(0);
    Hooks::new(move |at| {
        if armed.load(Ordering::SeqCst)
            && at.name() == step
            && reached.fetch_add(1, Ordering::SeqCst) + 1 == nth
        {
            panic!("simulated crash");
        }
        Ok(())
    })
}

fn assert_files(data_dir: &Path, expected: &Json, context: &str) {
    assert_same(
        &contents(data_dir, &image(data_dir)),
        &contents(data_dir, expected),
        context,
    );
}

#[test]
fn a_crash_leaves_and_recovers_the_recorded_files() {
    let recorded = load("storage_crashes");
    assert!(!list(&recorded).is_empty());
    for case in list(&recorded) {
        let name = text(&case["name"]);

        // The same crash leaves the same files.
        let area = Area::new();
        area.write_files(&case["files"]);
        let data_dir = area.data_dir();
        area.run(list(&case["setup"]));
        let step = text(&case["step"]).to_string();
        let armed = Arc::new(AtomicBool::new(false));
        let crash = crash_at(step, case["nth"].as_u64().unwrap(), armed.clone());
        // Armed after opening, so that only the command's own steps count.
        let db = Database::open_with(&data_dir, crash).unwrap();
        armed.store(true, Ordering::SeqCst);
        let command = area.unmask(&case["command"]);
        let crashed = catch_unwind(AssertUnwindSafe(|| run(&db, &command)));
        assert!(crashed.is_err(), "{name}: no crash");
        drop(db);
        assert_files(
            &data_dir,
            &case["crashed"],
            &format!("{name}: after the crash"),
        );

        // The recorded files of the crash are recovered, and then used.
        let area = Area::new();
        area.write_files(&case["files"]);
        let data_dir = area.data_dir();
        restore(&data_dir, &case["crashed"]);
        area.run(&[]);
        assert_files(&data_dir, &case["recovered"], &format!("{name}: recovered"));
        let replies = area.run(list(&case["retry"]));
        assert_same(&replies, &case["replies"], name);
        assert_files(
            &data_dir,
            &case["after"],
            &format!("{name}: after the retry"),
        );
    }
}
