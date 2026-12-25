//! Replays how the Python version reports damaged files and unusable paths.

mod fixture;

use std::fs;

use pipedb::core::database::Database;
use serde_json::json;

use fixture::storage::{Area, reply, restore, run, unhex};
use fixture::{assert_same, list, load, text};

#[test]
fn damage_is_reported_as_recorded() {
    let recorded = load("storage_corruption");
    let base = &recorded["base"];
    let commands = list(&recorded["commands"]);
    assert!(!list(&recorded["cases"]).is_empty());
    for case in list(&recorded["cases"]) {
        let area = Area::new();
        restore(&area.data_dir(), base);
        restore(&area.data_dir(), &case["changes"]);
        assert_same(&area.run(commands), &case["replies"], text(&case["name"]));
    }

    let column_path = text(&recorded["column_path"]);
    for column in ["ts", "user", "score", "ok"] {
        let area = Area::new();
        restore(&area.data_dir(), base);
        let path = area
            .data_dir()
            .join(column_path)
            .join(format!("{column}.col"));
        let db = Database::open(&area.data_dir()).unwrap();
        let cases = list(&recorded["columns"][column]);
        assert!(!cases.is_empty());
        for (index, case) in cases.iter().enumerate() {
            fs::write(&path, unhex(text(&case["data"]))).unwrap();
            let actual = area.mask(&reply(run(&db, &json!({"op": "scan", "table": "events"}))));
            let context = format!("damaged {column}.col, case {index}");
            assert_same(&actual, &case["reply"], &context);
        }
    }
}

#[test]
fn unusable_paths_are_reported_as_recorded() {
    let recorded = load("storage_paths");
    let area = Area::new();
    let root = area.0.path();
    fs::write(root.join("file"), "").unwrap();
    fs::create_dir(root.join("blocked")).unwrap();
    fs::write(root.join("blocked/_system"), "").unwrap();
    assert!(!list(&recorded).is_empty());
    for case in list(&recorded) {
        let name = text(&case["path"]);
        assert_same(&area.run_at(&root.join(name), &[]), &case["replies"], name);
    }
}
