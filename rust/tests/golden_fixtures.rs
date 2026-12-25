//! The rewrite mode writes the fixtures as `tests/parity/golden.py` does.

mod fixture;

use std::fs;
use std::path::Path;

use fixture::{load, written};

#[test]
fn a_loaded_fixture_is_written_back_as_it_was() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut seen = 0;
    for entry in fs::read_dir(fixtures).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let name = path.file_stem().unwrap().to_str().unwrap();
        let recorded = fs::read_to_string(&path).unwrap();
        assert!(written(&load(name)) == recorded, "{name}");
        seen += 1;
    }
    assert!(seen > 0);
}
