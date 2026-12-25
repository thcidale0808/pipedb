//! The README's library program is the one in `examples/library.rs`, and prints what the README
//! shows. `cargo test` builds the example before it runs this.

use std::path::Path;
use std::process::Command;

const README: &str = include_str!("../../README.md");
const PROGRAM: &str = include_str!("../examples/library.rs");

/// The content of the first block in `language` after `marker`.
fn block(marker: &str, language: &str) -> &'static str {
    let (_, rest) = README.split_once(marker).expect("the marker");
    let (_, rest) = rest
        .split_once(&format!("\n```{language}\n"))
        .expect("a block");
    let (content, _) = rest.split_once("```\n").expect("the end of the block");
    content
}

#[test]
fn the_readme_library_program_is_the_example() {
    assert_eq!(block("\n## Library\n", "rust"), PROGRAM);
}

#[test]
fn the_readme_library_program_prints_what_the_readme_shows() {
    // Cargo puts examples in a folder beside the binaries.
    let program = Path::new(env!("CARGO_BIN_EXE_pipedb")).with_file_name("examples");
    let program = program.join("library");
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(program)
        .current_dir(dir.path())
        .output()
        .expect("the built example");

    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        block("`cargo run` prints:", "text")
    );
}
