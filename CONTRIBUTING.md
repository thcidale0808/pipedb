# Contributing to pipedb

Bug reports, ideas and pull requests are welcome. By taking part you agree to
the [code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities as described
in the [security policy](SECURITY.md).

## Issues

Open an [issue](https://github.com/thcidale0808/pipedb/issues) for a bug or a
feature. For a large change, open one before you write the code.

## Set up

You need Rust 1.89 or later. pipedb runs on Linux and macOS.

```bash
cargo build --manifest-path rust/Cargo.toml
```

## Checks

Run these before you open a pull request:

```bash
cargo test --locked --manifest-path rust/Cargo.toml
cargo clippy --manifest-path rust/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path rust/Cargo.toml --check
RUSTDOCFLAGS="-D warnings" cargo doc --manifest-path rust/Cargo.toml --no-deps
```

With Docker, you can also check what `psql` 18 prints against
`rust/tests/fixtures/psql.txt`:

```bash
cargo build --release --manifest-path rust/Cargo.toml
rust/tests/psql_check.sh
rust/tests/walkthrough_check.sh  # the README's walkthrough
```

After an intended change to that output, save the new one with
`PSQL_OUTPUT=rust/tests/fixtures/psql.txt rust/tests/psql_check.sh`.

## Test fixtures

`rust/tests/fixtures/` records how pipedb behaves. After an intended change of
behaviour, rewrite it:

```bash
PIPEDB_REWRITE_FIXTURES=1 cargo test --manifest-path rust/Cargo.toml
```

Run that until no fixture changes, then run the tests without the variable and
review the diff. A reply added or removed still fails, and has to be edited by
hand. The tests refuse the variable when `CI` is set.

`rust/tests/python_data/` holds data directories written by the Python version
of pipedb. pipedb has to keep opening them, so nothing rewrites that file.

## Pull requests

- Keep one change to a pull request, with tests for what it changes.
- Add a line to [CHANGELOG.md](CHANGELOG.md) if users will notice the change.
- Use [Conventional Commits](https://www.conventionalcommits.org/), such as
  `fix(jsonl): truncate torn tail before appending`. Mark a breaking change
  with `!` and a `BREAKING CHANGE:` footer.
- Use the words of the [glossary](GLOSSARY.md). Design decisions are recorded
  in [docs/adr](docs/adr).

## License

Unless you state otherwise, any contribution you submit for inclusion in
pipedb, as defined in the Apache-2.0 license, is licensed under both
[MIT](LICENSE-MIT) and [Apache-2.0](LICENSE-APACHE), without any additional
terms or conditions.
