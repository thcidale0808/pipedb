# Contributing to pipedb

Bug reports, ideas and pull requests are welcome. By taking part you agree to
the [code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities as described
in the [security policy](SECURITY.md).

## Issues

Open an [issue](https://github.com/thcidale0808/pipedb/issues) for a bug or a
feature. For a large change, open one before you write the code.

## Set up

You need Rust 1.89 or later, and Python 3.11 or later. pipedb runs on Linux and
macOS.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
cargo build --manifest-path rust/Cargo.toml
```

## Checks

Run these before you open a pull request:

```bash
pytest
ruff check .
ruff format --check .
cargo test --manifest-path rust/Cargo.toml
cargo clippy --manifest-path rust/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path rust/Cargo.toml --check
RUSTDOCFLAGS="-D warnings" cargo doc --manifest-path rust/Cargo.toml --no-deps
```

The Python package is the reference for the Rust crate in `rust/`, so a change
to what one does needs the same change in the other.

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
