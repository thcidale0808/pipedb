# Contributing to pipedb

Bug reports, ideas and pull requests are welcome. By taking part you agree to
the [code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities as described
in the [security policy](SECURITY.md).

## Issues

Open an [issue](https://github.com/thcidale0808/pipedb/issues) for a bug or a
feature. For a large change, open one before you write the code.

## Set up

You need Rust 1.91.1 or later. To build librdkafka you also need a C compiler,
`make` and, on macOS, CMake. pipedb runs on Linux and macOS.

```bash
cargo build
```

## Checks

Run these before you open a pull request:

```bash
cargo test --locked
cargo clippy --all-targets -- -D warnings
cargo fmt --check
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

With Docker, you can run the Stream tests against a Kafka and a RabbitMQ
broker and an SQS-compatible server, which `cargo test` skips:

```bash
tests/kafka_check.sh
tests/rabbitmq_check.sh
tests/sqs_check.sh  # never reaches AWS
```

This downloads SeaweedFS, a store that speaks the S3 protocol, and runs the
tests of [storage on S3](README.md#storage-on-s3) against it. It needs neither
Docker nor an AWS account:

```bash
tests/s3_check.sh
```

With Docker, you can also check what `psql` 18 prints against
`tests/fixtures/psql.txt`:

```bash
cargo build --release
tests/psql_check.sh
tests/walkthrough_check.sh  # the README's walkthrough
```

After an intended change to that output, save the new one with
`PSQL_OUTPUT=tests/fixtures/psql.txt tests/psql_check.sh`.

## Test fixtures

`tests/fixtures/` records how pipedb behaves. After an intended change of
behaviour, rewrite it:

```bash
PIPEDB_REWRITE_FIXTURES=1 cargo test
```

Run that until no fixture changes, then run the tests without the variable and
review the diff. A reply added or removed still fails, and has to be edited by
hand. The tests refuse the variable when `CI` is set.

`tests/python_data/` holds data directories written by the Python version
of pipedb. pipedb has to keep opening them, so nothing rewrites that file.

## Benchmark

This compares pipedb with SQLite and DuckDB on synthetic data. It is a package
of its own, which CI does not run. See [bench/README.md](bench/README.md):

```bash
cargo run --release --locked --manifest-path bench/Cargo.toml
```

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
