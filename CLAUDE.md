# pipedb

A Rust crate: the library and the `pipedb` binary. Code lives in `src/`, tests in `tests/`.

## Commands

```bash
cargo build
cargo test --locked
cargo clippy --all-targets -- -D warnings
cargo fmt      # add --check to only check
```

Run `cargo test --locked` and `cargo clippy` before saying a change is done.

`cargo test` also checks `README.md`'s SQL, reference lists and library program (`src/readme_tests.rs`, `tests/readme_library.rs`, with the program in `examples/library.rs`). With Docker, `tests/walkthrough_check.sh` runs the walkthrough's `psql` commands and compares their output; it needs a release build.

With Docker, `tests/kafka_check.sh` runs the Stream tests in `tests/kafka_streams.rs` against a Kafka broker; `cargo test` skips them.

With Docker, `tests/rabbitmq_check.sh` does the same for `tests/rabbitmq_streams.rs` and a RabbitMQ broker, and `tests/sqs_check.sh` for `tests/sqs_streams.rs` and a local SQS-compatible server, with test credentials. They share `tests/stream_harness/`.

`tests/s3_check.sh` runs `tests/s3_storage.rs`, the tests of every Storage Mode, against a local SeaweedFS, which it downloads; `cargo test` skips them. It needs no Docker and never reaches AWS.

With Docker, `tests/psql_check.sh` compares what `psql` 18 prints with `tests/fixtures/psql.txt`; it needs `cargo build --release`.

`tests/fixtures/` records how pipedb behaves. After an intended change in behaviour, rewrite it with `PIPEDB_REWRITE_FIXTURES=1 cargo test` until no fixture changes, run the tests without the variable, and review the diff. A reply added or removed has to be edited by hand. The variable is refused when `CI` is set.

## Commit messages

Use [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<scope>): <summary>

<body: why, not what — optional>

Refs: T3
```

- **type**: `feat`, `fix`, `refactor`, `test`, `docs`, `style`, `perf`, `build`, `ci`, `chore`
- **scope**: the module touched (`errors`, `types`, `jsonl`, `lock`, `encoding`, `system`, `part`, `db`, `create`, `insert`) or the doc (`plan`, `glossary`, `adr`, `claude`). Omit if it spans many.
- **summary**: imperative, lowercase, no trailing period, ≤ 72 chars.
- **footer**: `Refs: <task-id>` for work from the plan (`~/notes/plans/pipedb.md`, kept outside git). Breaking changes use `!` after the scope and a `BREAKING CHANGE:` footer.

Examples: `feat(jsonl): truncate torn tail before appending` · `docs(plan): mark T1, T3, T4 done`

## Review comments (`REVIEW:`)

The human reviews changes in lazygit and leaves feedback as code comments that start with `REVIEW:`:

```python
# REVIEW: this swallows the exception, log it and re-raise
```

The comment uses the file's comment syntax (`#`, `//`, `--`, `<!-- -->`, ...) and sits on its own line directly **above** the line it refers to. Whole-change feedback may also be in a `REVIEW.md` file at the repo (or worktree) root.

When asked to address review comments:

1. Find every comment: `grep -rn "REVIEW:" --exclude-dir=.venv --exclude-dir=.git --exclude=CLAUDE.md .` and read `REVIEW.md` if it exists.
2. Fix each one. The comment applies to the line directly below it and the code around it.
3. Remove each `REVIEW:` comment once it is addressed. Delete `REVIEW.md` once all its items are done.
4. If a comment is unclear or you disagree with it, leave it in place, add a reply on the next line starting with `REPLY:`, and mention it in your summary.
5. Never add `REVIEW:` comments yourself; that prefix is reserved for the human reviewer.
6. In your summary, list each comment and what you changed for it.
