# pipedb benchmark

Compares pipedb, SQLite and DuckDB on synthetic data of the kind a coding
agent's workbench records: events, tool calls and token usage. Run it from the
root of the repository:

```bash
cargo run --release --locked --manifest-path bench/Cargo.toml
```

It takes about a minute, but the first build also compiles SQLite and DuckDB
from source, which can take ten minutes or more. You need what
[pipedb needs](../CONTRIBUTING.md#set-up) and a C++ compiler.

This is a package of its own, with its own lockfile, so pipedb gains no
dependencies. CI neither builds nor runs it, and no timing fails a check.

## Options

Put them after `--`, as in `... --manifest-path bench/Cargo.toml -- --rows 100000`.

| Option | Default | |
| --- | --- | --- |
| `--seed` | 42 | The same seed and number of rows give the same data, on any machine. |
| `--rows` | 1000000 | Rows in each of the three tables. |

The report names the seed, the SHA-256 of each table, the commit, the versions
and the settings that each engine ran with. Compare timings only between runs
with the same hashes on the same machine.

## What it does

All engines run in this one process, each with a new database in a temporary
directory, which is removed at the end, also after a failure. Interrupting the
run leaves that directory, `pipedb-bench-*`, behind. Set `TMPDIR` to choose the
disk. On Linux, `/tmp` can be in memory, which makes durable inserts look free.

1. Generate the rows in memory. Nothing is read from real sessions.
2. Insert them in bulk, in key order, into a fresh database three times, and
   read every row back to compare it with the input.
3. Measure the files on disk.
4. Run each query once to compare the answers, then five times for the timings,
   where each answer is compared again.
5. Insert 50 events, each a commit of its own, and read every event back.

The comparisons are not part of the timings, which are medians. If a row or an
answer differs, the run prints `MISMATCH` with the first difference, prints no
report and exits with status 1.

A query that pipedb rejects with `SQL_UNSUPPORTED` is shown as `unsupported`,
with the reason. Once pipedb can run it, it is timed and compared with no change
here.

Each engine inserts in bulk the fastest way it has: pipedb with
`insert_from_statement`, SQLite with a prepared statement in a transaction, and
DuckDB with its appender. All three commit every 65,536 rows and sync with plain
`fsync(2)`. On macOS that does not force the drive to empty its cache.

## Missing engines

SQLite and DuckDB are Cargo features. An engine that was left out is shown as
`missing`. This skips the long build of DuckDB:

```bash
cargo run --release --locked --manifest-path bench/Cargo.toml --no-default-features --features sqlite
```

## Tests

They cover the generator, a mismatch, a lost row, a missing engine and an
unsupported query. `--release` reuses the engines built for the benchmark:

```bash
cargo test --release --locked --manifest-path bench/Cargo.toml
```
