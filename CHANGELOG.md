# Changelog

All notable changes to pipedb are recorded here, in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

The first public version.

### Added

- Column-oriented Tables stored as immutable Parts, sorted by a Sort Key.
- Inserts from SQL, from values and from CSV files in Chunks.
- Recovery of interrupted Operations when the data directory is opened.
- SQL: `CREATE TABLE`, `INSERT`, `SELECT` with `WHERE`, `ORDER BY` and `LIMIT`,
  `EXPLAIN` and `EXPLAIN ANALYZE`.
- A Server for Postgres clients, tested with `psql` 18 and DBeaver.
- Streams: `CREATE STREAM ... ENGINE KAFKA` inserts a Kafka topic's JSON
  records into a Table, at least once, and resumes when the Server restarts.
- `CREATE STREAM ... ENGINE RABBITMQ` does the same for a RabbitMQ stream.
- `CREATE STREAM ... ENGINE SQS` inserts the messages of an AWS SQS queue,
  Standard or FIFO, and deletes each one once its row is durable.
- `CREATE STREAM [IF NOT EXISTS] ... INTO table FROM table` copies the rows
  inserted into one Table from then on into another, exactly once.
- `pipedb serve --ingest FILE` accepts JSON records over HTTP with a token. It
  acknowledges each one once it is staged on disk, then inserts it into its
  target Table exactly once, or records why it does not fit.
- The Server merges small Parts into bigger sorted ones in the background.
- Storage on Amazon S3: `pipedb serve --storage hybrid` keeps the Parts there,
  and `--storage s3` keeps everything there. The library has
  `Database::open_storage`. A data directory stays the default.
- The `pipedb` binary (`serve` and `demo`) and a Rust library.
- MIT and Apache-2.0 licenses.

### Changed

- Building pipedb needs Rust 1.91.1 or later.

### Removed

- **Breaking:** the Python package, the Python API and the DB-API driver
  `pipedb.connect`. Run `pipedb serve DATA_DIR` and connect with any Postgres
  driver, or use the Rust library. Data directories written by the Python
  version open unchanged.
- **Breaking:** the `file_type` argument of file inserts and the
  `pipedb.errors` classes. Error codes remain.
