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
- A Rust version of the database and the Server.
- MIT and Apache-2.0 licenses.
