# pipedb

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Development

```bash
pytest           # run tests
ruff check .     # lint
ruff format .    # format
python -m pipedb demo # run the demo
```

## Usage

Use `pipedb.open(path)` as a context manager. It creates the data directory
if needed, acquires its lock and releases the lock when the context exits.

With an `events.csv` file whose header is `ts,user,score`:

```python
import pipedb

with pipedb.open("data") as db:
    create_id = db.create_table(
        "events",
        columns=[("ts", "int"), ("user", "str"), ("score", "float")],
        sort_key=["ts"],
    )
    statement_id = db.insert_from_statement(
        "events", columns=["ts", "user", "score"], values=[(1, "ada", 2.5)]
    )
    csv_ids = db.insert_from_file("events", "events.csv", chunk_size=2)
```

Table creation and statement inserts each return one Operation ID. A CSV
insert returns one Operation ID per committed Chunk in file order. If a
Chunk fails, earlier Chunks stay committed and processing stops.
`pipedb.errors.CsvInsertError` reports the number of committed Chunks
(`committed_chunks`), their `op_ids`, the failed zero-based `chunk`, and
the one-based data-record `row` when a specific row failed. The CSV
header is excluded from row numbering.

Exceptions derived from `pipedb.errors.PipeDBError` expose `code` and
`message`, and display as `[CODE] message`.

| Code | Meaning |
| --- | --- |
| `PIPEDB_ERROR` | Base error |
| `LOCKED` | The data directory is locked or the Database is closed |
| `TABLE_EXISTS` | A Table with that name already exists |
| `TABLE_NOT_FOUND` | The requested Table does not exist |
| `SCHEMA_INVALID` | Invalid Table definition or mismatched columns, including a CSV header |
| `VALUE_INVALID` | Invalid value, including a bad CSV record |
| `DATA_CORRUPT` | Stored data is corrupt |
| `PART_WRITE_FAILED` | A CSV Chunk could not be read or committed |
| `PARAM_COUNT` | More or fewer values than the statement has parameters |

Run `python -m pipedb demo` to see both insert methods against a temporary
Database. The demo prints the Operation IDs, the raw records from the
Catalog, Operation Log and Part Registry, and the recovery marker.

## Server

`python -m pipedb serve DATA_DIR [--port 5432]` serves a Database to
Postgres clients such as `psql`:

```bash
python -m pipedb serve data
psql -h 127.0.0.1 -c "SELECT * FROM events LIMIT 10"
```

The Server holds the data directory lock until Ctrl-C stops it, after
statements in progress finish (for up to 10 seconds). It has no
authentication or TLS, accepts any user and database name, and listens
only on `127.0.0.1`. It serves up to 100 connections at once, and only
the UTF8 client encoding.

Clients can list the Tables through read-only tables such as
`information_schema.tables` and `pg_catalog.pg_class`. User Tables are in
the `public` schema. An unqualified name such as `pg_type` means the
`pg_catalog` table, so a Table of that name must be written
`public.pg_type`.

It supports the simple and extended query protocols, with one SQL
statement per query. Parameters and results use the text or the binary
format, except that `numeric` parameters must be text.
`BEGIN`, `COMMIT` and `ROLLBACK` undo nothing, because every `INSERT`
commits at once; a result read in batches stays open between them. Errors carry a Postgres SQLSTATE, such as `42601` for a
syntax error.

### DBeaver

DBeaver connects with its stock PostgreSQL driver: host `127.0.0.1`, the
Server's port, database and user `pipedb`, any password. The navigator
shows the Tables and their columns, and the data grid reads, sorts and
pages rows.

DBeaver fills its navigator with joins over the Postgres catalog, which
pipedb cannot run. `src/pipedb/pg/compat.py` has one rule per query that
matters. Any other catalog query returns no rows, and the Server logs a
`No answer for a catalog query` warning with its SQL. To see every query
a client sends, run `python -m pipedb serve data --log-queries`.
