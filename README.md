# pipedb

A small column-oriented database in Python. Use it from Python, through
its DB-API driver, or from Postgres clients such as `psql` and DBeaver.

## Setup

pipedb needs Python 3.11 or later and has no other dependencies.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Walkthrough

These steps use one Table, `events`, from every client. Run them in
order, in an empty directory with the virtual environment active. They
create the data directory `data` there; delete it to start again.

Only one process can have a data directory open, so each Python step
closes the Database before the next one opens it.

### Python

`pipedb.open(path)` creates the data directory if needed and locks it
until the `with` block ends.

```python
from pathlib import Path

import pipedb

Path("events.csv").write_text("ts,user,score\n3,cam,1.5\n4,ada,4.5\n5,bob,2.0\n")

with pipedb.open("data") as db:
    db.create_table(
        "events",
        columns=[("ts", "int"), ("user", "str"), ("score", "float")],
        sort_key=["ts"],
    )
    db.insert_from_statement(
        "events", columns=["ts", "user", "score"], values=[(2, "bob", 3.0), (1, "ada", 2.5)]
    )
    print(db.insert_from_file("events", "events.csv", chunk_size=2))

    for row in db.scan("events", columns=["ts", "user"]):
        print(row)
```

```text
[3, 4]
(1, 'ada')
(2, 'bob')
(3, 'cam')
(4, 'ada')
(5, 'bob')
```

Creating a Table and each insert from a statement return one Operation
ID. A CSV insert returns one per Chunk of `chunk_size` rows, here 3 and 4.
Each insert and each Chunk writes one Part, so `events` now has three.
`db.scan` reads the rows in Sort Key order.

`db.execute` runs [SQL](#sql), with `?` or `$1` for parameters. Its result
yields the rows and has their `columns`:

```python
import pipedb

with pipedb.open("data") as db:
    result = db.execute(
        "SELECT user, score FROM events WHERE score >= ? ORDER BY score DESC", [2.5]
    )
    print([name for name, _ in result.columns])
    print(list(result))
```

```text
['user', 'score']
[('ada', 4.5), ('bob', 3.0), ('ada', 2.5)]
```

### EXPLAIN ANALYZE

`EXPLAIN` shows a Query Plan without reading any Part. `EXPLAIN ANALYZE`
also runs the Query and shows what each Operator did:

```python
import pipedb

with pipedb.open("data") as db:
    for (line,) in db.execute(
        "EXPLAIN ANALYZE SELECT user FROM events"
        " WHERE ts >= 3 AND score >= 2 ORDER BY score DESC LIMIT 1"
    ):
        print(line)
```

```text
Project (user) (actual rows=1 time=0.146 ms)
  ->  Limit (1) (actual rows=1 time=0.145 ms)
        ->  Sort (score DESC) (actual rows=1 time=0.145 ms)
              ->  Filter (ts >= 3 AND score >= 2) (actual rows=2 time=0.142 ms)
                    ->  Scan events (parts 2 of 3, 1 pruned) cols=[ts, user, score] (actual rows=3 time=0.139 ms parts_read=2 bytes_read=174)
Planning Time: 0.038 ms
Execution Time: 0.160 ms
```

Read it from the bottom up, because each Operator takes rows from the one
indented under it:

- `Scan` skipped one of the three Parts: its `ts` values are 1 and 2, so
  it cannot match `ts >= 3`. It read the other two Parts, three rows and
  174 bytes. `cols` lists the only columns it read.
- `Filter` kept two of those rows.
- `Sort` is there because `score` is not the Sort Key. `ORDER BY ts`
  would need no `Sort`, because the rows already arrive in that order.
- `Limit` took one row from `Sort`, and `Project` kept the `user` column.

An Operator's time includes the Operators under it.

### DB-API

`pipedb.connect(path)` opens the same data directory with the standard
Python database interface ([PEP 249](https://peps.python.org/pep-0249/)).
Parameters are written `?`.

```python
import pipedb
from pipedb import dbapi

with pipedb.connect("data") as connection:
    cursor = connection.cursor()
    cursor.executemany(
        "INSERT INTO events (ts, user, score) VALUES (?, ?, ?)",
        [(6, "cam", 3.5), (7, "ada", 1.0)],
    )
    print(cursor.rowcount)

    cursor.execute("SELECT ts, score FROM events WHERE user = ?", ("ada",))
    print(cursor.fetchall())

    try:
        cursor.execute("SELECT * FROM missing")
    except dbapi.ProgrammingError as error:
        print(error.code, "-", error)
```

```text
2
[(1, 2.5), (4, 4.5), (7, 1.0)]
TABLE_NOT_FOUND - [TABLE_NOT_FOUND] Table 'missing' does not exist
```

`executemany` writes all its rows as one Part. Every `INSERT` commits at
once, so `commit()` does nothing and there is no `rollback()`.

### psql

Start the Server in one terminal:

```bash
python -m pipedb serve data
```

Then connect from another. Any Postgres client works the same way:

| Setting | Value |
| --- | --- |
| Host | `127.0.0.1` |
| Port | `5432`, or the one given to `serve` with `--port` |
| Database and user | any; `pipedb` if the client needs one |
| Password | any, or none |
| SSL mode | `prefer` or `disable`; the Server has no TLS |

```bash
psql -h 127.0.0.1 -c "SELECT * FROM events WHERE ts >= 5"
```

```text
 ts | user | score
----+------+-------
  5 | bob  |     2
  6 | cam  |   3.5
  7 | ada  |     1
(3 rows)
```

```bash
psql -h 127.0.0.1 -c "INSERT INTO events (ts, user, score) VALUES (8, 'dan', 5.0)"
```

```text
INSERT 0 1
```

`\dt` lists the Tables and `\d` describes one. The owner is the user you
connect as:

```bash
psql -h 127.0.0.1 -c "\dt"
```

```text
         List of tables
 Schema |  Name  | Type  | Owner
--------+--------+-------+-------
 public | events | table | ada
(1 row)
```

```bash
psql -h 127.0.0.1 -c "\d events"
```

```text
                   Table "public.events"
 Column |       Type       | Collation | Nullable | Default
--------+------------------+-----------+----------+---------
 ts     | bigint           |           | not null |
 user   | text             |           | not null |
 score  | double precision |           | not null |
```

`\l` lists the database, under the name you connect with, `\dn` the
`public` schema and `\du` the one role, which is you. All five take a
pattern, such as `\dt ev*`, and a `+` for more columns; the ones that
pipedb has no value for, such as the size, are empty. They are tested
with `psql` 18. Other commands that read the Postgres catalog, such as
`\dp`, do not work: they show an empty list.

### DBeaver

With the Server running, create a connection with DBeaver's stock
PostgreSQL driver: host `127.0.0.1`, port `5432`, database and user
`pipedb`, any password. The Tables are under `pipedb` > `Schemas` >
`public` > `Tables`. The navigator shows their columns, and the data grid
reads, sorts and pages rows. To run a Query, open an SQL editor:

```sql
SELECT user, score FROM events WHERE ts >= 5 ORDER BY score DESC;
EXPLAIN ANALYZE SELECT * FROM events WHERE ts >= 5;
```

DBeaver fills its navigator with joins over the Postgres catalog, and the
`psql` commands use them too. pipedb cannot run joins, so
`src/pipedb/pg/compat.py` has one rule per query that matters. Any other
catalog query returns no rows, and the Server logs a
`No answer for a catalog query` warning with its SQL. To see every query
a client sends, run `python -m pipedb serve data --log-queries`.

Stop the Server with Ctrl-C in its terminal before opening `data` from
Python again.

## SQL

`db.execute` and the DB-API take one statement at a time, with an optional
`;` at the end. A client of the [Server](#server) can send several at once:

```sql
CREATE TABLE users (email TEXT, age INT, admin BOOLEAN) ORDER BY (email);
INSERT INTO users (email, age, admin) VALUES ('ada@example.com', 36, TRUE), ('bob@example.com', 41, FALSE);
SELECT * FROM users;
SELECT email, age FROM users WHERE (age > 40 OR admin) AND NOT email = 'x' ORDER BY age DESC, email LIMIT 10;
EXPLAIN SELECT email FROM users;
EXPLAIN ANALYZE SELECT email FROM users;
SELECT version(), current_database(), current_schema(), current_user;
SHOW server_version;
SET application_name = 'docs';
BEGIN;
COMMIT;
ROLLBACK;
DEALLOCATE ALL;
```

- In `CREATE TABLE`, `ORDER BY` names the Sort Key and is required.
- `INSERT` needs its column list, with every column of the Table.
- `WHERE` takes `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`
  and parentheses.
- `BEGIN`, `COMMIT`, `ROLLBACK` and `SET` are accepted but do nothing:
  `ROLLBACK` cannot undo an `INSERT`.

| Type | Also written | Python |
| --- | --- | --- |
| `BIGINT` | `INT`, `INTEGER` | `int`, 64 bits |
| `DOUBLE PRECISION` | `FLOAT`, `REAL` | `float`, finite |
| `TEXT` | `VARCHAR`, `VARCHAR(n)`; `n` is ignored | `str` |
| `BOOLEAN` | | `bool` |

No column can hold `NULL`.

### Unsupported SQL

pipedb recognises the SQL below but does not run it, and raises
`SQL_UNSUPPORTED`. Other text that is not in the grammar raises
`SQL_SYNTAX`.

Statements that start with `ABORT`, `ALTER`, `ANALYZE`, `CALL`,
`CHECKPOINT`, `CLOSE`, `CLUSTER`, `COMMENT`, `COPY`, `DECLARE`, `DELETE`,
`DISCARD`, `DO`, `DROP`, `END`, `EXECUTE`, `FETCH`, `GRANT`, `LISTEN`,
`LOAD`, `LOCK`, `MERGE`, `MOVE`, `NOTIFY`, `PREPARE`, `REFRESH`,
`REINDEX`, `RELEASE`, `RESET`, `REVOKE`, `SAVEPOINT`, `START`, `TABLE`,
`TRUNCATE`, `UNLISTEN`, `UPDATE`, `VACUUM`, `VALUES` or `WITH`.

In a `SELECT`:

- Clauses: `CROSS`, `EXCEPT`, `FETCH`, `FOR`, `FULL`, `GROUP`, `HAVING`,
  `INNER`, `INTERSECT`, `JOIN`, `LEFT`, `NATURAL`, `OFFSET`, `RIGHT`,
  `TABLESAMPLE`, `UNION` and `WINDOW`.
- Predicates: `BETWEEN`, `COLLATE`, `ILIKE`, `IN`, `IS`, `ISNULL`, `LIKE`,
  `NOTNULL` and `SIMILAR`, also after `NOT`.

Operators, anywhere in a statement: `::`, `||`, `/`, `%`, `[`, `]`, `~`,
`^`, `&`, `|`, `#`, `!~`, `@>`, `<@`, `->` and `->>`.

In a `CREATE TABLE`:

- Table constraints: `CHECK`, `CONSTRAINT`, `FOREIGN`, `LIKE`, `PRIMARY`
  and `UNIQUE`.
- Column constraints: `NULL`, `NOT NULL`, `CHECK`, `COLLATE`,
  `CONSTRAINT`, `DEFAULT`, `GENERATED`, `PRIMARY`, `REFERENCES` and
  `UNIQUE`.
- Table options: `AS`, `ENGINE`, `INHERITS`, `ON`, `PARTITION`,
  `TABLESPACE`, `USING` and `WITH`.

Every other case has an example here:

```sql
-- SELECT: what it returns
SELECT DISTINCT user FROM events;
SELECT *, ts FROM events;
SELECT ts + 1 FROM events;
SELECT ts = 1 FROM events;
SELECT 1;
SELECT count(ts) FROM events;
SELECT ts AS time FROM events;
SELECT events.ts FROM events;
SELECT ts::text FROM events;

-- SELECT: the functions that take no Table, such as version()
SELECT version() AS v;
SELECT version(), ts FROM events;
SELECT version() FROM events;

-- SELECT: what it reads
SELECT * FROM events, users;
SELECT * FROM events e;
SELECT * FROM (SELECT ts FROM events);
SELECT * FROM generate_series(1, 3);
SELECT * FROM events JOIN users ON user = email;

-- SELECT: WHERE, ORDER BY and LIMIT
SELECT * FROM events WHERE user = NULL;
SELECT * FROM events WHERE user IS NULL;
SELECT * FROM events WHERE user NOT LIKE 'a%';
SELECT * FROM events WHERE ts + 1 = 2;
SELECT * FROM events WHERE ts / 2 = 1;
SELECT * FROM events WHERE user || 'x' = 'y';
SELECT * FROM events WHERE lower(user) = 'ada';
SELECT * FROM events WHERE ts = (SELECT 1);
SELECT * FROM events ORDER BY 1;
SELECT * FROM events ORDER BY ts NULLS LAST;
SELECT * FROM events ORDER BY ts USING <;
SELECT * FROM events LIMIT ALL;
SELECT * FROM events LIMIT 10 OFFSET 20;

-- EXPLAIN
EXPLAIN (ANALYZE) SELECT * FROM events;
EXPLAIN VERBOSE SELECT * FROM events;
EXPLAIN SELECT version();
EXPLAIN INSERT INTO events (ts) VALUES (1);

-- CREATE
CREATE INDEX i ON events (user);
CREATE TABLE IF NOT EXISTS t (a INT) ORDER BY (a);
CREATE TABLE other.t (a INT) ORDER BY (a);
CREATE TABLE t AS SELECT * FROM events;
CREATE TABLE t (a INT, PRIMARY KEY (a)) ORDER BY (a);
CREATE TABLE t (a INT NOT NULL) ORDER BY (a);
CREATE TABLE t (a INT[]) ORDER BY (a);
CREATE TABLE t (a INT) PARTITION BY (a) ORDER BY (a);

-- INSERT
INSERT INTO events VALUES (1, 'ada', 2.5);
INSERT INTO events AS e (ts) VALUES (1);
INSERT INTO events (ts) SELECT age FROM users;
INSERT INTO events DEFAULT VALUES;
INSERT INTO events (ts) OVERRIDING USER VALUE VALUES (1);
INSERT INTO events (ts) VALUES (DEFAULT);
INSERT INTO events (ts) VALUES (NULL);
INSERT INTO events (ts) VALUES (1 + 1);
INSERT INTO events (ts) VALUES (1 = 1);
INSERT INTO events (ts) VALUES ((1));
INSERT INTO events (ts) VALUES (1) RETURNING ts;
INSERT INTO events (ts) VALUES (1) ON CONFLICT DO NOTHING;

-- SET and transactions
SET SESSION AUTHORIZATION ada;
SET CONSTRAINTS ALL DEFERRED;
SET NAMES 'UTF8';
SET ROLE ada;
SET SCHEMA 'public';
SET TIME ZONE INTERVAL '1' HOUR;
SET TRANSACTION SNAPSHOT 'x';
COMMIT AND CHAIN;
COMMIT PREPARED 'x';
ROLLBACK TO SAVEPOINT s;

-- SHOW of an unknown setting, and writes to the Postgres catalog
SHOW work_mem;
INSERT INTO pg_type (oid) VALUES (1);
CREATE TABLE pg_type (a INT) ORDER BY (a);
```

The Server also rejects `SET client_encoding` to anything but UTF8. It
accepts a few more `SELECT` forms than this list, only so that DBeaver's
data grid works.

## Errors

Exceptions derived from `pipedb.errors.PipeDBError` expose `code` and
`message`, and display as `[CODE] message`. The DB-API driver raises the
matching PEP 249 exception from `pipedb.dbapi`, with the same `code`.
Postgres clients receive the SQLSTATE; `\errverbose` shows it in `psql`.

| Code | SQLSTATE | DB-API exception | Meaning |
| --- | --- | --- | --- |
| `PIPEDB_ERROR` | `XX000` | `DatabaseError` | Base error |
| `LOCKED` | `57P01` | `OperationalError` | The data directory is locked or the Database is closed |
| `TABLE_EXISTS` | `42P07` | `ProgrammingError` | A Table with that name already exists |
| `TABLE_NOT_FOUND` | `42P01` | `ProgrammingError` | The requested Table does not exist |
| `SCHEMA_INVALID` | `42000` | `ProgrammingError` | Invalid Table definition or mismatched columns, including a CSV header |
| `VALUE_INVALID` | `22000` | `DataError` | Invalid value, including a bad CSV record |
| `DATA_CORRUPT` | `XX001` | `InternalError` | Stored data is corrupt |
| `PART_WRITE_FAILED` | `58030` | `OperationalError` | A CSV Chunk could not be read or committed |
| `PARAM_COUNT` | `42P02` | `ProgrammingError` | More or fewer values than the statement has parameters |
| `SQL_SYNTAX` | `42601` | `ProgrammingError` | The SQL is not valid |
| `SQL_UNSUPPORTED` | `0A000` | `NotSupportedError` | The SQL uses a feature in [Unsupported SQL](#unsupported-sql) |

The Server has more SQLSTATEs for problems with a connection or its
parameters:

| SQLSTATE | Meaning |
| --- | --- |
| `08P01` | The client broke the wire protocol |
| `0A000` | A parameter is `NULL` or has an unsupported type or format, or the client encoding is not UTF8 |
| `22003`, `22021`, `22P02`, `22P03` | A parameter is out of range, is not valid text, or does not match its type |
| `26000`, `34000` | No such prepared statement or portal |
| `42P05`, `42P03` | That prepared statement or portal already exists |
| `53300` | 100 connections are already open |
| `55000` | The portal cannot be run again |
| `57P01` | The Server is stopping |
| `XX000` | Internal error; the Server's log has the details |

If a CSV Chunk fails, earlier Chunks stay committed and processing stops.
`pipedb.errors.CsvInsertError` reports the number of committed Chunks
(`committed_chunks`), their `op_ids`, the failed zero-based `chunk`, and
the one-based data-record `row` when a specific row failed. The CSV
header is excluded from row numbering.

## Server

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

It supports the simple and extended query protocols. A simple query, such
as `psql -c "BEGIN; SELECT ts FROM events"`, can hold several statements
separated by `;`. They run in order, and an error skips the rest but,
unlike in Postgres, does not undo the `INSERT`s before it. The extended
protocol takes one statement per `Parse`. Parameters and results use the
text or the binary format, except that `numeric` parameters must be text.
`BEGIN`, `COMMIT` and `ROLLBACK` undo nothing, because every `INSERT`
commits at once; a result read in batches stays open between them.

## Rust version

`rust/` holds a port of pipedb to Rust: the database and the Server,
without the Python API or the DB-API driver. It reads and writes the same
data directory, and answers clients as the Python version does. Timings
and compressed bytes differ, and so does the wording of the error for an
invalid `psql` `\d` pattern. It needs Rust 1.89 or later.

Build it from the repository root:

```bash
cargo build --release --manifest-path rust/Cargo.toml
```

Then start the Server, and connect to it with [psql](#psql) or
[DBeaver](#dbeaver) as above. It creates `data` if needed, and takes
`--port` and `--log-queries` like the Python one:

```bash
rust/target/release/pipedb serve data
```

Stop it with Ctrl-C. Only one Server, of either version, can have a data
directory open. The demo is there too:

```bash
rust/target/release/pipedb demo
```

To test it, run its own tests, and then the ones that compare it with the
Python version. Those use the debug build, or the binary that
`PIPEDB_RUST_BINARY` names, and are skipped if there is none:

```bash
cargo test --manifest-path rust/Cargo.toml
cargo build --manifest-path rust/Cargo.toml
pytest tests/parity
```

With Docker, `tests/parity/psql_check.sh` also runs psql 18 against both
Servers and compares what it prints.

The Python version is the reference, so a change to what it does needs the
same change in Rust.

## Development

GitHub Actions runs these checks, and the Rust and parity tests on Linux and
macOS, on every pull request. See [docs/ci.md](docs/ci.md).

```bash
pytest           # run tests
ruff check .     # lint
ruff format .    # format
python -m pipedb demo # run the demo
```

The demo inserts rows with both insert methods into a temporary Database.
It prints the Operation IDs, the raw records from the Catalog, Operation
Log and Part Registry, and the recovery marker.

`tests/test_readme.py` runs this README's Python, SQL and `psql` snippets
and checks the output shown.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), the [code of conduct](CODE_OF_CONDUCT.md)
and the [security policy](SECURITY.md). Changes are listed in
[CHANGELOG.md](CHANGELOG.md).

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or
the [MIT license](LICENSE-MIT), at your option.
