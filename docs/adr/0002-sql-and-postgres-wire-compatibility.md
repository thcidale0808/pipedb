# pipedb v2 uses a SQL plan tree and the Postgres wire protocol

> **Later note:** pipedb is now written only in Rust. The Python package and its in-process DB-API driver, `pipedb.connect`, described below were removed. The Python types named below are the column types `int`, `float`, `str` and `bool`.

pipedb v2 supports `SELECT` with `WHERE`, `ORDER BY` and `LIMIT`, along with `CREATE TABLE` and `INSERT ... VALUES`. These statements map to the v1 `Database` methods. `BEGIN`, `COMMIT`, `ROLLBACK` and `SET` are accepted but change no data.

The planner turns a parsed query into a tree of Operators (`Scan`, `Filter`, `Sort`, `Limit` and `Project`). It decides which Parts and columns to read and whether a sort is needed. It prunes Parts using Part Stats, the minimum and maximum Sort Key tuples stored in each Part's Part Registry entry. The planner adds a `Sort` only when the query specifies an `ORDER BY` that is not a prefix of the Sort Key.

For `SELECT a FROM t WHERE b > 1 ORDER BY b LIMIT 10` with Sort Key `(a)`, the planner builds the tree below. The `Sort` disappears when `ORDER BY` is a prefix of the Sort Key.

```mermaid
flowchart TD
    project["Project (a)"] --> limit["Limit (10)"]
    limit --> sort["Sort (b)"]
    sort --> filter["Filter (b &gt; 1)"]
    filter --> scan["Scan (columns a, b)"]
```

The executor uses the Volcano model. Each Operator is an iterator that pulls rows from its child, and leaf Operators read from their sources. This keeps planning decisions in one place and lets rows flow through the plan as needed. `EXPLAIN` prints the Query Plan, and `EXPLAIN ANALYZE` runs it and adds actual measurements for each Operator.

Clients connect through the Postgres wire protocol so `psql`, DBeaver and existing Postgres drivers can connect unchanged. The in-process DB-API 2.0 driver, `pipedb.connect`, uses the same SQL engine.

```mermaid
flowchart TD
    clients["psql / DBeaver"] -->|Postgres wire protocol| server["Server"]
    python["Python"] --> driver["DB-API driver (pipedb.connect)"]
    server --> parse
    driver --> parse
    subgraph engine["SQL engine"]
        parse["Parse"] --> plan["Plan"] --> execute["Execute"]
    end
    execute --> scan["Scan"]
    scan --> snapshot["Snapshot of Active Parts"]
    registry["Part Registry"] -->|Active Parts| snapshot
    snapshot --> parts["Parts on disk"]
```

Joins, aggregates, `GROUP BY`, `UPDATE`, `DELETE`, `DROP`, transactions, authentication, TLS, the COPY protocol, query cancellation, several statements in one query message, and Part merging or LSM compaction are outside v2's scope.

The Server supports the simple and extended query protocols. Parameters and results use the text or the binary wire format, except that `numeric` parameters must be text.

## Alternatives considered

- A custom wire protocol would be simpler to build and would require every client to use a custom driver.
- Interpreting the parsed SQL directly would remove the plan tree needed for `EXPLAIN` and disperse planning decisions such as Part pruning.
- Holding the operation lock for the entire query would block inserts during long Scans.

## Assumptions checked while building v2

The first version of this ADR left these open until the tickets named here tested them.

- **Snapshot reads: confirmed (T15).** A Query sees the Active Parts at the moment it starts. Part immutability lets a Scan proceed without a lock once it has its Snapshot. Each Part is already sorted, so the Scan merges them to produce rows in Sort Key order, and reads a Part only once the merge reaches its first row, which it knows from the Part Stats. A Part without Part Stats, written by v1, is read before the first row.
  ```mermaid
  sequenceDiagram
      participant Query
      participant Lock as Operation lock
      participant Registry as Part Registry
      participant Insert as Concurrent insert

      Note over Query,Insert: Snapshot reads
      Query->>Lock: Acquire
      Query->>Registry: Read Active Parts
      Registry-->>Query: Snapshot
      Query->>Lock: Release
      par Scan
          Query->>Query: Merge Parts in the Snapshot in Sort Key order
      and Concurrent insert
          Insert->>Lock: Acquire
          Insert->>Registry: Commit a new Active Part
          Insert->>Lock: Release
      end
      Note over Query: Rows come only from Parts in the captured Snapshot
  ```

- **Sort Key syntax and types: confirmed (T17).** `CREATE TABLE` uses ClickHouse-style syntax, as in `CREATE TABLE t (a BIGINT, b TEXT) ORDER BY (a)`, and `ORDER BY` is required. `INT`, `INTEGER` and `BIGINT` map to Python `int`. `DOUBLE PRECISION`, `FLOAT` and `REAL` map to `float`. `TEXT` and `VARCHAR` map to `str`, and the length in `VARCHAR(n)` is ignored. `BOOLEAN` maps to `bool`.
- **Server process and threads: confirmed (T22).** The Server runs as one process and holds the data directory `LOCK`. Each client connection runs in its own thread and shares one `Database` with the other connections. The database's operation lock serialises writes.
- **Local, trusted connections: confirmed (T22).** The Server uses trust authentication over plain TCP, responds to an SSL request with `N`, and binds only to `127.0.0.1`.
- **Text wire format only: changed (T25).** The Server also supports the binary format, which was first left out of scope, for parameters and results.
- **Catalog emulation: changed (T24, T25).** DBeaver uses the extended query protocol and sends `pg_catalog` queries, some with joins. As planned, the Server has virtual catalog tables and recognises the query patterns that matter. The answers to those patterns are not canned: most are built from the virtual tables, so they show the current Tables. A catalog query that the Server cannot answer returns no rows and is logged, because an error would stop DBeaver from loading a Table. General joins remain outside the SQL engine's scope.
- **No NULL in user data: confirmed (T24, T25).** pipedb stores no NULL values, and the Server rejects a NULL parameter. Catalog emulation sends NULL where Postgres would.

## Consequences

- User data has no NULL values, though the wire protocol can represent them and the catalog emulation sends them.
- Catalog emulation is brittle because clients can send different catalog queries and change those queries between versions. An unrecognised one shows up as missing objects and a warning in the Server's log, not as an error.
- With Snapshot reads, many small Parts give a Scan many sorted inputs to merge until Part merging exists.
- The Server binds only to `127.0.0.1`, so only local clients can connect.
