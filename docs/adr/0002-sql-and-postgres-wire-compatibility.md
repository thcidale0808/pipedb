# pipedb v2 uses a SQL plan tree and the Postgres wire protocol

pipedb v2 supports `SELECT` with `WHERE`, `ORDER BY` and `LIMIT`, along with `CREATE TABLE` and `INSERT ... VALUES`. These statements map to the v1 `Database` methods. `BEGIN` and `COMMIT` are accepted as no-ops.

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
    scan --> snapshot["Snapshot of Active Parts (provisional, T15)"]
    registry["Part Registry"] -->|Active Parts| snapshot
    snapshot --> parts["Parts on disk"]
```

Joins, aggregates, `GROUP BY`, `UPDATE`, `DELETE`, `DROP`, transactions, authentication, TLS, the binary wire format, the COPY protocol, and Part merging or LSM compaction are outside v2's scope.

## Alternatives considered

- A custom wire protocol would be simpler to build and would require every client to use a custom driver.
- Interpreting the parsed SQL directly would remove the plan tree needed for `EXPLAIN` and disperse planning decisions such as Part pruning.
- Holding the operation lock for the entire query would block inserts during long Scans.

## Provisional

- **Snapshot reads (T15).** A Query sees the Active Parts at the moment it starts. Part immutability lets a Scan proceed without a lock once it has its Snapshot. Each Part is already sorted, so the Scan merges them to produce rows in Sort Key order, and reads a Part only once the merge reaches its first row, which it knows from the Part Stats.
  ```mermaid
  sequenceDiagram
      participant Query
      participant Lock as Operation lock
      participant Registry as Part Registry
      participant Insert as Concurrent insert

      Note over Query,Insert: Snapshot reads (provisional, T15)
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

- **Sort Key syntax and types (T17).** `CREATE TABLE` uses ClickHouse-style syntax, as in `CREATE TABLE t (a BIGINT, b TEXT) ORDER BY (a)`. `INT`, `INTEGER` and `BIGINT` map to Python `int`. `DOUBLE PRECISION`, `FLOAT` and `REAL` map to `float`. `TEXT` and `VARCHAR` map to `str`. `BOOLEAN` maps to `bool`.

### Provisional, confirmed by T22–T25

- The Server runs as one process and holds the data directory `LOCK`. Each client connection runs in its own thread and shares one `Database` with the other connections. The database's operation lock serialises writes.
- The Server uses trust authentication over plain TCP, responds to an SSL request with `N`, and binds only to `127.0.0.1`.
- DBeaver uses the extended query protocol and sends `pg_catalog` queries, some with joins. The Server emulates the catalog with virtual catalog tables and canned answers for recognised query patterns. General joins remain outside the SQL engine's scope.
- pipedb stores no NULL values. Catalog emulation may send NULL where Postgres would.

## Consequences

- User data has no NULL values, though the wire protocol can represent them and the provisional catalog design can send them.
- Catalog emulation is brittle because clients can send different catalog queries and change those queries between versions.
- With provisional Snapshot reads, many small Parts give a Scan many sorted inputs to merge until Part merging exists.
- Under the provisional Server design, the listener binds only to `127.0.0.1`, limiting connections to local clients.
