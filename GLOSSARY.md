# pipedb

A database built around tables that data flows into, with system tables that describe the user's tables and record every operation on them.

## Language

### Tables

**Table**:
A named, user-defined place where records live.
_Avoid_: Collection, dataset

**System Table**:
A table pipedb owns and maintains itself, created when the application starts; currently the Catalog, the Operation Log and the Part Registry.
_Avoid_: Meta table, internal table

**Catalog**:
The system table that describes every user table: its name, keys, columns and location on disk. Named `main` in code.
_Avoid_: Main, registry, schema table

**Operation Log**:
The append-only system table with one entry per operation on a user table, recording what was done, which records it touched and its Status. Named `log` in code.
_Avoid_: Audit log, history, WAL

**Part Registry**:
The system table with one entry per Part: its table, location, whether it is active and the Operation that created it. Named `parts` in code.
_Avoid_: Parts table, manifest

**Part Stats**:
The minimum and maximum Sort Key tuples for a Part, stored in its Part Registry entry. The planner uses them to skip Parts whose ranges cannot match a Query.
_Avoid_: Zone map, index, table statistics

**Sort Key**:
The ordered list of columns a table's records are sorted by on disk. It does not enforce uniqueness, so duplicate values are allowed.
_Avoid_: Key, primary key, index

### Operations

**Operation**:
A single change recorded as one entry in the Operation Log: creating a table, inserting records (which produces exactly one Part), or a Merge.
_Avoid_: Transaction, job

**Chunk**:
A fixed-size batch of records read from a file during a file insert; each Chunk is its own Operation, so a failed load keeps the Chunks committed before it.
_Avoid_: Batch, page, block

**Part**:
An immutable, column-oriented unit on disk holding the records written by exactly one Operation, sorted by the table's Sort Key. A table's visible records are the union of its Active Parts. A Merge retires the Parts it replaces without deleting them.
_Avoid_: Segment, SSTable, file, run

**Active Part**:
A Part whose records are visible. A Part becomes inactive when its Operation fails, or when a Merge replaces it.
_Avoid_: Live part, valid part, visible part

**Merge**:
An Operation that replaces several Active Parts of one table with one Part holding the same records, sorted. Queries see either the old Parts or the new one.
_Avoid_: Compaction, optimize

**Status**:
The lifecycle state of an Operation: `pending` while in progress, then `committed` or `failed`. A Pending Operation found at startup counts as failed, and its records are not visible.
_Avoid_: State, result

### Streams

**Stream**:
A named, saved rule that inserts the records of an outside source, or the rows inserted into another Table, into one Table as they arrive. Each batch is one Operation.
_Avoid_: Pipeline, connector, subscription

**Ingestion Target**:
A name in the URL of the HTTP API, and the Table that the records sent to it are meant for. Only the Server's configuration defines one.
_Avoid_: Endpoint, topic, sink

**Staging Table**:
The Table that holds the records of one Ingestion Target, each as the text it arrived as, until a Stream has inserted or rejected them. It is created by pipedb, but is not a System Table.
_Avoid_: Temp table, queue, buffer

**Rejected Record**:
A staged record that does not fit its target Table. It is kept with the reason in a Table of its own.
_Avoid_: Dead letter, error row

**Stream Engine**:
The kind of broker a Stream reads, `KAFKA`, `RABBITMQ` or `SQS`, with its own options. A Stream from a Table, or from a Staging Table, has none.
_Avoid_: Driver, provider

### Storage

**Storage Mode**:
Where a Database keeps its data: `local`, all of it in a data directory; `hybrid`, the System Tables in a data directory and the Parts on S3; or `s3`, all of it on S3.
_Avoid_: Backend, tier

**Root Object**:
The one object, `pipedb.json`, that every Database on S3 has under its prefix. It names the Owner and, with storage `s3`, holds the System Tables. Replacing it is the commit.
_Avoid_: Manifest, lock file

**Owner**:
The one process that has a Database on S3 open. It can lose the Database to another process once it was silent for its Lease.
_Avoid_: Leader, primary, writer

**Lease**:
How long an Owner may be silent before another process may take its Database over.
_Avoid_: Timeout, TTL

**Epoch**:
How many times a Database on S3 has been opened. Each Owner has its own.
_Avoid_: Term, generation

### Queries

**Scan**:
The Operator that reads the selected columns of the Parts chosen by the planner and yields their rows in the Table's Sort Key order.
_Avoid_: Table walk, file read

**Snapshot**:
The set of Active Parts for a Table captured when a Query starts. It determines which Parts the Query can see while Operations continue.
_Avoid_: Transaction, MVCC version

**Query**:
A SQL statement that reads records from a Table.
_Avoid_: Read Operation, request

**Query Plan**:
The tree of Operators the planner builds for a Query, including which Parts and columns to read and whether to sort the rows.
_Avoid_: Execution plan, query tree

**Operator**:
A node in a Query Plan that yields rows as an iterator. A leaf reads from a source, and other Operators pull rows from their child.
_Avoid_: Stage, step

**Virtual Table**:
A read-only table, such as `pg_catalog.pg_class`, whose rows are computed from the Catalog when a Query reads it. It describes the Tables to Postgres clients and has no Parts.
_Avoid_: System table, view, catalog table

**Server**:
The pipedb process that accepts client connections over the Postgres wire protocol and runs their SQL through the SQL engine.
_Avoid_: Daemon, backend
