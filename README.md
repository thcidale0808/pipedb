# pipedb

A small column-oriented database written in Rust. Use it from Postgres
clients such as `psql` and DBeaver, or as a Rust [library](#library).

## Setup

pipedb runs on Linux and macOS, and needs Rust 1.91.1 or later. To build its Kafka
client it also needs a C compiler, `make` and, on macOS, CMake. The crate is not
published, so install the `pipedb` binary from a clone:

```bash
git clone https://github.com/thcidale0808/pipedb.git
cd pipedb
cargo install --locked --path .
```

Cargo puts it in `~/.cargo/bin`, which must be on your `PATH`.

## Walkthrough

These steps use one Table, `events`. Run them in order, in an empty directory.
They create the data directory `data` there; delete it to start again. The
`psql` commands need the Postgres client; any Postgres client or driver can
connect in its place.

### psql

Start the [Server](#server) in one terminal. It creates the data directory if
needed, and locks it, so no other process can open it:

```bash
pipedb serve data
```

```text
Serving data on 127.0.0.1:5432 (Ctrl-C stops)
```

Then connect from another. Any Postgres client works the same way:

| Setting | Value |
| --- | --- |
| Host | `127.0.0.1` |
| Port | `5432`, or the one given to `serve` with `--port` |
| Database and user | any; `pipedb` if the client needs one |
| Password | any, or none |
| SSL mode | `prefer` or `disable`; the Server has no TLS |

Create the Table and insert three batches of rows:

```bash
psql -h 127.0.0.1 -c 'CREATE TABLE events (ts BIGINT, user TEXT, score DOUBLE PRECISION) ORDER BY (ts)'
psql -h 127.0.0.1 -c "INSERT INTO events (ts, user, score) VALUES (2, 'bob', 3.0), (1, 'ada', 2.5)"
psql -h 127.0.0.1 -c "INSERT INTO events (ts, user, score) VALUES (3, 'cam', 1.5), (4, 'ada', 4.5)"
psql -h 127.0.0.1 -c "INSERT INTO events (ts, user, score) VALUES (5, 'bob', 2.0)"
```

Each `INSERT` writes one Part, so `events` now has three. Rows come back in
Sort Key order:

```bash
psql -h 127.0.0.1 -c "SELECT ts, user FROM events"
```

```text
 ts | user
----+------
  1 | ada
  2 | bob
  3 | cam
  4 | ada
  5 | bob
(5 rows)
```

### EXPLAIN ANALYZE

`EXPLAIN` shows a Query Plan without reading any Part. `EXPLAIN ANALYZE`
also runs the Query and shows what each Operator did:

```bash
psql -h 127.0.0.1 -c "EXPLAIN ANALYZE SELECT user FROM events WHERE ts >= 3 AND score >= 2 ORDER BY score DESC LIMIT 1"
```

```text
                                                                  QUERY PLAN
-----------------------------------------------------------------------------------------------------------------------------------------------
 Project (user) (actual rows=1 time=0.272 ms)
   ->  Limit (1) (actual rows=1 time=0.272 ms)
         ->  Sort (score DESC) (actual rows=1 time=0.271 ms)
               ->  Filter (ts >= 3 AND score >= 2) (actual rows=2 time=0.268 ms)
                     ->  Scan events (parts 2 of 3, 1 pruned) cols=[ts, user, score] (actual rows=3 time=0.267 ms parts_read=2 bytes_read=176)
 Planning Time: 0.028 ms
 Execution Time: 0.282 ms
(7 rows)
```

Read it from the bottom up, because each Operator takes rows from the one
indented under it:

- `Scan` skipped one of the three Parts: its `ts` values are 1 and 2, so
  it cannot match `ts >= 3`. It read the other two Parts, three rows and
  176 bytes. `cols` lists the only columns it read.
- `Filter` kept two of those rows.
- `Sort` is there because `score` is not the Sort Key. `ORDER BY ts`
  would need no `Sort`, because the rows already arrive in that order.
- `Limit` took one row from `Sort`, and `Project` kept the `user` column.

An Operator's time includes the Operators under it.

### Parameters and changes

Parameters are written `$1`, `$2` and so on. Postgres drivers send them for
you; `psql` 16 or later can too, with `\bind`:

```bash
psql -h 127.0.0.1 <<'SQL'
SELECT ts, score FROM events WHERE user = $1 \bind ada \g
SQL
```

```text
 ts | score
----+-------
  1 |   2.5
  4 |   4.5
(2 rows)
```

Insert two more rows, then select the newest:

```bash
psql -h 127.0.0.1 -c "INSERT INTO events (ts, user, score) VALUES (6, 'cam', 3.5), (7, 'ada', 1.0)"
psql -h 127.0.0.1 -c "SELECT * FROM events WHERE ts >= 5"
```

```text
INSERT 0 2
 ts | user | score
----+------+-------
  5 | bob  |     2
  6 | cam  |   3.5
  7 | ada  |     1
(3 rows)
```

Every `INSERT` commits at once:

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
`src/pg/compat.rs` has one rule per query that matters. Any other
catalog query returns no rows, and the Server logs a
`No answer for a catalog query` warning with its SQL. To see every query
a client sends, run `pipedb serve data --log-queries`.

Stop the Server with Ctrl-C in its terminal when you are done.

## Library

The crate is also a library, which opens a data directory in your own program.
Add it to a project from your clone:

```bash
cargo add pipedb --path ../pipedb
```

It can do one thing the SQL cannot: insert a CSV file, one Part for each Chunk
of `chunk_size` rows. This `src/main.rs` creates its own data directory,
`library-data`, so run it once, or delete that directory first:

```rust
use std::path::Path;

use pipedb::core::database::Database;
use pipedb::error::Result;
use pipedb::pg::catalog::Session;
use pipedb::types::Value;

fn main() -> Result<()> {
    std::fs::write(
        "events.csv",
        "ts,user,score\n3,cam,1.5\n4,ada,4.5\n5,bob,2.0\n",
    )?;

    // Creates the data directory if needed, and locks it.
    let db = Database::open(Path::new("library-data"))?;
    let columns = ["ts", "user", "score"].map(String::from);
    db.create_table(
        "events",
        &[("ts", "int"), ("user", "str"), ("score", "float")]
            .map(|(name, kind)| (name.to_string(), kind.to_string())),
        &["ts".to_string()],
    )?;
    db.insert_from_statement(
        "events",
        &columns,
        &[
            vec![Value::Int(2), Value::Str("bob".into()), Value::Float(3.0)],
            vec![Value::Int(1), Value::Str("ada".into()), Value::Float(2.5)],
        ],
    )?;
    println!(
        "{:?}",
        db.insert_from_file("events", Path::new("events.csv"), 2)?
    );

    for row in db.scan("events", Some(&columns[..2]))? {
        println!("{:?}", row?);
    }

    let result = db.execute(
        "SELECT user, score FROM events WHERE score >= $1 ORDER BY score DESC",
        &[Value::Float(2.5)],
        &Session::default(),
    )?;
    for row in result {
        println!("{:?}", row?);
    }

    db.close();
    Ok(())
}
```

`cargo run` prints:

```text
[3, 4]
[Int(1), Str("ada")]
[Int(2), Str("bob")]
[Int(3), Str("cam")]
[Int(4), Str("ada")]
[Int(5), Str("bob")]
[Str("ada"), Float(4.5)]
[Str("bob"), Float(3.0)]
[Str("ada"), Float(2.5)]
```

Creating a Table and each insert from values return one Operation ID. A CSV
insert returns one per Chunk, here 3 and 4. `scan` reads the rows in Sort Key
order, and `execute` runs one statement of [SQL](#sql), with `$1` or `?` for
parameters.

## SQL

The library's `execute` takes one statement at a time, with an optional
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

| Type | Also written | In the library |
| --- | --- | --- |
| `BIGINT` | `INT`, `INTEGER` | `int`, `Value::Int`, 64 bits |
| `DOUBLE PRECISION` | `FLOAT`, `REAL` | `float`, `Value::Float`, finite |
| `TEXT` | `VARCHAR`, `VARCHAR(n)`; `n` is ignored | `str`, `Value::Str` |
| `BOOLEAN` | | `bool`, `Value::Bool` |

No column can hold `NULL`.

### Unsupported SQL

pipedb recognises the SQL below but does not run it, and fails with
`SQL_UNSUPPORTED`. Other text that is not in the grammar fails with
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
CREATE STREAM IF NOT EXISTS s INTO events FROM 'events' ENGINE KAFKA (brokers = '127.0.0.1:9092');
CREATE STREAM IF NOT EXISTS s INTO events FROM 'events' ENGINE RABBITMQ (brokers = '127.0.0.1:5552');
CREATE STREAM IF NOT EXISTS s INTO events FROM 'https://sqs.eu-west-1.amazonaws.com/123456789012/events' ENGINE SQS;
CREATE STREAM s INTO other.events FROM 'events' ENGINE KAFKA (brokers = '127.0.0.1:9092');
CREATE STREAM s INTO events FROM 'events' ENGINE PULSAR (brokers = '127.0.0.1:6650');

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
CREATE STREAM s INTO pg_type FROM 'events' ENGINE KAFKA (brokers = '127.0.0.1:9092');
```

The Server also rejects `SET client_encoding` to anything but UTF8. It
accepts a few more `SELECT` forms than this list, only so that DBeaver's
data grid works.

## Streams

The [Server](#server) can read a Kafka topic, a RabbitMQ stream or an AWS SQS
queue into a Table, and [copy new rows from one Table to another](#from-another-table).
Create the Table, then the Stream that fills it:

```sql
CREATE TABLE clicks (id BIGINT, user TEXT, score DOUBLE PRECISION, ok BOOLEAN) ORDER BY (id);
CREATE STREAM clicks_in INTO clicks FROM 'clicks' ENGINE KAFKA (brokers = '127.0.0.1:9092');
```

`INTO` names the Table, `FROM` the source, and `ENGINE` says what kind of
source it is: [`KAFKA`](#kafka), [`RABBITMQ`](#rabbitmq) or [`SQS`](#sqs), each with
its own options. Everything before [From another Table](#from-another-table) is
about these three. An SQS queue has no offsets and is not read in the same way,
so [its own section](#sqs) says where it differs.

The Stream is saved in the data directory, and the Server starts it at once.
Every later `pipedb serve` of that directory resumes it from the offsets that
the broker keeps for it, without another `CREATE STREAM`. A new Stream starts
at the oldest record the source still holds. Queries run while Streams insert.

A Database opened as a [library](#library) saves a Stream but does not read
from it, unless the program starts a
`pipedb::stream::runner::StreamRunner`. There is no `DROP STREAM` or
`ALTER STREAM` yet.

### Kafka

The source is a topic. The options are:

| Option | Meaning |
| --- | --- |
| `brokers` | Required: `host:port`, or several separated by commas |
| `group_id` | The consumer group that holds the Stream's offsets. By default a new one for this Stream, `pipedb-`, its name, `-` and a number |

pipedb connects to the brokers in plaintext, without TLS or SASL.

### RabbitMQ

The source is a [stream](https://www.rabbitmq.com/docs/streams), not a classic
or quorum queue. pipedb does not create it: declare a queue with the argument
`x-queue-type` set to `stream` first. pipedb reads it over the stream
protocol, so enable that plugin on the broker, which then listens on port 5552:

```bash
rabbitmq-plugins enable rabbitmq_stream
```

```sql
CREATE STREAM clicks_rabbit INTO clicks FROM 'clicks' ENGINE RABBITMQ (brokers = '127.0.0.1:5552');
```

| Option | Meaning |
| --- | --- |
| `brokers` | Required: `host:port` of the stream protocol, or several separated by commas, which are tried in turn |
| `consumer_name` | The name under which the broker keeps the Stream's offset. By default a new one for this Stream, `pipedb-`, its name, `-` and a number |

pipedb connects in plaintext, as the broker's default user `guest` in the
virtual host `/`. Use it on a trusted network only. There is no option for
another user, a password or TLS, and `brokers` refuses a URL, so that no
secret ends up in the SQL, the data directory or the log. A broker accepts
`guest` only from its own host by default; its Docker image accepts it from
anywhere.

Do not give two data directories the same `consumer_name` for one stream. Each
would read every record, and overwrite the offset of the other.

### SQS

The source is the URL of an existing [SQS](https://docs.aws.amazon.com/sqs/)
queue, Standard or FIFO. pipedb never creates a queue or changes its settings:

```sql
CREATE STREAM clicks_sqs INTO clicks FROM 'https://sqs.eu-west-1.amazonaws.com/123456789012/clicks' ENGINE SQS;
```

| Option | Meaning |
| --- | --- |
| `region` | The AWS region of the queue. Only needed if the URL does not name it, as `ENGINE SQS (region = 'eu-west-1')` |

A message's body is the [record](#records); its attributes are ignored. SNS
wraps what it forwards to a queue in an object of its own, unless the
subscription has raw message delivery enabled.

A queue belongs to one Stream. A second Stream, Server or other consumer would
take a part of the messages, and break the order of a FIFO queue.

#### Credentials and permissions

There is no option for credentials, so that none end up in the SQL, the data
directory or the log. The Server finds them as AWS's own tools do: in
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, in the
profile that `AWS_PROFILE` names, or from the role of its EC2 instance, ECS task
or EKS pod. They need two permissions on the queue:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["sqs:ReceiveMessage", "sqs:DeleteMessage"],
    "Resource": "arn:aws:sqs:eu-west-1:123456789012:clicks"
  }]
}
```

A queue encrypted with a KMS key of your own also needs `kms:Decrypt` on that key.

Every client that can run `CREATE STREAM` can read, and empty, each queue that
these credentials reach, so allow only the queues that pipedb is to read.

Requests go to AWS's endpoint for the region, whatever host the URL names. To
use a VPC endpoint or a local server such as ElasticMQ, set
`AWS_ENDPOINT_URL_SQS` for the Server.

#### Delivery

The Stream deletes a message only after the Part with its row is committed.
Delivery is at least once:

- A crash, or a delete that fails, leaves inserted messages in the queue. They
  come again once their visibility timeout has passed. The running Server knows
  the last 100,000 messages it inserted, and only deletes them. A restarted one
  does not, and inserts them again, as [for the other engines](#replayed-records).
- In a FIFO queue, the rows of each message group are committed in order. A
  message is deleted only once those before it in its group are, so what is
  inserted again after a crash is always the end of a group, in order.
- Set the queue's visibility timeout to 30 seconds, its default, or more. If it
  is shorter than an insert takes, the messages come again in vain, but are not
  inserted twice. After a crash, up to that time passes before the messages
  that the Server held come again, and a FIFO group waits for them.

SQS hands out at most 10 messages of a FIFO group, and then none until they are
deleted. The Stream inserts them without waiting for a full batch, but a queue
with few groups is still slow, and makes many small Parts. Use many groups.

Messages that the queue's retention period removes before pipedb has read them
are lost. It is 4 days by default, and at most 14.

#### Malformed messages in SQS

A [malformed](#malformed-records) message does not stop an SQS Stream. It stays
in the queue, and the others go on. The Server's log names it once:

```text
Stream 'clicks_sqs' left malformed message '5fea7756-0ea4-451a-a703-a558b933e274' in the SQS queue: Field 'id': Expected int, got str
```

In a FIFO queue, the messages after it in its group must not overtake it. They
are not inserted either until it is gone; other groups go on.

The message comes again after each visibility timeout until something removes it:

- **A dead-letter queue** takes it after as many deliveries as its
  `maxReceiveCount`. Give a Standard queue one. Correct the message there and
  send it to the queue again. In a FIFO queue, the messages that waited behind
  the malformed one were delivered as often, so valid ones move with it. Send
  those again too, in their order, or do without a dead-letter queue and delete
  the message by hand.
- **By hand**, stop the Server, wait until the visibility timeout has passed,
  and receive messages until the one with the ID from the log comes. Then delete
  it with its receipt handle, and start the Server again:

  ```bash
  aws sqs receive-message --queue-url "$QUEUE_URL" --max-number-of-messages 10
  aws sqs delete-message --queue-url "$QUEUE_URL" --receipt-handle "$RECEIPT_HANDLE"
  ```

  To keep it, send a corrected copy first. In a FIFO queue the copy goes to the
  end of its group.
- **The retention period** ends, and the message is lost.

An older version of pipedb refuses to serve a data directory that has an SQS
Stream.

### Records

Each record's value is a JSON object with exactly the Table's columns:

```json
{"id": 1, "user": "ada", "score": 2.5, "ok": true}
```

`BIGINT` takes a whole number without a point or exponent, `DOUBLE PRECISION`
any finite number, `TEXT` a string and `BOOLEAN` `true` or `false`. A Kafka
record's key and headers are ignored, and so are a RabbitMQ message's
properties and annotations.

The value of a RabbitMQ message is its body, as AMQP 0-9-1 clients and the
stream clients publish it: binary data in an AMQP 1.0 message. Batches that a
stream client packed together are read if they are uncompressed or use gzip.

Records are inserted in batches, one Part each, once a batch has 10,000
records or 16 MiB, or is a second old. A source with a few records each second
therefore makes many small Parts, which the Server
[merges](#merging-parts) later.

### Replayed records

Delivery is at least once. A Stream commits the offsets of a batch only after
its Part is committed, so a crash never loses a record that the broker still has.
A crash, or a failed commit, between the two makes the Stream insert the
batch again, and the Table then holds those rows twice. Nothing removes them.
If that matters, give each record a unique ID, so that whoever reads the
Table can tell a replayed row from a new one.

A RabbitMQ Stream that loses its connection also goes on from the offset the
broker has, which can be behind the last batch if that was when the connection
broke.

### Retention

Kafka and RabbitMQ remove old records by the retention settings of the topic or
stream, whether or not pipedb has read them. Records removed while the Server
is stopped, or while a Stream is stopped, are lost, and the Stream goes on from
the oldest one left without saying so. Set the retention to longer than the
longest stop you expect, including the time to notice a
[malformed record](#malformed-records). In RabbitMQ it is `x-max-age` and
`x-max-length-bytes`, or a policy with `max-age` and `max-length-bytes`; a
stream without them keeps everything.

### Malformed records

A record that is not such an object, including one without a value, stops its
whole Stream, except one [from SQS](#malformed-messages-in-sqs). What came
before it is inserted and committed; it and what follows are not, so it is
never skipped. Queries and other Streams go on. The Server's log says where it
is:

```text
Stream 'clicks_in' stopped, and reads no more until the Server restarts: [VALUE_INVALID] bad record in partition 0 at offset 42: Field 'id': Expected int, got str
```

Restarting the Server reads the same record, and stops there again. Neither
broker can change a record, so to go on you have to skip it. To keep it, send a
corrected copy to the topic or stream.

#### Skip a record in Kafka

Stop the Server, then move the group past the record with Kafka's own tool. The
group is named in the line the Stream logs when it starts,
`... as consumer group '...'`:

```bash
kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 \
    --group pipedb-clicks_in-18f3a2 --topic clicks:0 \
    --reset-offsets --to-offset 43 --execute
```

`clicks:0` is the topic and partition from the message, and the offset is one
past the bad record. Kafka refuses while the group has members, which after a
killed Server it has for about 10 seconds. Then start the Server again.

#### Skip a record in RabbitMQ

The log names the offset, without a partition:

```text
Stream 'clicks_rabbit' stopped, and reads no more until the Server restarts: [VALUE_INVALID] bad record at offset 42: Field 'id': Expected int, got str
```

1. Stop the Server.
2. Find the consumer's name in the line the Stream logged when it started,
   `... as consumer '...'`.
3. On the broker's host, store the offset of the bad record for that consumer.
   RabbitMQ keeps the last offset that is done, so this is the offset from the
   message, not the one after it:

   <!-- tests/rabbitmq_streams.rs runs this command. -->
   ```bash
   rabbitmqctl eval '{ok, Pid} = rabbit_stream_manager:lookup_leader(<<"/">>, <<"clicks">>),
       osiris:write_tracking(Pid, <<"pipedb-clicks_rabbit-18f3a2">>, {offset, 42}).'
   ```

   It prints `ok`. `clicks` is the RabbitMQ stream, and `/` the virtual host.
4. Start the Server again. The Stream goes on with the record at offset 43.

RabbitMQ has no command of its own for this, so step 3 calls the broker's
internals; it is tested with RabbitMQ 4.2. Any stream client that can store an
offset for a consumer name does the same.

If the message says `cannot read the batch from offset 42 to 51`, no record of
that batch can be read, usually because of its compression. Store the last of
its offsets, 51, to skip all of it.

### Failures

While a broker is away, or the topic, stream or queue does not exist, the Stream logs
it and keeps trying. It does the same when an insert fails, such as on a full disk.

### From another Table

A Stream can also copy the rows inserted into one Table of the Database into
another. Both Tables must exist, with the same column names and types in the
same order. Their Sort Keys may differ. `FROM` names the source Table without
quotes, and there is no `ENGINE`:

```sql
CREATE TABLE clicks_by_user (id BIGINT, user TEXT, score DOUBLE PRECISION, ok BOOLEAN) ORDER BY (user, id);
CREATE STREAM IF NOT EXISTS clicks_copy INTO clicks_by_user FROM clicks;
```

- It copies whole rows, of every insert that commits after `CREATE STREAM`:
  from SQL, from CSV files and from other Streams. Rows from before it, and
  rows of inserts that failed, are not copied.
- Each row is copied exactly once, also when the Server crashes. Identical rows
  are all copied. Two Streams between the same two Tables each copy every row.
- `IF NOT EXISTS` does nothing if the same Stream exists, which goes on from
  where it is. It fails if that name belongs to a Stream with another
  definition. Streams from a broker do not take `IF NOT EXISTS`.
- A Stream can copy from a Table that another one fills, but not in a circle.
- Merges do not matter: a merge is not an insert, and rows merged before they
  were copied are still copied once.

The Stream never waits while it holds a lock, so inserts and Queries of
the source go on however far behind it is, or while it cannot insert. A batch
is inserted into the destination as any `INSERT` is. It takes whole inserts
until they hold 10,000 rows or 16 MiB, so all rows of one insert appear in the
destination at once.

#### Lag

The Stream looks for new rows every 0.1 seconds, then has to read and insert
them. On a laptop, a row was in the destination about 0.25 seconds after its
`INSERT` returned. A slower disk or a backlog takes longer. This says how far
behind the Stream is, for the Stream `clicks_copy` from the Table `clicks`:

<!-- tests/table_streams.rs runs this command. -->
```bash
jq -sc 'group_by(.op_id) | map(add | select(.operation == "insert" and .status == "committed"))
    | {copied: (map(select(.source.stream? == "clicks_copy")) | last.source.through),
       newest: (map(select(.table == "clicks")) | last.op_id)}' DATA_DIR/_system/log.jsonl
```

It prints two Operation IDs, such as `{"copied":41,"newest":57}`: the last insert
copied, and the newest insert into the source. Both count only what has
committed. They are equal once everything is copied. `copied` is `null` until
the Stream has copied something. With `--storage s3` there is no such file: put
`log.jsonl` together from S3 as [Clean up](#clean-up) does for `parts.jsonl`.

#### Recovery

Nothing has to be repaired by hand after a crash. The Operation that inserts a
batch also records how far the Stream is, so both are saved or neither is. The
next `pipedb serve` finds the last batch that committed and goes on after it.

A batch that cannot be copied is tried again after 1 second, then after twice
as long each time, up to 30 seconds, and is never skipped. The Server's log
says why:

```text
Stream 'clicks_copy' could not copy, and tries again in 1 s: [Errno 28] No space left on device
```

Remove the cause, such as a full disk or a missing file, and the Stream catches
up without a restart. It reads what it has not copied from the Parts on disk,
also from those that a merge has replaced, so do not delete any of them.

An older version of pipedb refuses to serve a data directory that has a Stream
from a Table.

## Ingest over HTTP

An application without a SQL driver can send records to the Server over HTTP.
The API is off unless `pipedb serve --ingest FILE` configures it:

```bash
curl -H "Authorization: Bearer $(cat ingest.token)" \
    --data-binary '{"id": 1, "user": "ada", "score": 2.5}' \
    http://127.0.0.1:8480/v1/ingest/clicks
```

```text
{"status":"staged","id":4}
```

The answer means that the record is on disk, or on S3 if the
[Parts are there](#storage-on-s3), in a Staging Table. A
[Stream between Tables](#from-another-table) then checks it against the target
Table and inserts it there exactly once, or records why it does not fit.
[docs/ingestion.md](docs/ingestion.md) has a diagram, a walkthrough, every
answer, and what to do after a failure.

## Merging Parts

Every `INSERT` writes a Part, so small inserts leave many, and a Query has to
open each one that may hold a matching row. `pipedb serve` merges them in the
background into fewer, bigger Parts sorted by the Sort Key. A Query returns the
same rows in the same order before and after, and reads either the old Parts or
the new one, never both.

- The Server runs one merge at a time, across all its Tables, on one thread.
  Inserts and Queries go on while it works.
- A merge takes from 4 to 64 neighbouring Parts of one Table that together hold
  at most 65,536 rows, none of which holds more rows than the others together.
  So a Part of more than 32,768 rows is never rewritten, some small Parts stay
  as they are, and a merge holds at most 65,536 rows in memory.
- A merge that fails is logged, and tried again after 1 second, then after twice
  as long each time, up to a minute. Other Tables are still merged.
- Stopping the Server with Ctrl-C waits for the running merge to finish.
- The Staging Tables of the [HTTP API](#ingest-over-http) are not merged.

A Part is read whole, so merging does not help every Query. It helps where the
Parts' Sort Key ranges overlap, because a Query had to open all of them. Where
rows arrive in Sort Key order, as timestamps often do, a Query for a few rows
skipped all but one small Part before, and reads a merged Part of up to 65,536
rows after, which is slower. A column can also take more bytes in a merged Part
than it did in its own Parts, when its values compressed well within each insert.

The library merges only when asked, with `pipedb::merge::MergeRunner` or
`Database::merge`.

### Recovery after a stopped merge

A merge is an Operation, `merge` in the Operation Log, whose `source` lists the
Parts it replaces. It writes the new Part while that is inactive, then appends
one Part Registry record that activates it and deactivates the others. That
record is the commit, so nothing has to be repaired by hand:

- If the Server stops before the record is written, the old Parts stay in use.
  The next start marks the merge `failed`. What it had written stays on disk,
  in a Part that is not Active.
- If it stops after, the merged Part is in use, and the next start marks the
  merge `committed`.
- A merge that fails while the Server runs deletes what it had written.

Replaced Parts are retired, not deleted: their files stay on disk, and the Part
Registry marks them not Active, with the Part they were `merged_into`. So a data
directory grows with each merge, by about the size of the Part it writes.

An older version of pipedb must not open a data directory once a merge has run
in it: it does not know the record, so its Queries show rows twice.

## Storage on S3

A Database is in a data directory unless you ask for something else:

| `--storage` | Parts, with the rows of the Tables | System Tables: Catalog, Operation Log, Part Registry, Streams | Survives the loss of the host |
| --- | --- | --- | --- |
| `local`, the default | `DATA_DIR` | `DATA_DIR` | no |
| `hybrid` | S3 | `DATA_DIR` | only with a copy of `DATA_DIR` |
| `s3` | S3 | S3 | yes |

SQL, Streams and merges work the same in each, and give the same rows in the same
order. An `INSERT` returns once its Part and its commit are durable where they
belong, so on S3 it takes several requests, one after the other. pipedb keeps no
copy of the Parts: every Query reads the columns it needs from S3 again.

These modes are tested against SeaweedFS, a store that speaks the S3 protocol.
**They have not been verified against AWS yet.**

### Set up

1. Create a bucket, and choose a prefix in it that nothing else uses, such as
   `prod/pipedb`. One prefix holds one Database.
2. Give pipedb these permissions, here for the prefix `prod/pipedb` of the
   bucket `my-bucket`:

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Effect": "Allow",
         "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
         "Resource": "arn:aws:s3:::my-bucket/prod/pipedb/*"
       },
       {
         "Effect": "Allow",
         "Action": "s3:ListBucket",
         "Resource": "arn:aws:s3:::my-bucket",
         "Condition": {"StringLike": {"s3:prefix": "prod/pipedb/*"}}
       }
     ]
   }
   ```

   With `s3:DeleteObject`, pipedb removes the output of merges that failed and
   pieces of the System Tables that it has rewritten. Without it they stay.
3. Provide credentials. pipedb reads `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, or uses the role of the EC2
   instance, ECS task or EKS service account it runs in. Unlike an SQS Stream,
   storage does not read `~/.aws`, but the AWS CLI can pass a profile on:

   ```bash
   eval "$(aws configure export-credentials --profile my-profile --format env)"
   ```

4. Start the Server. All three S3 options are required, and with `--storage s3`
   there is no `DATA_DIR`:

   ```bash
   pipedb serve --storage hybrid --s3-bucket my-bucket --s3-region eu-west-1 --s3-prefix prod/pipedb data
   pipedb serve --storage s3 --s3-bucket my-bucket --s3-region eu-west-1 --s3-prefix prod/other
   ```

`--s3-endpoint URL` names another store that speaks the S3 protocol. It must
support `PutObject` with `If-Match` and `If-None-Match`, and never let two such
writes both succeed: pipedb depends on it to keep data safe.
`AWS_SERVER_SIDE_ENCRYPTION`, `AWS_SSE_KMS_KEY_ID` and
`AWS_SSE_BUCKET_KEY_ENABLED` choose the encryption of new objects; a KMS key also
needs `kms:GenerateDataKey` and `kms:Decrypt`.

In the library, `pipedb::core::remote` has the same choice:

<!-- Not a program: tests/s3_storage.rs opens Databases like this. -->
```text
let options = S3Options::new("my-bucket", "eu-west-1", "prod/other");
let db = Database::open_storage(&Storage::S3(options))?;
```

A Database keeps the mode, bucket, region and prefix it was created with.
Opening it with others fails before anything is written, and so does a prefix
that holds something else. pipedb cannot move a Database from one mode to
another. To change it, insert the rows into a new one.

### One process at a time

One process has a Database open, and serves any number of clients. A second one,
on any host, fails with `LOCKED`.

On S3 the owner writes the object `pipedb.json` at least every 5 seconds. After
Ctrl-C the next process can start at once. After a crash it first waits until
nothing was written for 15 seconds, so `pipedb serve` seems to do nothing for
that long. If you see `LOCKED` and the other process is gone, try again.

A process that was silent for longer, because it was suspended or cut off from
S3, can lose its Database to another one. From then on it can commit nothing,
neither rows nor the progress of Streams: its statements fail with `LOCKED`, and
`pipedb serve` stops with exit code 1. What it had confirmed to its clients
before is in the Database.

If S3 does not answer, statements fail and can be tried again. An `INSERT` that
failed for that reason shows no rows while the Server runs, and a `CREATE STREAM`
leaves no Stream. If the Server also crashes before it reaches S3 again, the rows
or the Stream may be there after all, as when any database loses the connection
during a commit.

### Recovery

Nothing has to be repaired by hand after a crash. The next start keeps what was
committed and drops the rest, as with a data directory.

- **`s3`, on another host:** run the same command there. The bucket and the
  prefix are all it needs for the Tables, their rows and the position of each
  Stream from a Table. Kafka, RabbitMQ and SQS keep track of theirs themselves.
- **`hybrid`, on another host:** stop the Server and copy `DATA_DIR` there first.
  Without it the Parts on S3 cannot be used, so back it up after each stop. Once
  the Database has been opened again, pipedb refuses the copies made before, which
  would lack rows and could spoil the others.

  **Never open a copy that was made while the Server ran**, such as a snapshot of
  the disk. pipedb cannot tell that it is out of date if the Database has not been
  opened again since. It would open without the rows inserted after the copy was
  made, and from then on refuse the directory that has them.
- **A deleted or damaged object** makes the Queries that need it fail with
  `DATA_CORRUPT`. Turn on versioning for the bucket to be able to restore one.
  Never restore an old version of `pipedb.json`: rows inserted since would be
  gone.

### Clean up

As in a data directory, Parts that a merge replaced stay, and Streams may still
need them. A crash or a failed `INSERT` can also leave objects that nothing uses.
They cost space and do no harm. Do not set a lifecycle rule that expires objects
under the prefix, as it would delete rows.

To find the unused ones, stop the Server and compare the objects under `tables/`
with the paths in the Part Registry. Only an object whose path is not in it can
be deleted. In `hybrid` mode this lists the paths:

```bash
jq -r '.path // empty' DATA_DIR/_system/parts.jsonl
```

In `s3` mode, the Part Registry is in the objects that `pipedb.json` lists as
`segments`, and after them in its `tail`:

```bash
aws s3 cp s3://my-bucket/prod/other/pipedb.json - > pipedb.json
jq -r '.files["parts.jsonl"].segments[].key' pipedb.json |
    while read -r key; do aws s3 cp "s3://my-bucket/prod/other/$key" -; done > parts.jsonl
jq -j '.files["parts.jsonl"].tail' pipedb.json >> parts.jsonl
jq -r '.path // empty' parts.jsonl
```

To delete a whole Database, stop its Server, then delete everything under the
prefix, with its last `/`, and the data directory if it has one:

```bash
aws s3 rm --recursive s3://my-bucket/prod/other/
```

## Errors

The library returns `pipedb::error::Error`, which has a `code` and a
`message`, and displays as `[CODE] message`. Postgres clients receive the
message and the SQLSTATE; `\errverbose` shows the SQLSTATE in `psql`.

| Code | SQLSTATE | Meaning |
| --- | --- | --- |
| `PIPEDB_ERROR` | `XX000` | Base error |
| `LOCKED` | `57P01` | Another process has the Database, or it is closed |
| `TABLE_EXISTS` | `42P07` | A Table with that name already exists |
| `TABLE_NOT_FOUND` | `42P01` | The requested Table does not exist |
| `STREAM_EXISTS` | `42710` | A Stream with that name already exists |
| `SCHEMA_INVALID` | `42000` | Invalid Table or Stream definition, or mismatched columns, including a CSV header |
| `VALUE_INVALID` | `22000` | Invalid value, including a bad CSV record |
| `DATA_CORRUPT` | `XX001` | Stored data is corrupt |
| `PART_WRITE_FAILED` | `58030` | A CSV Chunk could not be read or committed |
| `PARAM_COUNT` | `42P02` | More or fewer values than the statement has parameters |
| `SQL_SYNTAX` | `42601` | The SQL is not valid |
| `SQL_UNSUPPORTED` | `0A000` | The SQL uses a feature in [Unsupported SQL](#unsupported-sql) |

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
The error's `csv` field then has the `op_ids` of the committed Chunks, the
failed zero-based `chunk`, and the one-based data-record `row` when a specific
row failed. The CSV header is excluded from row numbering.

## Server

`pipedb serve [--port PORT] [--log-queries] [--ingest FILE] DATA_DIR` runs the
Server. The port is 5432 by default, and 0 picks a free one. `--log-queries`
logs the SQL that clients send to stderr. `--ingest` also
[accepts records over HTTP](#ingest-over-http). More options put the data
[on S3](#storage-on-s3).

The Server holds the data directory lock until Ctrl-C stops it, after
statements in progress finish (for up to 10 seconds). For Postgres clients it
has no authentication or TLS, accepts any user and database name, and listens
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

## Moving from the Python version

The Python package, its API and its DB-API driver `pipedb.connect` are
removed. Data directories that they wrote open unchanged.

- From Python, run `pipedb serve DATA_DIR` and connect with a Postgres
  driver.
- From Rust, use the [library](#library).
- The `pipedb` binary replaces `python -m pipedb`.

## Development

```bash
cargo test --locked
cargo run -- demo
```

The demo inserts rows with both insert methods into a temporary Database.
It prints the Operation IDs, the raw records from the Catalog, Operation
Log and Part Registry, and the recovery marker. An installed binary runs it
with `pipedb demo`.

`cargo test` checks this README's SQL statements, unsupported examples, type
names, error codes, SQLSTATEs and library program. CI also runs the
walkthrough's `psql` commands and compares what they print, with
`tests/walkthrough_check.sh`, the Stream tests against a Kafka and a RabbitMQ
broker and an SQS-compatible server, with `tests/kafka_check.sh`,
`tests/rabbitmq_check.sh` and `tests/sqs_check.sh`, and the tests of storage on
S3 against an emulator, with `tests/s3_check.sh`. See
[CONTRIBUTING.md](CONTRIBUTING.md) for the other checks, and
[docs/ci.md](docs/ci.md) for what runs on a pull request.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), the [code of conduct](CODE_OF_CONDUCT.md)
and the [security policy](SECURITY.md). Changes are listed in
[CHANGELOG.md](CHANGELOG.md).

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or
the [MIT license](LICENSE-MIT), at your option.
