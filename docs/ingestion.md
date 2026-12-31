# Ingest records over HTTP

An application that has no SQL driver can send records to pipedb with one HTTP
request each. pipedb saves a record in a Staging Table and answers at once. A
[Stream](../README.md#from-another-table) then checks each saved record against
the columns of its target Table. It inserts those that fit, and records why the
others do not.

```mermaid
flowchart LR
    app[Application] -->|"POST /v1/ingest/clicks"| api[HTTP API]
    api -->|"1. save"| staged[("ingest_clicks_staged")]
    api -.->|"2. 202 Accepted"| app
    staged -->|"3. read a batch"| stream{{"Stream ingest_clicks: does it fit?"}}
    stream -->|"4. no: record the reason"| rejected[("ingest_clicks_rejected")]
    stream -->|"5. yes: insert"| target[("clicks")]
    stream -.->|"6. retire the batch"| staged
```

- [Try it](#try-it)
- [Configuration](#configuration)
- [Requests and answers](#requests-and-answers)
- [Delivery, rejection and retention](#delivery-rejection-and-retention)
- [Recovery](#recovery)
- [Security](#security)

## Try it

These steps need `curl`, `openssl` and `psql`. Run them in order, in an empty
directory. They stop the delivery on purpose, so that you can see the records
wait.

1. The target Table must exist. Start the Server with `pipedb serve data`,
   create the Table from another terminal, and stop the Server with Ctrl-C:

   ```bash
   psql -h 127.0.0.1 -c 'CREATE TABLE clicks (id BIGINT, user TEXT, score DOUBLE PRECISION) ORDER BY (id)'
   ```

2. Make a token, which only you can read, and the file `ingest.json`:

   ```bash
   (umask 077 && openssl rand -hex 32 > ingest.token)
   ```

   ```json
   {
     "listen": "127.0.0.1:8480",
     "token_file": "ingest.token",
     "targets": {"clicks": "clicks"},
     "paused": true
   }
   ```

3. Start the Server with it:

   ```bash
   pipedb serve --ingest ingest.json data
   ```

   ```text
   Serving data on 127.0.0.1:5432 (Ctrl-C stops)
   Accepting records on http://127.0.0.1:8480 (delivery is paused)
   ```

4. From another terminal, send two identical records, one whose `id` is not a
   number, and one more that is good:

   <!-- tests/ingest.rs runs these commands, and compares what they print. -->
   ```bash
   send() { curl -sS -H "Authorization: Bearer $(cat ingest.token)" --data-binary "$1" http://127.0.0.1:8480/v1/ingest/clicks; }
   send '{"id": 1, "user": "ada", "score": 2.5}'
   send '{"id": 1, "user": "ada", "score": 2.5}'
   send '{"id": "two", "user": "bob", "score": 3}'
   send '{"id": 3, "user": "cam", "score": 1.5}'
   ```

   Each is acknowledged, also the one that does not fit, as nothing has checked
   it yet:

   ```text
   {"status":"staged","id":4}
   {"status":"staged","id":5}
   {"status":"staged","id":6}
   {"status":"staged","id":7}
   ```

   The four records are in the Staging Table, and `clicks` is still empty:

   ```bash
   psql -h 127.0.0.1 -c 'SELECT record FROM ingest_clicks_staged' -c 'SELECT id, user, score FROM clicks'
   ```

5. Stop the Server with Ctrl-C, or kill it. Change `"paused"` to `false` in
   `ingest.json` and start the Server again as in step 3. The Stream delivers what
   was saved before the restart:

   ```bash
   psql -h 127.0.0.1 -c 'SELECT id, user, score FROM clicks'
   ```

   ```text
    id | user | score
   ----+------+-------
     1 | ada  |   2.5
     1 | ada  |   2.5
     3 | cam  |   1.5
   (3 rows)
   ```

   ```bash
   psql -h 127.0.0.1 -c 'SELECT staged_id, reason, record FROM ingest_clicks_rejected'
   ```

   ```text
    staged_id |              reason               |                  record
   -----------+-----------------------------------+------------------------------------------
            6 | Field 'id': Expected int, got str | {"id": "two", "user": "bob", "score": 3}
   (1 row)
   ```

   `ingest_clicks_staged` is now empty.

6. A request without the token, or for a target that is not configured, saves
   nothing:

   <!-- tests/ingest.rs runs these commands, and compares what they print. -->
   ```bash
   curl -sS --data-binary '{"id": 4}' http://127.0.0.1:8480/v1/ingest/clicks
   curl -sS -H "Authorization: Bearer $(cat ingest.token)" --data-binary '{"id": 4}' http://127.0.0.1:8480/v1/ingest/other
   ```

   ```text
   {"error":"The request needs a valid bearer token"}
   {"error":"There is no target 'other'"}
   ```

## Configuration

Without `--ingest` the Server has no HTTP API. `--ingest FILE` names a JSON
object with these keys, and no others:

| Key | Meaning |
| --- | --- |
| `token_file` | Required: a file with the token that every request must carry, one word of at least 16 ASCII characters. A relative path starts from the directory of `FILE` |
| `targets` | Required: an object with the name of each target in the URL, and the Table it fills. Records for any other name are refused |
| `listen` | The IP address and port to listen on, by default `127.0.0.1:8480`. Port 0 picks a free one |
| `allow_remote` | Must be `true` to listen on an address that is not a loopback one, such as `0.0.0.0:8480`. By default `false` |
| `paused` | `true` accepts and saves records, but delivers none. By default `false` |

The Server reads the files when it starts. It refuses to start if one is wrong,
the address is in use, or a target Table does not exist.

For a target `NAME` it creates, the first time, the Tables `ingest_NAME_staged`
and `ingest_NAME_rejected` and the Stream `ingest_NAME`. They are saved in the
data directory, so what is staged is also delivered by a Server that runs without
`--ingest`, or whose file no longer has that target.

A name keeps its Table: to fill another Table, use a new name. Two names may fill
the same Table.

With [storage on S3](../README.md#storage-on-s3), the staged and rejected records
are on S3 like the rows of any Table, and `202` means that they are durable there.

## Requests and answers

```text
POST /v1/ingest/NAME HTTP/1.1
Authorization: Bearer TOKEN
Content-Length: 38

{"id": 1, "user": "ada", "score": 2.5}
```

The body is one record: a JSON object in UTF-8, of at most 1 MiB. Its fields
should be exactly the columns of the target Table, with
[values as in any Stream](../README.md#records). The `Content-Type` does not
matter. The API reads one request from each connection, and then closes it.

Every answer is a JSON object. Only `202` means that the record is saved:

| Status | Meaning | Send it again? |
| --- | --- | --- |
| `202` | `{"status":"staged","id":4}`. The record is on disk. `id` is the Operation that saved it | No |
| `400` | Not a JSON object, or not valid HTTP | After a correction |
| `401` | No token, or a wrong one | With the token |
| `404` | No such target, or another path | After a correction |
| `405` | Not a `POST` | After a correction |
| `408` | The request took more than 10 seconds to arrive | Yes |
| `411` | No `Content-Length`; chunked bodies are not supported | After a correction |
| `413`, `431` | The body or the headers are too big | No |
| `500` | The record could not be saved, for example because the disk is full. The Server's log says why | Yes |
| `503` | The Server is stopping, or 64 requests are already in progress | Yes |

Any answer but `202` has the reason in `error`.

`202` does not mean that the record fits the Table. To learn that, look for its
`id` in the [rejected records](#delivery-rejection-and-retention).

If the connection ends without an answer, the record may or may not be saved.
Sending it again can then store it twice, as pipedb does not compare records: two
identical ones are two rows. If that matters, give each record a unique ID, so
that whoever reads the Table can tell a repeated one.

Each request is one insert, which waits for the disk. For high volumes use a
[Stream from a broker](../README.md#streams).

## Delivery, rejection and retention

**Staging.** `ingest_NAME_staged` has the columns `received_at`, in milliseconds
since 1970, and `record`, the text exactly as it was sent. Text can hold any
record, so one that does not fit the target is staged, read and judged as any
other.

**Delivery.** The Stream looks for staged records every 0.1 seconds and takes up
to 10,000 of them at a time, in the order they were saved. Each valid one becomes
one row of the target, exactly once, also when the Server crashes.

**Rejection.** A record that lacks a field, has one that the Table does not, or a
value of another type becomes a row of `ingest_NAME_rejected`, and never one of
the target. It does not hold up the records after it. The columns are:

| Column | Meaning |
| --- | --- |
| `staged_id` | The `id` of the answer |
| `received_at` | When it was saved, in milliseconds since 1970 |
| `reason` | What did not fit |
| `record` | The text as it was sent |

**Retention.** A record stays in `ingest_NAME_staged` until its row, or its
rejection, is committed. Only then is it retired: Queries no longer return it.
`SELECT * FROM ingest_NAME_staged` therefore shows what is still waiting. Rejected
records are kept for good.

Retired records use disk space for good too. As with
[merged Parts](../README.md#recovery-after-a-stopped-merge), their files stay in
the data directory, and pipedb never deletes them. Do not delete them by hand. To
let a crash lose nothing, a Staging Table is also never merged, so each waiting
record is a Part of its own, and a big backlog makes a Query of that Table slow.

## Recovery

**After a crash or a restart** there is nothing to repair. Start the Server again:

| It stopped | What happens to the record |
| --- | --- |
| Before the record was saved | The client got no `202`, and sends it again |
| After it was saved, before it was delivered | The next start delivers it |
| After rejections were recorded, before the valid rows of the same batch | The next start inserts the rows, and does not repeat the rejections |
| After the outcome was recorded, before the records were retired | The next start retires them, and does not deliver them again |

**When delivery fails**, such as on a full disk, records are still accepted if
they can be saved. The Stream tries again after 1 second, then after twice as
long each time, up to 30 seconds, and skips nothing. The log says why:

```text
Stream 'ingest_clicks' could not copy, and tries again in 1 s: [Errno 28] No space left on device
```

Remove the cause, and it catches up without a restart.

**To correct rejected records**, find them and their reasons, and send corrected
ones as new records. The rejected ones stay as they are:

```bash
psql -h 127.0.0.1 -c 'SELECT staged_id, reason, record FROM ingest_clicks_rejected'
```

**To hold delivery back**, for example while you look into many rejections, set
`"paused": true` and restart the Server. Set it back and restart to go on.

**To change the token**, replace the text of `token_file` and restart.

An older version of pipedb refuses to serve a data directory that has an
ingestion target.

## Security

- The API listens only on the machine itself unless the file has both another
  address and `"allow_remote": true`.
- It has no TLS. On a network, anyone on the way can read the token and the
  records, so put a proxy with TLS in front of it.
- Every request needs the token, which is good for all targets. A client can only
  add records to the configured targets. It cannot run SQL or read anything.
- The Postgres port is separate. It still has no authentication, and still
  listens only on `127.0.0.1`.
- Keep the token file readable only by the user who runs the Server. The token
  is never logged.
