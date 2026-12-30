# Ingested records are staged as text, and checked by the Stream that delivers them

The HTTP API saves each record as text in a Staging Table and answers `202`. A Stream from that Table delivers the records. It is the [Stream between Tables](0006-table-streams-read-the-operation-log.md), with the same batches, position and retries, and one difference: it checks each record against the target Table on the way.

A Stream between Tables needs the same columns on both sides, so a Staging Table with the target's columns could not hold a record that does not fit. Hence the text. The API checks only that it is a JSON object.

A batch can have valid rows for the target and rejected records for another Table, and an Operation writes one Part into one Table. So a batch is up to two Operations, under one hold of the operation lock:

1. The rejected records, with a `source` that also says whether the batch is `complete` with them.
2. The valid rows, with the `source` of any Stream between Tables.

If only the first commits, the batch is not complete, and is read again. The Stream then knows from the first Operation up to where rejections are recorded, and does not record them twice.

The staged Parts are retired after that, with one Part Registry record that makes all of them inactive. If it is missing, the next start writes it, from the position of the Stream.

Merges leave Staging Tables alone. A merged Part could hold delivered and undelivered records, and could then not be retired.

The API reads one request from a connection and closes it. That leaves out keep-alive, pipelining and chunked bodies, where most of the subtle errors of an HTTP server are. `httparse` reads the headers.

## Alternatives considered

- **Checking the record before the answer** would tell the client at once, but ties what is accepted to the target Table, and leaves no trace of what was refused.
- **One Operation with a Part in two Tables** would make a batch atomic, but every reader of the Operation Log and the Part Registry relies on one Part in one Table.
- **Two Streams from the Staging Table**, one for valid records and one for the others, would read and check everything twice, and need both positions before anything is retired.
- **Rejections in the `source` of the insert** would commit with the rows, but the Operation Log is kept in memory, and no Query reads it.
- **Deleting retired Parts** needs to know that no Snapshot or other Stream still reads them. That is left to whatever deletes merged Parts one day.
- **An HTTP framework** would bring an async runtime for one endpoint.

## Consequences

- `202` means saved, not valid. A client looks for its ID among the rejected records.
- Retired Parts stay on disk, one for each record.
- Each request is an Operation that waits for the disk. High volumes belong in a broker.
- An older pipedb cannot read `streams.jsonl` once it has a `staged` Stream, and does not start its Server.
- Which records fit must not change between versions while a batch is half recorded: a record rejected by one could then also be inserted by the next.
