# Streams between Tables read the Operation Log, and commit their progress with the rows

`CREATE STREAM s INTO b FROM a` copies every row inserted into Table `a` from then on into `b`, exactly once. It is change data capture with the Operation Log as the log of changes.

An insert takes its Operation ID and commits under one hold of the operation lock, so inserts commit in the order of their IDs. The Stream's position is one number, the last Operation copied. It starts at the last Operation before `CREATE STREAM`, taken under the same lock and saved with the definition, so an insert that runs at the same time is on one side of it or the other.

The Stream reads each insert from the Part that insert wrote. [Merges](0004-merges-replace-parts-with-one-record.md) keep the Parts they replace, so unread rows survive any number of them, and a merge is another kind of Operation, so its Part is never taken for new rows.

A batch is an ordinary insert into `b`, whose Operation has the `source` `{"kind": "stream", "stream": s, "after": x, "through": y}`. The record that commits the rows therefore also commits the position. On a start, and after any error, the Stream reads its position from its last committed batch. There is no other checkpoint that could disagree.

The operation lock is held to choose a batch, and again to insert it, as for any insert. Reading Parts, waiting and trying again happen without it.

An insert that could be marked neither committed nor failed is marked failed before the Stream goes past it or tries its own batch again. Otherwise the next start could find it committed after all.

## Alternatives considered

- **Inserting into both Tables in one Operation** would make every insert into `a` wait for `b`, and fail with it.
- **A change log of its own** would write each row once more, and need a commit that spans two files.
- **A file with each Stream's position** can be saved only before or after the rows, so a crash in between loses or repeats a batch.
- **Comparing the Active Parts** with those seen before cannot tell a merged Part from new rows.
- **Copying the rows from before the Stream** is left for a separate decision.

## Consequences

- Retired Parts are now read by Streams as well as by old Snapshots. Whatever deletes them one day has to keep those that a Stream has not copied.
- A Table takes one insert's rows whole, so a very big insert into `a` is as big an insert into `b`.
- A Stream that cannot insert falls behind without limit, and never holds back its source.
- Inserts must keep committing in the order of their Operation IDs. Writing their Parts outside the operation lock would need another cursor.
- An older pipedb cannot read `streams.jsonl` once it has a Stream from a Table, and does not start its Server.
