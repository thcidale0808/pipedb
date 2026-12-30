# Streams commit offsets after Parts, and never skip a record

A Stream is a saved definition, in `_system/streams.jsonl`, that the Server runs on its own thread. It inserts a batch of records as one Part and only then commits their offsets to Kafka. A record is therefore inserted at least once: a crash between the two inserts the batch again. A record that does not fit the Table stops the Stream in front of it.

The definition keeps what every engine has (name, Table, source) apart from the engine's own options, so that another source can be added without changing the Kafka ones. [RabbitMQ](0005-rabbitmq-streams-with-our-own-client.md) is the second, and [SQS](0008-sqs-messages-are-deleted-after-parts.md) the third.

## Alternatives considered

- **Exactly once, by saving offsets with the Part.** The Part and its offsets would have to commit in one step, which means new fields in the Operation Log and recovery, and offsets that Kafka's own tools cannot see or reset. It can be added later without changing the SQL.
- **Committing offsets before the insert** loses records on a crash.
- **Skipping bad records, or setting them aside in another topic**, keeps a Stream running but loses rows without anyone asking for it. Stopping is safe to change later; skipping is not safe to undo.

## Consequences

- Readers may see rows twice after a crash.
- One bad record stops a Stream until someone moves its consumer group past it and restarts the Server.
- Batches are cut by size or age, so a slow topic makes many small Parts until merging exists.
- pipedb now builds librdkafka from source, which needs a C compiler and `make`, and CMake on macOS: librdkafka's own `configure` cannot cross-compile between the two Apple targets.
