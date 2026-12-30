# RabbitMQ Streams, read with a client of our own

`ENGINE RABBITMQ` reads a RabbitMQ stream over the stream protocol, as a named consumer whose offset the broker stores. That gives it what [Kafka Streams](0003-streams-commit-offsets-after-parts.md) have: records stay after they are read, a new Stream starts at the oldest one, and the offset is stored only after the Part is committed. Both engines share the runner, and differ only behind the `Source` trait.

The client in `src/stream/rabbitmq/` is written for pipedb, on blocking sockets and the standard library. It has only the dozen frames that reading one stream needs.

RabbitMQ does not answer a request to store an offset. The client asks for the offset until the broker returns the one it sent, so that a commit that returned has happened. After a lost connection it drops the records it has not inserted, and resumes from the stored offset rather than from its own position: if the stream was deleted and created again, the old position would skip records.

## Alternatives considered

- **AMQP 0-9-1 queues.** An acknowledged message is gone, so nothing could be replayed, and a malformed one would be requeued for ever or lost.
- **AMQP 0-9-1 on a stream.** The broker does not store offsets for those consumers.
- **The `rabbitmq-stream-client` crate.** Version 0.11 does not read batches that a publisher packed together: it takes one for an unfinished frame, and waits without an error. It does not check the checksum of a chunk. It also brings Tokio and a TLS library into a program that uses threads and plaintext.
- **Saving credentials with the Stream** would put a password in SQL, in `_system/streams.jsonl` and in logs. Until there is a better place for one, only the broker's default user works.

## Consequences

- Readers may see rows twice after a crash, or after a connection is lost between the insert and the stored offset.
- pipedb has a protocol client to maintain. RabbitMQ versions the frames, and version 1 of each is used.
- Batches compressed with Snappy, LZ4 or Zstandard stop the Stream, as a malformed record does.
- RabbitMQ has no command that moves a consumer's offset, so the guide to skip a bad record uses `rabbitmqctl eval`. A test runs it.
