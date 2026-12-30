# SQS messages are deleted after Parts, and a malformed one stays

`ENGINE SQS` reads one Standard or FIFO queue, whose URL is the Stream's source. SQS has no offsets: a message is done when it is deleted, and comes again if it is not deleted within its visibility timeout. The source numbers the messages as they arrive and gives the numbers to the runner as offsets, so that committing the offsets of a batch deletes its messages, after its Part is committed as for [the other engines](0003-streams-commit-offsets-after-parts.md).

A malformed message does not stop the Stream. In Kafka, committing a later offset would skip the record; in SQS, deleting other messages leaves it where it is, for a dead-letter queue or a person. In a FIFO queue it holds back the later messages of its group.

Order in a FIFO queue rests on three rules. SQS hands out no more of a group while some of it is not deleted. A message that cannot be inserted takes those after it in its group with it. And a message is deleted only once those before it in its group are, so that a replay after a crash is always the end of a group.

A message that comes again while the Server runs is known by its message ID. If its row is not inserted yet, only its receipt is replaced; if it is, the message is only deleted. The last 100,000 inserted IDs are kept, in memory.

The AWS SDK makes the requests, on a Tokio runtime that lives on the Stream's own thread. It finds credentials in the environment, AWS's files or the machine's role. Nothing in SQL can name credentials or an endpoint: a request carries the access key's ID and the session token, so it goes only to AWS or to the endpoint in the Server's environment. Of an AWS error only the code is logged, because the message for a wrong signature repeats the request.

## Alternatives considered

- **A client of our own**, as for [RabbitMQ](0005-rabbitmq-streams-with-our-own-client.md). The requests are simple. The credentials are not: roles, SSO and web identity each have a protocol, and expire.
- **Stopping at a malformed message**, as the other engines do. It would protect nothing, as the message stays in either case.
- **Extending the visibility timeout** while an insert is retried. It needs another permission, and a message that comes again does no harm.
- **Saving the inserted IDs with the Part**, for exactly once. As for Kafka, this can be added later without changing the SQL.

## Consequences

- Readers may see rows twice after a crash, for as many messages as were inserted and not deleted.
- One request receives at a time, 10 messages at most, which limits a Stream to about 10 messages per round trip.
- pipedb builds the AWS SDK, Tokio and a TLS library, and the ISC licence is allowed for the latter. The SDK drops old Rust versions quickly: it raised pipedb's `rust-version` from 1.89 to 1.91.1, the oldest that builds its versions without [RUSTSEC-2026-0661](https://rustsec.org/advisories/RUSTSEC-2026-0661).
