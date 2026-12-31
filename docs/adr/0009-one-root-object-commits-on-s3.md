# On S3 one conditional write commits, and decides who owns the Database

A Database can keep its Parts on S3 (`hybrid`), or everything (`s3`). In both, one object under its prefix, the Root Object `pipedb.json`, is replaced only with `If-Match` on the ETag this process wrote last. That single rule does two jobs.

**Ownership.** Opening a Database replaces the Root Object with one that names the new Owner and a higher epoch. From then on every write of the old Owner fails, whatever its clock says. The lease only decides when another process may try: it has to watch the Root Object unchanged for a whole lease, by its own clock. The Owner therefore rewrites it every third of a lease.

**Commit, with storage `s3`.** The System Tables are kept in memory, and the Root Object holds all of them, with the recovery state. An insert uploads its column files, appends its records in memory, and replaces the Root Object once. That write publishes the Part, the Operation and, for a Stream from a Table, its progress together. The records are the ones that a data directory has, in the same order, so recovery at the start is the same code. Once the Root Object holds 64 KiB of records they move to segments, immutable objects that it lists.

What a process publishes only ever grows. So a write without an answer needs no special case: after an error the Operation is marked failed in memory, and the next write holds both records, whether the first one arrived or not. If it finds a Root Object it did not expect but with its own token, that was the first one.

**Commit, with storage `hybrid`.** The commit is the record in the data directory, as before. Right before it, the Root Object is replaced to prove that this process is still the Owner. After it, the proof is repeated if it is older than half a lease, and the Operation fails if that does not work. The data directory has the only System Tables, so `_system/storage.json` remembers the epoch it was last opened with, and a copy with an older epoch is refused.

**Parts.** Column files are written with `If-None-Match: *`, and their path ends in the epoch. An old Owner and a new one can use the same Part ID without touching each other's objects.

## Alternatives considered

- **A numbered object for each commit**, created with `If-None-Match`, needs no rewriting, but an old number that was cleaned up could be created again by an old Owner.
- **A lock object beside the data** cannot stop a process that wakes up after its lock was taken from writing. Making the commit itself conditional can.
- **One write to S3 for each System Table record**, as with files, would keep the code the same and take about seven requests for an insert.
- **DynamoDB for the commit** was needed before S3 had conditional writes. Now it would be another service to set up.
- **The AWS SDK**, which SQS Streams use. `object_store` is smaller to use for conditional writes and has a store in memory, on which the tests of ownership run. It finds the credentials of roles, but does not read `~/.aws`.

## Consequences

- A commit costs one more request than its column files, and an insert holds the operation lock for all of them. Uploading columns at the same time would help, and changes nothing about the commit.
- After a crash the next start waits for the lease, 15 seconds.
- A store whose conditional writes are not atomic breaks all of this. `tests/s3_check.sh` races processes for one Database against its emulator.
- The System Tables are in memory twice with storage `s3`, as text and folded.
- Objects of failed inserts and crashes stay until someone deletes them. Whatever deletes retired Parts one day has to run in the Owner.
- An older pipedb does not know `_system/storage.json`, and must not open the data directory of a `hybrid` Database.
