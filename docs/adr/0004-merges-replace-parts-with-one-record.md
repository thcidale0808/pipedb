# A merge replaces Parts with one Part Registry record, and keeps what it replaced

The Server merges small Parts of a Table into one sorted Part on a single background thread. The merge is an Operation: it registers the new Part as inactive, writes it without holding the operation lock, and then appends one Part Registry record that activates it and lists the Parts it `replaces`. That one line is the commit point, so a Query or a restart sees the old Parts or the new one. The replaced Parts are no longer Active and their files stay, as ADR 0001 says of every Part, so a Snapshot taken before the merge can still read them.

A merge takes only neighbouring Parts in Snapshot order, and the merged Part takes their place in it, so rows with equal Sort Keys keep their order.

## Alternatives considered

- **One record for each Part, committed by the Operation Log.** An older pipedb would read it correctly once complete, but every reader of the registry would have to check the log to know which records count.
- **Deleting replaced Parts** once no Snapshot holds them would save disk space, at the cost of tracking which scans still read them and of a way back to what was merged.
- **Merging only Parts whose key ranges overlap** would never make a selective Query read more, but would leave Tables filled in key order, such as by a Stream, with ever more small Parts.

## Consequences

- An older pipedb ignores `replaces`, so it must not open a data directory that has been merged.
- A data directory grows with each merge. Nothing removes retired Parts yet.
- Parts are still read whole, so a Query for a few rows of a merged Part reads all of it. The size of a merged Part is capped at 65,536 rows for this reason. Blocks inside column files would remove the cost.
