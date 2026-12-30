# Every Operation writes one immutable, sorted, columnar Part; data is never deleted

Each insert Operation (a statement insert, or one Chunk of a file load) writes its records as a new immutable Part: a directory with one file per column, sorted by the table's Sort Key (a non-unique ClickHouse-style `ORDER BY`, not a primary key). We chose this over appending to a single per-table file because it is the shape a later LSM merge process needs, and it makes rollback trivial — a failed Operation's Part is simply marked inactive in the Part Registry. Parts are never deleted: inactive Parts stay on disk, and visibility is decided solely by the active flag, which also lets future merges deactivate their source Parts.

## Consequences

- Many small statement inserts produce many small Parts until merging exists, so callers should batch rows per call.
- Disk usage only grows until a deliberate cleanup mechanism is designed.
- Changing the Part layout later means every existing Part needs migrating.

[ADR 0004](0004-merges-replace-parts-with-one-record.md) adds the merge process, which deactivates the Parts it replaces and keeps their files.
