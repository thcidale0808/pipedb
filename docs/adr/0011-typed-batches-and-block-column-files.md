# Operators pass typed Batches, and column files are read in Blocks

Finding one row decodes every column file of its Part, and a Query turns every cell into a `Value` of its own. Two changes remove both costs:

- **Typed Batches.** Operators pass Batches of up to 8,192 rows, held by column in typed arrays. Rows are built only for the output.
- **Column file version 2.** A column file is a directory followed by Blocks of 8,192 rows. A Scan reads the directory, and then only the Blocks that can match.

The new pipedb reads version 1 and version 2, and writes only version 2. Merges upgrade old Parts. An older pipedb refuses the Database when it opens it, before it can return any row.

A Block is a run of consecutive rows of a Part, so Block `b` is the same rows in every column file of that Part. A Batch is the group of rows, held by column, that one Operator passes to the next. All numbers in files are little-endian, and byte ranges are written `[start, end)`, without `end`.

## Typed Batches

```rust
struct Batch {
    rows: usize,                  // at most 8,192
    columns: Vec<Arc<Column>>,    // each holds `rows` values
    selection: Option<Vec<u32>>,  // ascending row numbers; None selects every row
}

struct Column {
    values: Values,
    valid: Option<Bitmap>,        // None: no NULL
}

enum Values {
    Int(Vec<i64>),
    Float(Vec<f64>),
    Bool(Vec<bool>),
    Str(Text),
    WideInt(Text),
}

struct Text {
    offsets: Vec<u64>,            // rows + 1 entries, the first one 0
    bytes: Vec<u8>,               // value i is bytes[offsets[i]..offsets[i + 1]]
}
```

| Values | Column type | Layout and rules |
| --- | --- | --- |
| `Int` | `int` | 8 bytes a value, the whole int64 range |
| `Float` | `float` | 8 bytes a value, always finite; `-0.0` is kept, and equals `0.0` |
| `Bool` | `bool` | 1 byte a value, 0 or 1 |
| `Str` | `str` | UTF-8 bytes end to end, compared by byte, which is code point order |
| `WideInt` | none yet | an integer of any size as decimal digits: an optional `-`, no leading zeros, and `0` for zero |

**Integers wider than 64 bits.** An `int` column holds int64 values, and an insert outside that range keeps failing with `VALUE_INVALID`. Wider integers exist today only as literals and parameters. `WideInt` gives them a column, for results such as a `sum` over `int`, which can be accumulated in an `i128` without overflow. It uses the digits that `Literal::BigInt` already has, so comparisons stay exact and need no new library. One `WideInt` column can hold small values too: reading a value gives `Datum::Int` if it fits in 64 bits, and `Datum::BigInt` otherwise. T32 builds and tests this layout, and the first Operator that returns such a column adds a matching `Value` and its Postgres type. This ADR adds no SQL type.

**NULL.** `valid` has one bit a row, lowest bit first, and 1 means there is a value. The value under a 0 bit is zero or empty and must not be used. Until NULL can be stored (T50), only the Virtual Tables produce it.

### From one Operator to the next

An Operator stays an iterator that its parent pulls from, as in [ADR 0002](0002-sql-and-postgres-wire-compatibility.md). It now yields `Result<Batch>` in place of `Result<Row>`. A Batch is owned by whoever pulled it, and its columns are shared and never changed, so passing one on copies no values. No Operator yields a Batch without selected rows. An error ends the iterator.

| Operator | What it does with a Batch |
| --- | --- |
| `Scan` | Merges the Parts of the Snapshot by Sort Key, then by their order in the Snapshot, as today. It compares the typed Sort Key columns and copies runs of values into a new Batch. Rows of a single Part are passed on without a copy. |
| `VirtualScan` | Turns the computed rows of a Virtual Table into Batches. |
| `Filter` | Evaluates the condition by column, and narrows `selection` to the rows where it is TRUE. It copies no values. |
| `Sort` | Collects its input, sorts row numbers with a stable sort, with NULL as the greatest value as today, and copies the values into new Batches in that order. |
| `Limit` | Shortens the last `selection`, and then stops pulling. |
| `Project` | Picks columns by position. A column named twice is shared, not copied. |

Comparisons keep the rules of `Datum::compare`, such as comparing an int with a float exactly. An `int` column compared with a literal beyond int64 has one answer for every value, given by the literal's sign.

Two rules keep a Scan as lazy as it is now:

- **It yields the rows it has before it reads another Part or Block.** `LIMIT` still stops early, and rows that come before a damaged Block are still returned before the error.
- **It checks that the Database is open** before and after it makes each Batch. The output checks again for every row.

### Where rows are built

Rows are built in one place for Queries: `QueryResult`, above the root Operator. It walks the `selection` of each Batch and makes one `Row` of `Value`s for each selected row, so the Server and `Database::execute` keep their interface. `Database::scan` does the same for library users, whose iterator still yields rows.

Inserts, Streams and today's merges still take rows. They build them from typed columns, in the same way, until a later ticket moves them to Batches.

## Column file version 2

A Part is still a directory, or an S3 prefix, with one `<column>.col` for each column. No file is added to it.

```text
offset 0       header, 64 bytes
offset 64      directory, 128 bytes for each Block
64 + 128 × B   Block 0, Block 1, … Block B-1, with no gaps, to the end of the file
```

Every Block has 8,192 rows except the last one, which has the rest. So `B = ceil(rows / 8,192)`, row `r` is in Block `r / 8,192`, and an empty Part has only a header. The Part Registry already has the row count, so **a reader knows the exact size of the header and directory before its first read**.

**Header**

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | `PDBC`, as in version 1 |
| 4 | 1 | version, 2 |
| 5 | 1 | type code: 1 `int`, 2 `float`, 3 `str`, 4 `bool`, as in version 1; 5 is kept for `WideInt` |
| 6 | 8 | rows in the file |
| 14 | 2 | rows in a full Block, 8,192 |
| 16 | 4 | number of Blocks, `B` |
| 20 | 2 | position in the Sort Key, from 1, or 0 for another column |
| 22 | 2 | size of a directory entry, 128 |
| 24 | 8 | length of the file |
| 32 | 28 | zeros |
| 60 | 4 | CRC-32 of header bytes `[0, 60)` followed by the directory |

**Directory entry**, one for each Block

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 8 | where the Block starts in the file |
| 8 | 8 | its stored length |
| 16 | 8 | its length before compression |
| 24 | 4 | CRC-32 of its stored bytes |
| 28 | 2 | number of NULLs, 0 until T50 |
| 30 | 1 | compression: 0 none, 1 LZ4 block format |
| 31 | 1 | encoding: 1 plain, 2 grouped bytes |
| 32 | 32 | minimum |
| 64 | 32 | maximum |
| 96 | 32 | first value, only in Sort Key columns |

**A bound**, which is a minimum, maximum or first value, is 32 bytes: a kind, a length and 30 bytes of data, padded with zeros. The kind is 0 for absent, 1 for the exact value and 2 for the first 30 bytes of a longer `str`. The data is the value as a Block holds it, without the length that a `str` or `WideInt` has there. A `WideInt` over 30 characters has no bound, because its digits do not sort as bytes. Fixed sizes let a writer leave room for the directory, write Blocks as they are ready and fill the directory in last, which T39 needs.

A cut bound can only make a reader read more. As a minimum or first value it sorts at or before the real one. As a maximum, it rules out only values whose first 30 bytes sort after it.

### Encoding, compression and checksums

Before compression, a Block with `n` rows holds:

| Type | Plain encoding |
| --- | --- |
| `int`, `float` | `n` values of 8 bytes |
| `bool` | `n` bytes, 0 or 1 |
| `str`, `WideInt` | `n` lengths of 4 bytes, then the bytes of all the values |

**Grouped bytes**, for `int` and `float`, has the same bytes in another order: the first byte of every value, then the second byte of every value, up to the eighth. Similar numbers share most of their bytes, so this compresses far better. The writer compresses each `int` and `float` Block both ways with LZ4 and keeps the smallest of the two and the plain, uncompressed bytes. For the other types it chooses between plain with and without LZ4.

Each cell is the size against the plain bytes, and the best time to decode 1M values on an M4 Pro in Blocks of 8,192 rows, over three runs. Single runs took up to about twice as long.

| 1M values | zlib, as in v1 | LZ4, plain | LZ4, grouped |
| --- | --- | --- | --- |
| increasing ints | 19.0%, 5.5 ms | 50.0%, 1.9 ms | **1.0%, 2.7 ms** |
| timestamps in µs | 39.3%, 12.4 ms | 67.3%, 2.1 ms | **34.2%, 3.7 ms** |
| random ints below 5,000 | 29.6%, 7.8 ms | 46.5%, 2.0 ms | **25.5%, 2.6 ms** |
| random floats | 94.1%, 19.3 ms | 100.4%, 0.2 ms | **88.0%, 2.8 ms** |
| floats with two decimals | 40.7%, 9.8 ms | **59.2%, 2.0 ms** | 88.1%, 3.0 ms |

SQLite takes 25 ms to filter 1M rows on a column outside the key. zlib alone would spend more than that on a timestamp key and a random float column.

The checksum is the CRC-32 of zlib and gzip, which `flate2`, already a dependency, provides. It covers the stored bytes, and is checked before they are decompressed. LZ4 needs one new dependency, `lz4_flex`, which is written in Rust.

### Which Blocks a Scan reads

The first values in the Sort Key columns are the **sparse index**: entry `b` of each, side by side, gives the Sort Key of the first row of Block `b`. Rows are sorted, so Block `b` holds keys from its own first key up to the first key of Block `b + 1`. For the last Block, the maximum in the Part Stats is the upper end, or there is none if the Part has no Part Stats.

The planner turns the `AND`ed comparisons of a condition into a range of keys: equality on leading Sort Key columns, then a range on the next one. A Scan then:

1. **Searches the sparse index** for the Blocks whose keys meet that range. A Block is kept if its first key is at or before the upper end, and the next Block's first key is at or after the lower end. At or after, because equal keys can cross into the next Block. Keys are compared up to the last column in the range, or up to a cut value, which counts as equal if its bytes match.
2. **Drops Blocks by minimum and maximum**, for every column that one of the `AND`ed comparisons compares with a constant. A comparison under `OR` or `NOT` drops nothing.
3. **Reads the Blocks that are left**, for every column that the Query needs.

`Filter` still checks every row, so a Block that was kept needlessly costs time and never changes a result.

### Reading from S3

Objects never change once written, so ranges read at different times fit together.

- **First request, one for each column:** the header and directory, or 64 KiB if that is more. A small file, or a small version 1 file, therefore still takes one request.
- **Next requests:** the ranges of the kept Blocks. Ranges at most 1 MiB apart are joined, up to 8 MiB a request. Reading a gap of that size is cheaper than another request.

An object whose size is not the one in its header is damage. If the first request shows a version 1 file, the next one brings the rest of it. Local files are read with the same ranges, without the 64 KiB minimum and without joining over gaps.

### When a Block is damaged

The Query fails with `DATA_CORRUPT`, and the message has the file and, if there is one, the Block. pipedb does not skip the Block, return part of it, try again or repair it, and the Part stays Active.

| Damage | Found | Effect |
| --- | --- | --- |
| Header or directory: magic, version, checksum, or a type, row count, Block count or length that does not fit | before any Block of the file is read | every Query that needs the column in this Part fails |
| Block checksum, or bytes that do not decode to the right number of valid values | when the Block is read | Queries that read the Block fail; those that skip it succeed |
| Missing file | at the first read | every Query that needs the column in this Part fails |

A client may already have rows from earlier Blocks when the error arrives, as it can today with earlier Parts. The statement still ends in an error, so those rows are not a complete result.

A merge reads every Block of its inputs. If one is damaged, the merge fails before it publishes anything, and its inputs stay Active. A merge can thus never write damage into a new file with a good checksum.

Values are checked as in version 1: finite floats, `bool` bytes of 0 or 1, valid UTF-8, and no bytes left over.

### Room for NULL and new types

- **NULL (T50).** A Block with NULLs starts, before encoding, with a bitmap of `ceil(n / 8)` bytes in the layout of `valid`; the values follow, zero or empty where the bit is 0. Only the values are grouped. Minimum and maximum ignore NULL, and are absent if every value is NULL. No comparison with a constant can match such a Block, and the number of NULLs answers `IS NULL`. Sort Key columns stay `NOT NULL`, so the sparse index does not change.
- **New types.** A type gets a new code and one of the layouts above. A timestamp (T51) can be an int64 of microseconds in UTC, with the layout of `int`, and JSON can use that of `str`.
- **New encodings and compressions** get a new code, chosen Block by Block.

Each of these raises the format number described next when it is first used, so that older versions refuse the Database. A code that a reader does not know is therefore damage, never a newer file.

## Old and new versions

### An older pipedb fails when it opens the Database

The version byte in a column file is not enough. An older pipedb stops at a version 2 file with `[DATA_CORRUPT] Invalid column file header`, but only when its Scan reaches that Part, after it has returned rows of others. A pipedb from before merges is worse: it ignores `replaces`, so it reads the replaced Parts and the merged one, and [returns rows twice](0004-merges-replace-parts-with-one-record.md).

`_system/recovery.json` stops both. Every version reads it when it opens a Database, before any Query, and every Operation replaces it atomically before it appends to the Operation Log. Its contents move one level down:

```text
format 1  {"next_op_id": 7, "next_part_id": 6, "entries": {}}
format 2  {"format": 2, "state": {"next_op_id": 7, "next_part_id": 6, "entries": {}}}
```

An older version finds no counters at the top and fails to open the Database:

```text
[DATA_CORRUPT] <data directory>/_system/recovery.json: invalid recovery counters
```

The message cannot be better, because that code is already released. Nothing is damaged, and the new version opens the Database as before.

On S3, the Root Object also gets `"format": 2`. An older version already checks that number and answers `[VALUE_INVALID] <url> has format 2, which this version of pipedb does not read`. With storage `s3`, the recovery state is inside the Root Object, so both change in one write. With storage `hybrid`, `recovery.json` changes first and the Root Object at the write that comes before the commit; between the two, `recovery.json` already stops an older version.

**When the format changes.** The new pipedb opens a Database of either format. Opening and reading do not change the format. The first Operation of any kind does, in the write of `recovery.json` that it makes anyway. From then on the format is never lowered. So the Part Registry of a Database that an older pipedb still opens never names a version 2 file, even after a crash. With storage `s3`, column files are uploaded before the Root Object is written, so a crash between the two can leave version 2 objects that nothing names, and the format unchanged. A later pipedb raises the number in the same way, and a version that knows `format` refuses a higher one with the `VALUE_INVALID` message above.

This was tried with three older versions. The Database had four Parts of 50,000 rows in all, and a merge had replaced them with a fifth:

| Version | Without the new format | With it |
| --- | --- | --- |
| Rust, commit 71aa9c1 | right rows. In an unmerged copy with the version byte 2 in one Part, 12,001 rows and then the error | fails to open |
| Rust, before merges (4d4fd69^) | **every row twice** | fails to open |
| the last Python version (7c0bf7b^) | not queried | fails to open |

Both Rust versions left every file in the data directory unchanged except `LOCK`, which was not compared.

### Commits and Snapshots do not change

The Part Registry gets no new field, and the format number commits nothing.

- An insert still commits with its `committed` record in the Operation Log, and a merge with the one Part Registry record that has `replaces`.
- Column files are still written and synced before that record, while their Part is inactive.
- A Snapshot is still the set of Active Parts when the Query starts. Files never change, so it can hold both versions, and a Query keeps reading the Parts that a merge replaces meanwhile.

| Crash during a merge | At the next start |
| --- | --- |
| before the new `recovery.json` is durable, which with storage `s3` is when the Root Object is written | nothing has happened, apart from objects that nothing names; the format is unchanged |
| after that, before the `replaces` record | the merge has failed and its inputs are Active; the format is 2 |
| after the `replaces` record | the merge has committed, and its Part is Active |

### Opening an old Database, and upgrading it

Opening reads the System Tables and no column file, as today. The version of a file is found from its first bytes, when a Scan first reads it, so one Part can be version 1 and the next version 2.

A version 1 file has no directory, so it is read and decoded whole, into typed arrays. The Scan then treats it as Blocks of 8,192 rows in memory. It takes their first keys from the decoded Sort Key columns and drops Blocks by key as above. From there on, both versions are the same Batches.

A merge reads either version and writes version 2. That is the only upgrade: no file is rewritten in place, and nothing is migrated at the start. A Part that the merge policy leaves alone, such as one over half the row limit, can stay in version 1 for good, so support for reading version 1 is permanent.

## A lookup, traced

The Table is `events (id BIGINT, kind TEXT, ms DOUBLE PRECISION) ORDER BY (id)`. Row `n`, counted from 0 in insert order, has `id = n` for `n < 20,000` and `n - 8,000` after that, `kind` = `view`, `click` or `buy` for `n mod 3` = 0, 1 or 2, and `ms = n / 4`. An old pipedb wrote Part 1, and the new one wrote the others:

| Part | Version | Rows | `id` |
| --- | --- | --- | --- |
| 1 | 1 | 20,000 | 0 to 19,999 |
| 2 | 2 | 10,000 | 12,000 to 21,999 |
| 3 | 2 | 10,000 | 22,000 to 31,999 |
| 4 | 2 | 10,000 | 32,000 to 41,999 |

The Query is `SELECT kind, ms FROM events WHERE id = 12345`. The Sort Key is not unique, and two rows match: `(view, 3086.25)` in Part 1 and `(buy, 5086.25)` in Part 2. The byte counts below come from a prototype of this layout, with `lz4_flex` 0.11.7, and from version 1 files written by pipedb. Another LZ4 version may give other lengths.

### Before the merge, with both versions

1. **Plan.** The Snapshot has four Parts. Their Part Stats rule out Parts 3 and 4, and nothing of them is read.
2. **Part 1, version 1.** All three files are read whole: `id.col` `[0, 30314)`, `kind.col` `[0, 918)` and `ms.col` `[0, 26085)`. They decode to 20,000 rows, or three Blocks in memory with the first keys 0, 8,192 and 16,384. Only Block 1 can hold 12,345.
3. **Rows before Part 2.** Part 2 starts at key 12,000, so the Scan yields the rows of Part 1 up to there before it reads Part 2: 3,809 rows with `id` 8,192 to 12,000. The two rows with `id` 12,000 are equal, and the one of the earlier Part comes first. `Filter` selects none of the 3,809.
4. **Part 2, version 2.** The directory is `[0, 320)` in each file. The first keys are 12,000 and 20,192, so Block 0 is read and Block 1 is skipped:

   | File | Read | Skipped |
   | --- | --- | --- |
   | `id.col` | `[0, 320)`, `[320, 981)` | `[981, 1342)` |
   | `kind.col` | `[0, 320)`, `[320, 615)` | `[615, 710)` |
   | `ms.col` | `[0, 320)`, `[320, 1665)` | `[1665, 2793)` |

5. **Merge of the two Parts.** Both are now `Int`, `Str` and `Float` columns. The Scan yields a Batch of 8,192 rows, in which the rows with `id` 12,345 are 689, from Part 1, and 690, from Part 2.
6. **`Filter`** sets `selection` to `[689, 690]`. It drops the last Batch, of 4,383 rows, because nothing in it matches.
7. **`Project`** passes on the `kind` and `ms` columns, still with 8,192 values and the same `selection`.
8. **Rows.** `QueryResult` reads positions 689 and 690 and builds two rows: `(view, 3086.25)` and `(buy, 5086.25)`.

The Scan read 60,578 bytes: 57,317 of version 1, and 3,261 of version 2.

### After the merge, all version 2

The default merge policy picks all four Parts. The new Part 5 has 50,000 rows in 7 Blocks, and one record makes it Active and retires the others. A Query that started earlier still reads Parts 1 to 4.

The directory is `[0, 960)` in each file. The first keys are 0, 8,192, 14,192, 18,288, 24,768, 32,960 and 41,152, so only Block 1 can hold 12,345:

| File | Read | Skipped |
| --- | --- | --- |
| `id.col` | `[0, 960)`, `[1617, 2755)` | `[960, 1617)`, `[2755, 6395)` |
| `kind.col` | `[0, 960)`, `[1255, 1569)` | `[960, 1255)`, `[1569, 2833)` |
| `ms.col` | `[0, 960)`, `[2302, 5217)` | `[960, 2302)`, `[5217, 16685)` |

The Block becomes one Batch, without a copy. `Filter` selects rows 4,498 and 4,499, `Project` passes on two columns, and `QueryResult` builds **the same two rows in the same order**. The Scan read 7,247 bytes. With version 1 files, the merged Part takes 133,154, which is all of it.

On S3, each of these files is smaller than 64 KiB, so the first request brings all of it, and the lookup takes three requests. In a bigger file the second request would be the range of the Block, such as `bytes=1617-2754` for `id.col`.

With one bit changed in Block 1 of `id.col`, the prototype's lookup of 12,345 failed on the checksum, and a lookup of 30,000, which reads Block 4, still worked. Changing a bit in any one of the 960 bytes before the Blocks was always found.

## Alternatives considered

**For Batches**

- **Arrow's arrays and kernels** are well tested, but they are a large dependency for four types, and pipedb compares ints and floats by rules of its own.
- **Whole Parts as Batches** need no Block in the code, but `LIMIT` would decode a Part to return one row, and memory would grow with the Part.
- **Copying the selected rows in `Filter`**, in place of a `selection`, makes later Operators simpler. It copies columns that `Limit` or `Project` may then drop.
- **`i128` for wide integers** is faster than digits, but literals have no size limit, and a literal beyond it would need a second form.
- **32-bit offsets for text** save 32 KiB a Batch, but one Block of long strings can pass 4 GiB, and Batches would have to be split for it.

**For the file**

- **A directory at the end of the file**, as in Parquet, can hold statistics of any length. A reader must then find it from the end, and tell version 1 files apart in another way. The row count in the Part Registry makes a directory at the start readable in one exact request.
- **One index file for the Part** would keep Sort Keys together. It adds a file to write, sync, upload and delete, while a Scan opens the Sort Key columns anyway.
- **Parquet itself** has tools and readers. It would bring a large dependency and many encodings to support, and its files would still need a rule for older versions.
- **zlib in Blocks** needs no new dependency, but is 2 to 7 times slower to decode in the measurements above. **zstd** was not measured; its library is C, and a code for it can be added later.
- **Blocks of a fixed number of bytes** make reads even, but a row would be in different Blocks in different columns, and each column would need an index of rows.

**For older versions**

- **Only the version byte** gives an error in the middle of a result, or rows twice, as shown above.
- **A record in the Part Registry that older versions reject** also works, but they read the registry only at the first Query, and could have inserted before that.
- **Rewriting every Part at the first start** would remove version 1, at the cost of a long start and twice the space.

## Consequences

- **The upgrade is one way.** After the first Operation of the new version, an older pipedb cannot open the Database. Whoever wants to go back needs a copy from before.
- **T34 also changes `system.rs` and the Root Object**, for the format number, and `bucket.rs` and `files.rs`, for range reads. The plan lists only `encoding.rs`, `part.rs` and `merge.rs` for it. The format number must be in place in the same release as the first version 2 file, or earlier.
- **Tiny Parts get bigger**: a header and one directory entry are 192 bytes a column, so an insert of one row writes 200 bytes for an `int`, most of them overhead. The small-write log is meant for such inserts.
- **Damage is found later.** A damaged Block stays unnoticed until something reads it. Nothing checks whole files in the background.
- **A full read does a little more work** for checksums and directories, and a merge compresses numbers twice.
- **Block reads make bigger Parts cheap to query**, so T39 can raise the limit of 65,536 rows, once merges work Block by Block.
- `EXPLAIN ANALYZE` will count rows by the Batch, so a Scan under a `LIMIT` shows more rows than before. Its bytes are those actually read.
- The Query path now checks that a column file has the type that the Catalog says, which it did not do before. A mismatch is `DATA_CORRUPT`.
