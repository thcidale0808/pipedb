"""Read a Snapshot of Parts in Sort Key order."""

from collections.abc import Callable, Iterator, Sequence
from heapq import heapify, heappop, heapreplace
from pathlib import Path

from pipedb.core.encoding import read_column
from pipedb.errors import CorruptionError, SchemaError

_Row = tuple[int | float | str | bool, ...]


def scan_parts(
    data_dir: Path,
    table: dict,
    snapshot: Sequence[dict],
    columns: Sequence[str] | None,
    on_read: Callable[[int], None] | None = None,
) -> Iterator[_Row]:
    """Validate the projection immediately and defer reading the Snapshot.

    A Part is read whole, but only once the merge reaches its first row. A Part without stats
    is read before the first row, because its first Sort Key is unknown. ``on_read`` is called
    after each Part is read, with the size in bytes of the column files read from it.
    """
    schema = [name for name, _ in table["columns"]]
    projection = tuple(schema if columns is None else columns)
    requested = set(projection)
    if not projection or len(requested) != len(projection) or requested.difference(schema):
        raise SchemaError("Scan requires distinct columns from the Table")

    sort_key = tuple(table["sort_key"])
    needed = tuple(dict.fromkeys((*sort_key, *projection)))
    positions = {name: index for index, name in enumerate(needed)}
    output_positions = tuple(positions[name] for name in projection)
    key_width = len(sort_key)

    parts = [
        (
            tuple(part["stats"]["min"]) if part.get("stats") else None,
            _read_rows(data_dir / part["path"], needed, part["row_count"], on_read),
        )
        for part in snapshot
    ]
    rows = _merge_parts(parts, key_width)
    return (tuple(row[index] for index in output_positions) for row in rows)


def _merge_parts(parts: list[tuple[_Row | None, Iterator[_Row]]], key_width: int) -> Iterator[_Row]:
    """Merge Parts, each given as its smallest Sort Key (if known) and its sorted rows.

    Equal keys keep the order of ``parts``. Like ``heapq.merge``, except that a Part stays
    unread while its smallest Sort Key is greater than that of the next row to yield.
    """
    # Entries are (Sort Key, Part index, next row). The row is None until the Part is read; its
    # entry then reaches the top exactly when its first row is due.
    heap: list[tuple[_Row, int, _Row | None]] = []
    for index, (smallest, rows) in enumerate(parts):
        row = None
        if smallest is None:
            row = next(rows, None)
            if row is None:
                continue
            smallest = row[:key_width]
        heap.append((smallest, index, row))
    heapify(heap)

    while len(heap) > 1:
        _, index, row = heap[0]
        if row is not None:
            yield row
        row = next(parts[index][1], None)
        if row is None:
            heappop(heap)
        else:
            heapreplace(heap, (row[:key_width], index, row))
    for _, index, row in heap:
        if row is not None:
            yield row
        yield from parts[index][1]


def _read_rows(
    path: Path,
    columns: tuple[str, ...],
    row_count: int,
    on_read: Callable[[int], None] | None,
) -> Iterator[_Row]:
    values = []
    for name in columns:
        column_path = path / f"{name}.col"
        try:
            _, column = read_column(column_path)
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError) as exc:
            # Only a missing column file or invalid path is treated as filesystem corruption.
            raise CorruptionError(f"Missing or invalid column file {column_path}") from exc
        if len(column) != row_count:
            raise CorruptionError(f"Column row count does not match the Part in {column_path}")
        values.append(column)
    if on_read is not None:
        on_read(sum((path / f"{name}.col").stat().st_size for name in columns))
    yield from zip(*values, strict=True)
