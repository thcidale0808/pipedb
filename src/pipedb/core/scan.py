"""Read a Snapshot of Parts in Sort Key order."""

from collections.abc import Iterator, Sequence
from heapq import heapify, heappop, heapreplace
from pathlib import Path

from pipedb.core.encoding import read_column
from pipedb.errors import CorruptionError, SchemaError

_Row = tuple[int | float | str | bool, ...]


class SnapshotScan:
    """The rows of a Snapshot of one Table, in Sort Key order.

    Creating it checks the projection but reads nothing. Each iteration merges the Parts: a Part
    is read whole, but only once the merge reaches its first row.
    """

    def __init__(
        self,
        data_dir: Path,
        table: dict,
        snapshot: Sequence[dict],
        columns: Sequence[str] | None = None,
    ) -> None:
        schema = [name for name, _ in table["columns"]]
        projection = tuple(schema if columns is None else columns)
        requested = set(projection)
        if not projection or len(requested) != len(projection) or requested.difference(schema):
            raise SchemaError("Scan requires distinct columns from the Table")

        # Read the Sort Key columns first, so that a row's key is its first values.
        sort_key = tuple(table["sort_key"])
        needed = tuple(dict.fromkeys((*sort_key, *projection)))
        self._key_width = len(sort_key)
        self._output_positions = tuple(needed.index(name) for name in projection)
        self._parts = [_PartRows(data_dir, part, needed) for part in snapshot]

    def __iter__(self) -> Iterator[_Row]:
        positions = self._output_positions
        return (tuple(row[index] for index in positions) for row in self._merge())

    def _merge(self) -> Iterator[_Row]:
        """Merge the Parts; rows with equal keys keep the order of the Snapshot.

        Like ``heapq.merge``, except that a Part stays unread while its smallest Sort Key is
        greater than that of the next row to yield. A Part without stats is read before the
        first row, because its smallest Sort Key is unknown.
        """
        # Entries are (Sort Key, Part index, next row). The row is None until the Part is read;
        # its entry then reaches the top exactly when its first row is due.
        heap: list[tuple[_Row, int, _Row | None]] = []
        parts = [iter(part) for part in self._parts]
        for index, rows in enumerate(parts):
            smallest, row = self._parts[index].smallest_key, None
            if smallest is None:
                row = next(rows, None)
                if row is None:
                    continue
                smallest = row[: self._key_width]
            heap.append((smallest, index, row))
        heapify(heap)

        while len(heap) > 1:
            _, index, row = heap[0]
            if row is not None:
                yield row
            row = next(parts[index], None)
            if row is None:
                heappop(heap)
            else:
                heapreplace(heap, (row[: self._key_width], index, row))
        for _, index, row in heap:
            if row is not None:
                yield row
            yield from parts[index]


class _PartRows:
    """The sorted rows of one Part, read from disk when an iteration pulls its first row."""

    def __init__(self, data_dir: Path, part: dict, columns: tuple[str, ...]) -> None:
        self._path = data_dir / part["path"]
        self._row_count = part["row_count"]
        self._columns = columns
        stats = part.get("stats")
        self.smallest_key: _Row | None = tuple(stats["min"]) if stats else None

    def __iter__(self) -> Iterator[_Row]:
        yield from zip(*map(self._read_column, self._columns), strict=True)

    def _read_column(self, name: str) -> list[int | float | str | bool]:
        path = self._path / f"{name}.col"
        try:
            _, column = read_column(path)
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError) as exc:
            # Only a missing column file or invalid path is treated as filesystem corruption.
            raise CorruptionError(f"Missing or invalid column file {path}") from exc
        if len(column) != self._row_count:
            raise CorruptionError(f"Column row count does not match the Part in {path}")
        return column
