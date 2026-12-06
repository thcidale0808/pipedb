"""Read a Snapshot of Parts in Sort Key order."""

from collections.abc import Iterator, Sequence
from heapq import merge
from pathlib import Path

from pipedb.core.encoding import read_column
from pipedb.errors import CorruptionError, SchemaError

_Row = tuple[int | float | str | bool, ...]


def scan_parts(
    data_dir: Path, table: dict, snapshot: list[dict], columns: Sequence[str] | None
) -> Iterator[_Row]:
    """Validate the projection immediately and defer reading the Snapshot.

    The first next() loads all needed columns from every Part before yielding a row.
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

    parts = (_read_rows(data_dir / part["path"], needed, part["row_count"]) for part in snapshot)
    rows = merge(*parts, key=lambda row: row[:key_width])
    return (tuple(row[index] for index in output_positions) for row in rows)


def _read_rows(path: Path, columns: tuple[str, ...], row_count: int) -> Iterator[_Row]:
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
    yield from zip(*values, strict=True)
