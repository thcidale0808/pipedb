"""Write immutable Parts and read them for internal use."""

import os
from collections.abc import Iterable, Sequence
from operator import itemgetter
from pathlib import Path

from pipedb.core.encoding import read_column, write_column
from pipedb.core.types import ColumnType, validate_identifier
from pipedb.errors import CorruptionError, SchemaError, ValidationError


def _columns(schema: Sequence[tuple[str, str]]) -> dict[str, ColumnType]:
    columns = {}
    for name, column_type in schema:
        validate_identifier(name)
        if name in columns:
            raise SchemaError(f"Duplicate column {name!r}")
        try:
            columns[name] = ColumnType(column_type)
        except ValueError as exc:
            raise SchemaError(f"Unknown column type {column_type!r}") from exc
    if not columns:
        raise SchemaError("A Table must have at least one column")
    return columns


def _fsync(path: Path, flags: int = os.O_RDONLY) -> None:
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_part(
    part_dir: str | Path,
    schema: Sequence[tuple[str, str]],
    sort_key: Sequence[str],
    rows: Iterable[Sequence[object]],
) -> None:
    """Write a new Part from validated, coerced rows in Table column order."""
    part_dir = Path(part_dir)
    columns = _columns(schema)
    positions = {name: index for index, name in enumerate(columns)}
    if not sort_key or len(set(sort_key)) != len(sort_key):
        raise SchemaError("Sort Key must contain distinct columns")
    try:
        sort_positions = [positions[name] for name in sort_key]
    except KeyError as exc:
        raise SchemaError(f"Unknown Sort Key column {exc.args[0]!r}") from exc

    ordered_rows = list(rows)
    if any(len(row) != len(columns) for row in ordered_rows):
        raise ValidationError("Row width does not match the Table schema")

    part_dir.mkdir()
    ordered_rows.sort(key=itemgetter(*sort_positions))
    for index, (name, column_type) in enumerate(columns.items()):
        path = part_dir / f"{name}.col"
        write_column(path, column_type, (row[index] for row in ordered_rows))
        _fsync(path)
    _fsync(part_dir, os.O_RDONLY | os.O_DIRECTORY)
    _fsync(part_dir.parent, os.O_RDONLY | os.O_DIRECTORY)


def read_part(
    part_dir: str | Path, schema: Sequence[tuple[str, str]]
) -> list[tuple[int | float | str | bool, ...]]:
    """Read a Part in Table column order for internal use."""
    part_dir = Path(part_dir)
    columns = []
    for name, expected_type in _columns(schema).items():
        path = part_dir / f"{name}.col"
        try:
            column_type, values = read_column(path)
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError) as exc:
            raise CorruptionError(f"Missing or invalid column file {path}") from exc
        if column_type is not expected_type:
            raise CorruptionError(f"Unexpected column type in {path}")
        if columns and len(values) != len(columns[0]):
            raise CorruptionError(f"Column row count does not match the Part in {path}")
        columns.append(values)
    return list(zip(*columns, strict=True))
