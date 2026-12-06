"""Write immutable Parts and read them for internal use."""

import os
from collections.abc import Iterable, Sequence
from operator import itemgetter
from pathlib import Path
from typing import TypeVar

from pipedb.core.encoding import read_column, write_column
from pipedb.core.types import ColumnType, validate_identifier
from pipedb.errors import CorruptionError, SchemaError, ValidationError

_Value = TypeVar("_Value")


class Part:
    """An immutable Part at a path, with columns in Table order."""

    def __init__(self, part_dir: str | Path, schema: Sequence[tuple[str, str]]) -> None:
        self._path = Path(part_dir)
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
        self._columns = columns

    def write(
        self, sort_key: Sequence[str], rows: Iterable[Sequence[_Value]]
    ) -> tuple[Sequence[_Value], Sequence[_Value]] | None:
        """Write the Part and return its first and last sorted rows, or None if empty."""
        positions = {name: index for index, name in enumerate(self._columns)}
        if not sort_key or len(set(sort_key)) != len(sort_key):
            raise SchemaError("Sort Key must contain distinct columns")
        try:
            sort_positions = [positions[name] for name in sort_key]
        except KeyError as exc:
            raise SchemaError(f"Unknown Sort Key column {exc.args[0]!r}") from exc

        ordered_rows = list(rows)
        if any(len(row) != len(self._columns) for row in ordered_rows):
            raise ValidationError("Row width does not match the Table schema")

        self._path.mkdir()
        ordered_rows.sort(key=itemgetter(*sort_positions))
        for index, (name, column_type) in enumerate(self._columns.items()):
            path = self._path / f"{name}.col"
            write_column(path, column_type, (row[index] for row in ordered_rows))
            self._fsync(path)
        self._fsync(self._path, os.O_RDONLY | os.O_DIRECTORY)
        self._fsync(self._path.parent, os.O_RDONLY | os.O_DIRECTORY)
        if not ordered_rows:
            return None
        return ordered_rows[0], ordered_rows[-1]

    def read(self) -> list[tuple[int | float | str | bool, ...]]:
        """Read the Part in Table column order for internal use."""
        columns = []
        for name, expected_type in self._columns.items():
            path = self._path / f"{name}.col"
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

    @staticmethod
    def _fsync(path: Path, flags: int = os.O_RDONLY) -> None:
        fd = os.open(path, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
