"""Validate and insert rows from statements and CSV files."""

import csv
from collections.abc import Sequence
from contextlib import suppress
from itertools import islice
from pathlib import Path

from pipedb.core.part import Part
from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType, is_row, validate
from pipedb.errors import CsvInsertError, SchemaError, TableNotFoundError, ValidationError


def insert_from_statement(
    data_dir: Path,
    system: SystemTables,
    table_name: str,
    columns: Sequence[str],
    values: Sequence[Sequence[object]],
) -> int:
    table = _get_table(system, table_name)
    ordered_fields = _ordered_fields(table, columns)

    if not values:
        raise ValidationError("Insert requires at least one row")

    rows = []
    for row in values:
        if not is_row(row):
            raise ValidationError(f"Row must be a tuple or list, got {type(row).__name__}")
        if len(row) != len(columns):
            raise ValidationError("Row width does not match the insert columns")
        rows.append(
            tuple(validate(row[index], column_type) for index, column_type in ordered_fields)
        )

    return _commit_rows(data_dir, system, table, rows, {"kind": "statement"})


def insert_from_file(
    data_dir: Path,
    system: SystemTables,
    table_name: str,
    path: Path,
    file_type: str,
    chunk_size: int,
) -> list[int]:
    if file_type != "csv":
        raise ValueError(f"Unsupported file type: {file_type!r}")
    if chunk_size < 1:
        raise ValueError("Chunk size must be at least 1")

    table = _get_table(system, table_name)
    path = path.absolute()
    op_ids: list[int] = []
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        try:
            columns = next(reader, [])
        except (csv.Error, UnicodeError) as exc:
            raise SchemaError("Could not read CSV header") from exc
        ordered_fields = _ordered_fields(table, columns)

        start = 0
        while True:
            chunk = len(op_ids)
            rows = []
            try:
                for record in islice(reader, chunk_size):
                    if len(record) != len(columns):
                        raise ValidationError("Row width does not match the insert columns")
                    rows.append(tuple(parse(record[index], kind) for index, kind in ordered_fields))
            except ValidationError as exc:
                raise CsvInsertError(
                    exc.message,
                    op_ids=op_ids,
                    chunk=chunk,
                    row=start + len(rows) + 1,
                    code=exc.code,
                ) from exc
            except (csv.Error, UnicodeError, OSError) as exc:
                raise CsvInsertError(
                    "Could not read CSV Chunk", op_ids=op_ids, chunk=chunk
                ) from exc

            if not rows:
                return op_ids

            end = start + len(rows)
            source = {"kind": "csv", "path": str(path), "chunk": chunk, "rows": [start, end]}
            try:
                op_id = _commit_rows(data_dir, system, table, rows, source)
            except Exception as exc:
                raise CsvInsertError(
                    "Could not commit CSV Chunk", op_ids=op_ids, chunk=chunk
                ) from exc
            op_ids.append(op_id)
            start = end


def _get_table(system: SystemTables, table_name: str) -> dict:
    table = next(
        (entry for entry in system.committed_tables() if entry["table"] == table_name), None
    )
    if table is None:
        raise TableNotFoundError(f"Table {table_name!r} does not exist")

    return table


def _ordered_fields(table: dict, columns: Sequence[str]) -> list[tuple[int, ColumnType]]:
    schema = table["columns"]
    positions = {name: index for index, name in enumerate(columns)}
    if len(positions) != len(columns) or positions.keys() != {name for name, _ in schema}:
        raise SchemaError("Insert columns must match the Table columns without duplicates")

    return [(positions[name], ColumnType(type_name)) for name, type_name in schema]


def _commit_rows(
    data_dir: Path,
    system: SystemTables,
    table: dict,
    rows: list[tuple[int | float | str | bool, ...]],
    source: dict,
) -> int:
    table_name = table["table"]
    schema = table["columns"]
    op_id = system.next_op_id()
    try:
        system.log.start(op_id, table_name, "insert", source=source)
        part_id = system.next_part_id()
        path = f"tables/{table_name}/parts/{part_id}"
        system.parts.add_part(part_id, table_name, path, op_id, len(rows))
        sort_key = table["sort_key"]
        endpoints = Part(data_dir / path, schema).write(sort_key, rows)
        assert endpoints is not None
        first, last = endpoints
        positions = {name: index for index, (name, _) in enumerate(schema)}
        sort_positions = [positions[name] for name in sort_key]
        stats = {
            "min": [first[index] for index in sort_positions],
            "max": [last[index] for index in sort_positions],
        }
        system.parts.set_active(part_id, True, stats=stats)
        system.log.set_status(op_id, "committed")
    except Exception:
        with suppress(Exception):
            system.log.set_status(op_id, "failed")
            system.finish_failed(op_id)
        raise
    return op_id


def parse(text: str, column_type: ColumnType) -> int | float | str | bool:
    """Parse and validate a CSV field for the given column type."""
    if not isinstance(text, str) or not text:
        raise ValidationError("Expected a non-empty CSV field")

    value: object = text
    try:
        if column_type is ColumnType.INT:
            value = int(text)
        elif column_type is ColumnType.FLOAT:
            value = float(text)
        elif column_type is ColumnType.BOOL:
            token = text.lower()
            if token not in ("true", "false"):
                raise ValidationError("Expected true or false in a CSV field")
            value = token == "true"
    except ValueError as exc:
        raise ValidationError(f"Invalid {column_type} CSV field") from exc

    return validate(value, column_type)
