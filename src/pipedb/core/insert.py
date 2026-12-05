"""Validate and insert statement rows as a single Part."""

from collections.abc import Sequence
from contextlib import suppress
from pathlib import Path

from pipedb.core.part import Part
from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType, validate
from pipedb.errors import SchemaError, TableNotFoundError, ValidationError


def insert_from_statement(
    data_dir: Path,
    system: SystemTables,
    table_name: str,
    columns: Sequence[str],
    values: Sequence[Sequence[object]],
) -> int:
    table = next(
        (entry for entry in system.committed_tables() if entry["table"] == table_name), None
    )
    if table is None:
        raise TableNotFoundError(f"Table {table_name!r} does not exist")

    schema = table["columns"]
    positions = {name: index for index, name in enumerate(columns)}
    if len(positions) != len(columns) or positions.keys() != {name for name, _ in schema}:
        raise SchemaError("Insert columns must match the Table columns without duplicates")

    if not values:
        raise ValidationError("Insert requires at least one row")

    ordered_fields = [(positions[name], ColumnType(type_name)) for name, type_name in schema]
    rows = []
    for row in values:
        if len(row) != len(columns):
            raise ValidationError("Row width does not match the insert columns")
        rows.append(
            tuple(validate(row[index], column_type) for index, column_type in ordered_fields)
        )

    op_id = system.next_op_id()
    try:
        system.log.start(op_id, table_name, "insert", source={"kind": "statement"})
        part_id = system.next_part_id()
        path = f"tables/{table_name}/parts/{part_id}"
        system.parts.add_part(part_id, table_name, path, op_id, len(rows))
        Part(data_dir / path, schema).write(table["sort_key"], rows)
        system.parts.set_active(part_id, True)
        system.log.set_status(op_id, "committed")
    except Exception:
        with suppress(Exception):
            system.log.set_status(op_id, "failed")
            system.finish_failed(op_id)
        raise
    return op_id
