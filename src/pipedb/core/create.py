"""Validate and create a Table."""

from contextlib import suppress
from pathlib import Path

from pipedb.core.system import SystemTables, sync_directory
from pipedb.core.types import ColumnType, validate_identifier
from pipedb.errors import SchemaError, TableExistsError


def create_table(
    data_dir: Path,
    system: SystemTables,
    name: str,
    columns: list[tuple[str, str]],
    sort_key: list[str],
) -> int:
    validate_identifier(name)
    if system.main.contains_table(name):
        raise TableExistsError(f"Table {name!r} already exists")

    column_names: set[str] = set()
    for column_name, type_name in columns:
        validate_identifier(column_name)
        if column_name in column_names:
            raise SchemaError(f"Duplicate column {column_name!r}")
        try:
            ColumnType(type_name)
        except ValueError as exc:
            raise SchemaError(f"Unknown column type {type_name!r}") from exc
        column_names.add(column_name)

    if not sort_key:
        raise SchemaError("Sort Key must contain at least one column")
    key_names: set[str] = set()
    for column_name in sort_key:
        validate_identifier(column_name)
        if column_name not in column_names:
            raise SchemaError(f"Unknown Sort Key column {column_name!r}")
        if column_name in key_names:
            raise SchemaError(f"Duplicate Sort Key column {column_name!r}")
        key_names.add(column_name)

    op_id = system.next_op_id()
    path = f"tables/{name}"
    parts_dir = data_dir / path / "parts"
    system.log.start(op_id, name, "create")
    try:
        system.main.add_table(name, columns, sort_key, path, op_id)
        parts_dir.mkdir(parents=True, exist_ok=True)
        for directory in (parts_dir, parts_dir.parent, parts_dir.parent.parent, data_dir):
            sync_directory(directory)
        system.log.set_status(op_id, "committed")
    except Exception:
        with suppress(Exception):
            system.log.set_status(op_id, "failed")
            system.finish_failed(op_id)
        raise
    return op_id
