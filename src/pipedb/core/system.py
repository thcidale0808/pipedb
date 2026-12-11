"""Persist and fold the Catalog, Operation Log, and Part Registry."""

import json
import os
from collections.abc import Iterator, Sequence
from contextlib import suppress
from copy import deepcopy
from functools import cached_property
from pathlib import Path
from typing import Generic, TypeVar

from pipedb.core.jsonl import JsonlFile
from pipedb.errors import CorruptionError, ValidationError

_Id = TypeVar("_Id", int, str)
_PART_ID_WIDTH = 12

# Filenames for the three System Tables and the recovery file in _system/.
_CATALOG_FILENAME = "catalog.jsonl"
_LOG_FILENAME = "log.jsonl"
_PARTS_FILENAME = "parts.jsonl"
_RECOVERY_FILENAME = "recovery.json"


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class _RecoveryFile:
    """Persist recovery intent before appending to the System Tables."""

    def __init__(self, directory: Path) -> None:
        self.path = directory / _RECOVERY_FILENAME
        self.log_path = directory / _LOG_FILENAME
        self.parts_path = directory / _PARTS_FILENAME

    @staticmethod
    def _append_offset(path: Path) -> int:
        with path.open("rb") as file:
            return JsonlFile._complete_end(file.fileno(), os.fstat(file.fileno()).st_size)

    @staticmethod
    def _records_from(path: Path, offset: int) -> Iterator[dict]:
        with path.open("rb") as file:
            file.seek(offset)
            while line := file.readline():
                if not line.endswith(b"\n"):
                    break
                try:
                    record = json.loads(
                        line.decode("utf-8"), parse_constant=JsonlFile._reject_constant
                    )
                    if not isinstance(record, dict):
                        raise ValueError("Expected a JSON object")
                except ValueError as exc:
                    raise CorruptionError(f"{path}: invalid JSONL at byte {offset}") from exc
                yield record
                offset += len(line)

    def _write(self, state: dict) -> None:
        temporary = self.path.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as file:
            json.dump(state, file, separators=(",", ":"))
            file.flush()
            os.fsync(file.fileno())
        temporary.replace(self.path)
        sync_directory(self.path.parent)

    def read(self) -> dict:
        try:
            with self.path.open(encoding="utf-8") as file:
                state = json.load(file)
        except (FileNotFoundError, ValueError) as exc:
            raise CorruptionError(f"{self.path}: invalid recovery file") from exc

        if not isinstance(state, dict) or not all(
            type(state.get(key)) is int and state[key] >= 1
            for key in ("next_op_id", "next_part_id")
        ):
            raise CorruptionError(f"{self.path}: invalid recovery counters")

        entries = state.get("entries")
        if not isinstance(entries, dict) or any(
            not op_id.isascii()
            or not op_id.isdecimal()
            or op_id.startswith("0")
            or not isinstance(entry, dict)
            or not self._valid_offset(entry.get("log"))
            or not isinstance(entry.get("parts"), dict)
            or any(
                not PartRegistry._is_part_id(part_id) or not self._valid_offset(offset)
                for part_id, offset in entry["parts"].items()
            )
            for op_id, entry in entries.items()
        ):
            raise CorruptionError(f"{self.path}: invalid recovery entry")
        return state

    @staticmethod
    def _valid_offset(offset: object) -> bool:
        return type(offset) is int and offset >= 0

    def bootstrap(self, table_paths: tuple[Path, ...]) -> None:
        if self.path.exists():
            return
        if any(self._append_offset(path) for path in table_paths):
            raise CorruptionError(f"{self.path}: missing recovery file for existing records")
        self._write({"next_op_id": 1, "next_part_id": 1, "entries": {}})

    def start(self, op_id: int) -> None:
        state = self.read()
        entries = state["entries"]
        if str(op_id) not in entries:
            entries[str(op_id)] = {"log": self._append_offset(self.log_path), "parts": {}}
            state["next_op_id"] = max(state["next_op_id"], op_id + 1)
            self._write(state)
        else:
            sync_directory(self.path.parent)

    def add_part(self, op_id: int, part_id: str) -> None:
        state = self.read()
        entry = state["entries"].get(str(op_id))
        if entry is None:
            raise ValidationError(f"Operation {op_id} has no recovery entry")
        if part_id not in entry["parts"]:
            entry["parts"][part_id] = self._append_offset(self.parts_path)
            state["next_part_id"] = max(state["next_part_id"], int(part_id) + 1)
            self._write(state)
        else:
            sync_directory(self.path.parent)

    def clear(self, op_id: int) -> None:
        state = self.read()
        entries = state["entries"]
        if str(op_id) in entries:
            del entries[str(op_id)]
            self._write(state)


class _SystemTable(Generic[_Id]):
    _id_field: str

    def __init__(self, path: str | Path, recovery: _RecoveryFile | None = None) -> None:
        self._file = JsonlFile(path)
        self._recovery = recovery

    @cached_property
    def _records(self) -> dict[_Id, dict]:
        records: dict[_Id, dict] = {}
        for record in self._file.iter_records():
            record_id = record.get(self._id_field)
            if not self._valid_id(record_id):
                raise CorruptionError(f"{self._file.path}: invalid or missing {self._id_field}")
            self._fold(records, record_id, record)
        return records

    def _valid_id(self, record_id: object) -> bool:
        raise NotImplementedError

    def _append(self, record: dict) -> None:
        record_id = record[self._id_field]
        if not self._valid_id(record_id):
            raise ValidationError(f"Invalid {self._id_field}: {record_id!r}")
        record = deepcopy(record)
        self._track_append(record)
        self._file.append(record)
        if (records := self.__dict__.get("_records")) is not None:
            self._fold(records, record_id, record)

    def _fold(self, records: dict[_Id, dict], record_id: _Id, record: dict) -> None:
        records.setdefault(record_id, {}).update(record)

    def _track_append(self, record: dict) -> None:
        pass


class Catalog(_SystemTable[str]):
    """Store Table definitions under their Table names."""

    _id_field = "table"

    def _valid_id(self, record_id: object) -> bool:
        return isinstance(record_id, str) and bool(record_id)

    def _fold(self, records: dict[str, dict], record_id: str, record: dict) -> None:
        if "columns" in record:
            records[record_id] = record.copy()
        else:
            current = records.get(record_id)
            # Replayed cleanup can refer to a Table name that has since been reused.
            if current is None or current.get("op_id") == record.get("op_id"):
                super()._fold(records, record_id, record)

    def contains_table(self, name: str) -> bool:
        record = self._records.get(name)
        return record is not None and record.get("status") != "failed"

    def add_table(
        self,
        table: str,
        columns: Sequence[tuple[str, str]],
        sort_key: Sequence[str],
        path: str,
        op_id: int,
    ) -> None:
        self._append(
            {
                "table": table,
                "columns": [list(column) for column in columns],
                "sort_key": list(sort_key),
                "path": path,
                "op_id": op_id,
            }
        )


class OperationLog(_SystemTable[int]):
    """Store Operations and their latest Status."""

    _id_field = "op_id"

    def _valid_id(self, record_id: object) -> bool:
        return type(record_id) is int and record_id > 0

    def start(self, op_id: int, table: str, operation: str, *, source: dict | None = None) -> None:
        record = {"op_id": op_id, "table": table, "operation": operation, "status": "pending"}
        if source is not None:
            record["source"] = source
        self._append(record)

    def set_status(self, op_id: int, status: str) -> None:
        self._append({"op_id": op_id, "status": status})
        if status == "committed" and self._recovery is not None:
            # The commit is durable. An interrupted cleanup can be retried at startup.
            with suppress(OSError):
                self._recovery.clear(op_id)

    def _track_append(self, record: dict) -> None:
        if self._recovery is not None and "operation" in record:
            self._recovery.start(record["op_id"])


class PartRegistry(_SystemTable[str]):
    """Store Parts, their latest active flags, and Sort Key bounds.

    Fold the records to read registry entries. Individual lines contain updates.
    """

    _id_field = "part_id"

    def _valid_id(self, record_id: object) -> bool:
        return self._is_part_id(record_id)

    @staticmethod
    def _is_part_id(record_id: object) -> bool:
        return (
            isinstance(record_id, str)
            and len(record_id) == _PART_ID_WIDTH
            and record_id.isascii()
            and record_id.isdecimal()
            and record_id != "0" * _PART_ID_WIDTH
        )

    def _fold(self, records: dict[str, dict], record_id: str, record: dict) -> None:
        super()._fold(records, record_id, record)
        if record.get("active") is False:
            records[record_id].pop("stats", None)

    def _track_append(self, record: dict) -> None:
        if self._recovery is not None and "op_id" in record:
            self._recovery.add_part(record["op_id"], record["part_id"])

    def add_part(self, part_id: str, table: str, path: str, op_id: int, row_count: int) -> None:
        self._append(
            {
                "part_id": part_id,
                "table": table,
                "path": path,
                "active": False,
                "stats": None,
                "op_id": op_id,
                "row_count": row_count,
            }
        )

    def set_active(
        self,
        part_id: str,
        active: bool,
        *,
        stats: dict[str, list[int | float | str | bool]] | None = None,
    ) -> None:
        record: dict[str, object] = {"part_id": part_id, "active": active}
        if not active:
            record["stats"] = None
        elif stats is not None:
            record["stats"] = stats
        self._append(record)


class SystemTables:
    """Append to System Tables and load their records on demand for queries."""

    def __init__(self, system_dir: Path) -> None:
        self._system_dir = system_dir
        self._recovery = _RecoveryFile(system_dir)

    @cached_property
    def main(self) -> Catalog:
        return Catalog(self._system_dir / _CATALOG_FILENAME)

    @cached_property
    def log(self) -> OperationLog:
        return OperationLog(self._recovery.log_path, self._recovery)

    @cached_property
    def parts(self) -> PartRegistry:
        return PartRegistry(self._recovery.parts_path, self._recovery)

    @classmethod
    def bootstrap(cls, data_dir: str | Path) -> "SystemTables":
        system_dir = Path(data_dir) / "_system"
        try:
            system_dir.mkdir(parents=True)
        except FileExistsError:
            pass
        else:
            sync_directory(system_dir.parent)
        table_paths = tuple(
            system_dir / filename
            for filename in (_CATALOG_FILENAME, _LOG_FILENAME, _PARTS_FILENAME)
        )
        for path in table_paths:
            try:
                with path.open("xb"):
                    pass
            except FileExistsError:
                pass
        tables = cls(system_dir)
        tables._recovery.bootstrap(table_paths)
        return tables

    def recover(self) -> None:
        """Resolve tracked Operations at startup while holding the data directory lock."""
        state = self._recovery.read()
        entries = state["entries"]
        if entries:
            self._recover_entries(entries)
            entries.clear()
            self._recovery._write(state)

    def finish_failed(self, op_id: int) -> None:
        """Resolve a tracked failed Operation and clear its recovery entry."""
        entries = self._recovery.read()["entries"]
        entry = entries.get(str(op_id))
        if entry is None:
            if self.log._records.get(op_id, {}).get("status") != "failed":
                raise ValidationError(f"Operation {op_id} must be failed before cleanup")
            return
        self._recover_entries({str(op_id): entry}, require_failed=True)
        self._recovery.clear(op_id)

    def _recover_entries(self, entries: dict, *, require_failed: bool = False) -> None:
        log = self._recovery.log_path
        parts = self._recovery.parts_path
        operations: dict[str, dict] = {}
        for record in self._recovery._records_from(
            log, min(entry["log"] for entry in entries.values())
        ):
            op_id = str(record.get("op_id"))
            if op_id in entries:
                operations.setdefault(op_id, {}).update(record)

        if require_failed:
            op_id = next(iter(entries))
            if operations.get(op_id, {}).get("status") != "failed":
                raise ValidationError(f"Operation {op_id} must be failed before cleanup")

        part_offsets = {
            part_id: offset
            for op_id, entry in entries.items()
            if operations.get(op_id, {}).get("status") in ("pending", "failed")
            for part_id, offset in entry["parts"].items()
        }
        active = {}
        if part_offsets:
            for record in self._recovery._records_from(parts, min(part_offsets.values())):
                part_id = record.get("part_id")
                if part_id in part_offsets and "active" in record:
                    active[part_id] = record["active"]

        for op_id, operation in operations.items():
            status = operation.get("status")
            if status == "pending":
                self._append_recovery("log", log, {"op_id": int(op_id), "status": "failed"})
            if status in ("pending", "failed") and operation.get("operation") == "create":
                self.main._append(
                    {"table": operation["table"], "op_id": int(op_id), "status": "failed"}
                )
        for part_id, is_active in active.items():
            if is_active:
                self._append_recovery(
                    "parts", parts, {"part_id": part_id, "active": False, "stats": None}
                )

        # A previous process may have died after writing a complete line but before syncing it.
        for path in (log, parts):
            with path.open("rb") as file:
                os.fsync(file.fileno())

    def _append_recovery(self, name: str, path: Path, record: dict) -> None:
        table = self.__dict__.get(name)
        if table is None:
            JsonlFile(path).append(record)
        else:
            table._append(record)

    def next_op_id(self) -> int:
        return self._recovery.read()["next_op_id"]

    def next_part_id(self) -> str:
        next_id = self._recovery.read()["next_part_id"]
        if next_id >= 10**_PART_ID_WIDTH:
            raise ValidationError("Part ID sequence exhausted")
        return f"{next_id:0{_PART_ID_WIDTH}d}"

    def pending_ops(self) -> list[dict]:
        return [
            deepcopy(record)
            for record in self.log._records.values()
            if record.get("status") == "pending"
        ]

    def committed_tables(self) -> list[dict]:
        """List visible Tables after recovery, between Operations."""
        return [
            deepcopy(record)
            for record in self.main._records.values()
            if record.get("status") != "failed"
        ]

    def parts_for_op(self, op_id: int) -> list[dict]:
        return [
            deepcopy(record)
            for record in self.parts._records.values()
            if record.get("op_id") == op_id
        ]

    def active_parts(self, table: str) -> list[dict]:
        """Return copies of the Table's Active Parts in Part ID order."""
        return [
            deepcopy(record)
            for _, record in sorted(self.parts._records.items())
            if record.get("table") == table and record.get("active") is True
        ]
