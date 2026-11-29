import json
from pathlib import Path

import pytest

import pipedb
from pipedb.core.jsonl import JsonlFile
from pipedb.core.system import SystemTables
from pipedb.errors import CorruptionError, LockedError


def test_open_creates_data_directory_and_bootstraps(data_dir: Path) -> None:
    new_dir = data_dir / "nested" / "database"
    assert not new_dir.exists()
    with pipedb.open(str(new_dir)):
        assert (new_dir / "LOCK").is_file()
        system_dir = new_dir / "_system"
        for filename in ("catalog.jsonl", "log.jsonl", "parts.jsonl"):
            assert (system_dir / filename).read_bytes() == b""
        assert json.loads((system_dir / "recovery.json").read_bytes()) == {
            "next_op_id": 1,
            "next_part_id": 1,
            "entries": {},
        }
    assert (new_dir / "LOCK").is_file()


def test_close_releases_lock(data_dir: Path) -> None:
    db = pipedb.open(data_dir)
    try:
        with pytest.raises(LockedError):
            pipedb.open(data_dir)
    finally:
        db.close()

    with pipedb.open(data_dir):
        db.close()
        with pytest.raises(LockedError):
            pipedb.open(data_dir)


def test_context_manager_releases_lock_on_error(data_dir: Path) -> None:
    db = pipedb.open(data_dir)
    with pytest.raises(RuntimeError, match="inside context"):
        with db as opened:
            assert opened is db
            raise RuntimeError("inside context")

    with pipedb.open(data_dir):
        pass


def test_open_recovers_pending_operation_and_preserves_files(data_dir: Path) -> None:
    with pipedb.open(data_dir):
        system = SystemTables.bootstrap(data_dir)
        op_id = system.next_op_id()
        part_id = system.next_part_id()
        part_path = f"tables/events/parts/{part_id}"
        system.log.start(op_id, "events", "insert")
        system.parts.add_part(part_id, "events", part_path, op_id, row_count=1)
        part_dir = data_dir / part_path
        part_dir.mkdir(parents=True)
        column = part_dir / "ts.col"
        column.write_bytes(b"existing column data")
        system.parts.set_active(part_id, True)
    files = {path: path.stat().st_ino for path in data_dir.rglob("*") if path.is_file()}

    with pipedb.open(data_dir):
        system = SystemTables.bootstrap(data_dir)
        assert system.pending_ops() == []
        assert list(JsonlFile(data_dir / "_system" / "log.jsonl").iter_records())[-1] == {
            "op_id": op_id,
            "status": "failed",
        }
        assert system.parts_for_op(op_id)[0]["active"] is False
        assert all(path.is_file() for path in files)
        assert (data_dir / "LOCK").stat().st_ino == files[data_dir / "LOCK"]
        assert column.stat().st_ino == files[column]
        assert column.read_bytes() == b"existing column data"


def test_open_without_pending_operations_writes_nothing(data_dir: Path) -> None:
    def snapshot() -> dict[Path, tuple[bytes, int, int]]:
        return {
            path: (path.read_bytes(), stat.st_mtime_ns, stat.st_ino)
            for path in data_dir.rglob("*")
            if path.is_file()
            for stat in (path.stat(),)
        }

    with pipedb.open(data_dir):
        system = SystemTables.bootstrap(data_dir)
        op_id = system.next_op_id()
        system.log.start(op_id, "events", "create")
        system.log.set_status(op_id, "committed")
    before = snapshot()

    with pipedb.open(data_dir):
        assert snapshot() == before
    assert snapshot() == before


@pytest.mark.parametrize("stage", ["bootstrap", "recover"])
def test_open_releases_lock_on_startup_failure(
    data_dir: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    failure = CorruptionError("startup failed")

    def fail(*args: object) -> None:
        with pytest.raises(LockedError):
            pipedb.open(data_dir)
        raise failure

    with monkeypatch.context() as patch:
        patch.setattr(SystemTables, stage, fail)
        with pytest.raises(CorruptionError) as caught:
            pipedb.open(data_dir)
        assert caught.value is failure

    with pipedb.open(data_dir):
        pass
