import json

import pytest

import pipedb
from pipedb.core import system
from pipedb.core.jsonl import JsonlFile
from pipedb.core.part import Part
from pipedb.core.system import SystemTables
from pipedb.errors import CorruptionError


def test_bootstrap_is_idempotent(tmp_path):
    data_dir = tmp_path / "db"
    system_dir = data_dir / "_system"
    tables = SystemTables.bootstrap(data_dir)
    assert {path.name for path in system_dir.iterdir()} == {
        "catalog.jsonl",
        "log.jsonl",
        "parts.jsonl",
        "recovery.json",
    }
    assert all(path.read_bytes() == b"" for path in system_dir.glob("*.jsonl"))
    assert tables.next_op_id() == 1
    assert tables.next_part_id() == "000000000001"

    tables.log.start(1, "events", "create")
    path = system_dir / "log.jsonl"
    before = path.read_bytes()
    reopened = SystemTables.bootstrap(data_dir)
    assert path.read_bytes() == before
    assert reopened.pending_ops() == tables.pending_ops()


def test_system_tables_fold_updates_and_continue_ids_after_reopen(tmp_path):
    tables = SystemTables.bootstrap(tmp_path)
    tables.log.start(8, "events", "insert", source={"kind": "statement"})
    tables.parts.add_part("000000000003", "events", "tables/events/parts/000000000003", 8, 10)
    tables.parts.set_active("000000000003", True)
    tables.parts.set_active("000000000003", False)
    tables.parts.add_part("000000000004", "events", "tables/events/parts/000000000004", 8, 4)
    tables.parts.set_active("000000000004", True)
    tables.log.start(12, "events", "insert", source={"kind": "statement"})
    tables.parts.add_part("000000000009", "events", "tables/events/parts/000000000009", 12, 2)
    tables.log.set_status(12, "committed")

    for current in (tables, SystemTables.bootstrap(tmp_path)):
        assert current.pending_ops() == [
            {
                "op_id": 8,
                "table": "events",
                "operation": "insert",
                "status": "pending",
                "source": {"kind": "statement"},
            }
        ]
        assert current.parts_for_op(8) == [
            {
                "part_id": "000000000003",
                "table": "events",
                "path": "tables/events/parts/000000000003",
                "active": False,
                "op_id": 8,
                "row_count": 10,
            },
            {
                "part_id": "000000000004",
                "table": "events",
                "path": "tables/events/parts/000000000004",
                "active": True,
                "op_id": 8,
                "row_count": 4,
            },
        ]
        assert current.parts_for_op(99) == []
        assert current.next_op_id() == 13
        assert current.next_part_id() == "000000000010"

    system_dir = tmp_path / "_system"
    assert JsonlFile(system_dir / "log.jsonl").read_all()[-1] == {
        "op_id": 12,
        "status": "committed",
    }
    part_records = JsonlFile(system_dir / "parts.jsonl").read_all()
    assert part_records[2] == {"part_id": "000000000003", "active": False, "stats": None}
    assert part_records[1] == {
        "part_id": "000000000003",
        "active": True,
    }


def test_system_tables_load_only_on_first_use(tmp_path, monkeypatch):
    reads = []
    iter_records = JsonlFile.iter_records

    def track_reads(file):
        reads.append(file.path.name)
        return iter_records(file)

    monkeypatch.setattr(JsonlFile, "iter_records", track_reads)
    tables = SystemTables.bootstrap(tmp_path)
    assert reads == []
    assert tables.pending_ops() == []
    assert reads == ["log.jsonl"]
    assert tables.committed_tables() == []
    assert reads == ["log.jsonl", "catalog.jsonl"]
    assert tables.parts_for_op(1) == []
    assert tables.next_part_id() == "000000000001"
    assert reads == ["log.jsonl", "catalog.jsonl", "parts.jsonl"]


@pytest.mark.parametrize(
    ("filename", "query", "args", "record"),
    [
        ("catalog.jsonl", "committed_tables", (), {}),
        ("log.jsonl", "pending_ops", (), {"op_id": True}),
        ("parts.jsonl", "parts_for_op", (1,), {"part_id": "1"}),
    ],
)
def test_first_access_rejects_records_with_invalid_ids(tmp_path, filename, query, args, record):
    SystemTables.bootstrap(tmp_path)
    path = tmp_path / "_system" / filename
    JsonlFile(path).append(record)
    tables = SystemTables.bootstrap(tmp_path)
    with pytest.raises(CorruptionError, match=filename):
        getattr(tables, query)(*args)


def test_fresh_recovery_skips_jsonl_reads(tmp_path, monkeypatch):
    recovery_file = tmp_path / "_system" / "recovery.json"
    assert not recovery_file.exists()

    def reject_read(*args):
        pytest.fail("Fresh recovery attempted to read JSONL records")

    monkeypatch.setattr(JsonlFile, "iter_records", reject_read)
    monkeypatch.setattr(system._RecoveryFile, "_records_from", staticmethod(reject_read))
    SystemTables.bootstrap(tmp_path).recover()

    assert json.loads(recovery_file.read_bytes()) == {
        "next_op_id": 1,
        "next_part_id": 1,
        "entries": {},
    }


def test_recovery_reads_only_tracked_suffixes(tmp_path, monkeypatch):
    tables = SystemTables.bootstrap(tmp_path)
    tables.log.start(1, "events", "create")
    tables.log.set_status(1, "committed")
    log_offset = (tmp_path / "_system" / "log.jsonl").stat().st_size
    tables.log.start(2, "events", "insert")
    part_id = "000000000001"
    tables.parts.add_part(part_id, "events", "tables/events/parts/000000000001", 2, 1)
    tables.parts.set_active(part_id, True)

    def reject_full_scan(file):
        pytest.fail(f"Unexpected full scan of {file.path}")

    reads = []
    records_from = system._RecoveryFile._records_from

    def track_reads(path, offset):
        reads.append((path.name, offset))
        return records_from(path, offset)

    with monkeypatch.context() as patch:
        patch.setattr(JsonlFile, "iter_records", reject_full_scan)
        patch.setattr(system._RecoveryFile, "_records_from", staticmethod(track_reads))
        reopened = SystemTables.bootstrap(tmp_path)
        reopened.recover()
        reopened.recover()

    assert reads == [("log.jsonl", log_offset), ("parts.jsonl", 0)]
    assert reopened.pending_ops() == []
    assert reopened.parts_for_op(2)[0]["active"] is False
    log = JsonlFile(tmp_path / "_system" / "log.jsonl")
    assert log.read_all()[-1] == {"op_id": 2, "status": "failed"}


def test_recovery_preserves_part_after_commit_before_marker_clear(tmp_path, monkeypatch):
    tables = SystemTables.bootstrap(tmp_path)
    tables.log.start(1, "events", "insert")
    part_id = "000000000001"
    tables.parts.add_part(part_id, "events", "tables/events/parts/000000000001", 1, 1)
    tables.parts.set_active(part_id, True)

    def fail_clear(op_id):
        raise OSError("marker update interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(tables._recovery, "clear", fail_clear)
        tables.log.set_status(1, "committed")

    reopened = SystemTables.bootstrap(tmp_path)
    reopened.recover()
    assert reopened.parts_for_op(1)[0]["active"] is True
    assert reopened.pending_ops() == []


def test_recovery_ignores_intent_without_durable_records(tmp_path, monkeypatch):
    tables = SystemTables.bootstrap(tmp_path)

    def fail_append(file, record):
        raise OSError("append interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(JsonlFile, "append", fail_append)
        with pytest.raises(OSError, match="append interrupted"):
            tables.log.start(1, "events", "insert")

    reopened = SystemTables.bootstrap(tmp_path)
    reopened.recover()
    assert reopened.next_op_id() == 2

    reopened.log.start(2, "events", "insert")
    with monkeypatch.context() as patch:
        patch.setattr(JsonlFile, "append", fail_append)
        with pytest.raises(OSError, match="append interrupted"):
            reopened.parts.add_part("000000000001", "events", "tables/events/parts/p", 2, 1)

    reopened = SystemTables.bootstrap(tmp_path)
    reopened.recover()
    assert reopened.parts_for_op(2) == []
    assert reopened.next_part_id() == "000000000002"
    assert reopened.pending_ops() == []


def test_recovery_can_retry_after_failed_status_is_durable(tmp_path, monkeypatch):
    tables = SystemTables.bootstrap(tmp_path)
    tables.log.start(1, "events", "insert")
    part_id = "000000000001"
    tables.parts.add_part(part_id, "events", "tables/events/parts/p", 1, 1)
    tables.parts.set_active(part_id, True)

    append = JsonlFile.append

    def interrupt_part_update(file, record):
        if file.path.name == "parts.jsonl":
            raise OSError("Part update interrupted")
        append(file, record)

    with monkeypatch.context() as patch:
        patch.setattr(JsonlFile, "append", interrupt_part_update)
        with pytest.raises(OSError, match="Part update interrupted"):
            SystemTables.bootstrap(tmp_path).recover()

    reopened = SystemTables.bootstrap(tmp_path)
    reopened.recover()
    assert reopened.parts_for_op(1)[0]["active"] is False
    assert reopened.pending_ops() == []
    assert (
        JsonlFile(tmp_path / "_system" / "log.jsonl")
        .read_all()
        .count({"op_id": 1, "status": "failed"})
        == 1
    )


def test_finish_failed_only_resolves_requested_operation(tmp_path):
    tables = SystemTables.bootstrap(tmp_path)
    tables.log.start(1, "events", "insert")
    tables.log.start(2, "events", "insert")
    part_id = "000000000001"
    tables.parts.add_part(part_id, "events", "tables/events/parts/p", 1, 1)
    tables.parts.set_active(part_id, True)
    tables.log.set_status(1, "failed")
    tables.finish_failed(1)

    assert tables.parts_for_op(1)[0]["active"] is False
    assert [record["op_id"] for record in tables.pending_ops()] == [2]
    assert list(tables._recovery.read()["entries"]) == ["2"]


@pytest.mark.parametrize("filename", ["catalog.jsonl", "log.jsonl", "parts.jsonl"])
def test_bootstrap_rejects_missing_recovery_file_with_existing_records(tmp_path, filename):
    SystemTables.bootstrap(tmp_path)
    system_dir = tmp_path / "_system"
    (system_dir / "recovery.json").unlink()
    JsonlFile(system_dir / filename).append({"table": "events"})

    with pytest.raises(CorruptionError, match="recovery.json"):
        SystemTables.bootstrap(tmp_path)
    assert not (system_dir / "recovery.json").exists()


def test_clean_startup_and_writes_skip_committed_history(tmp_path, monkeypatch):
    tables = SystemTables.bootstrap(tmp_path)
    for op_id in range(1, 101):
        part_id = f"{op_id:012d}"
        tables.log.start(op_id, "events", "insert")
        tables.parts.add_part(part_id, "events", f"tables/events/parts/{part_id}", op_id, 1)
        tables.parts.set_active(part_id, True)
        tables.log.set_status(op_id, "committed")

    def reject_read(*args):
        pytest.fail("Startup or write attempted to replay JSONL records")

    monkeypatch.setattr(JsonlFile, "iter_records", reject_read)
    monkeypatch.setattr(system._RecoveryFile, "_records_from", staticmethod(reject_read))
    with monkeypatch.context() as patch:
        patch.setattr(system._RecoveryFile, "_append_offset", staticmethod(reject_read))
        reopened = SystemTables.bootstrap(tmp_path)
        reopened.recover()
        op_id = reopened.next_op_id()
        part_id = reopened.next_part_id()

    assert op_id == 101
    assert part_id == "000000000101"
    reopened.log.start(op_id, "events", "insert")
    reopened.parts.add_part(part_id, "events", f"tables/events/parts/{part_id}", op_id, 1)
    reopened.parts.set_active(part_id, True)
    reopened.log.set_status(op_id, "committed")

    create_id = reopened.next_op_id()
    reopened.log.start(create_id, "users", "create")
    reopened.main.add_table("users", [("id", "int")], ["id"], "tables/users", create_id)
    reopened.log.set_status(create_id, "committed")
    assert reopened.next_op_id() == 103
    assert reopened.next_part_id() == "000000000102"


def test_append_updates_a_loaded_part_registry(tmp_path):
    tables = SystemTables.bootstrap(tmp_path)
    assert tables.parts_for_op(1) == []
    tables.log.start(1, "events", "insert")
    part_id = "000000000001"
    tables.parts.add_part(part_id, "events", "tables/events/parts/p", 1, 1)
    assert tables.parts_for_op(1)[0]["active"] is False
    tables.parts.set_active(part_id, True)
    assert tables.parts_for_op(1)[0]["active"] is True


def test_legacy_part_without_stats_is_active_and_readable(data_dir):
    schema = [("id", "int")]
    with pipedb.open(data_dir) as db:
        db.create_table("events", schema, ["id"])
        tables = db._system
        op_id = tables.next_op_id()
        part_id = tables.next_part_id()
        path = f"tables/events/parts/{part_id}"
        tables.log.start(op_id, "events", "insert")
        tables.parts._append(
            {
                "part_id": part_id,
                "table": "events",
                "path": path,
                "active": False,
                "op_id": op_id,
                "row_count": 1,
            }
        )
        Part(data_dir / path, schema).write(["id"], [(1,)])
        tables.parts.set_active(part_id, True)
        tables.log.set_status(op_id, "committed")

    with pipedb.open(data_dir) as db:
        [part] = db._system.parts_for_op(op_id)
        assert part["active"]
        assert "stats" not in part
        assert Part(data_dir / part["path"], schema).read() == [(1,)]
