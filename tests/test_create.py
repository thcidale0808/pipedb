from pathlib import Path

import pytest

import pipedb
from pipedb.core import system
from pipedb.core.jsonl import JsonlFile
from pipedb.errors import LockedError, SchemaError, TableExistsError


def test_create_table_commits_definition_and_creates_parts_directory(data_dir):
    with pipedb.open(data_dir) as db:
        op_id = db.create_table("events", [("ts", "int"), ("user", "str")], ["user", "ts"])
        assert op_id == 1
        assert db._system.next_part_id() == "000000000001"
        with pytest.raises(TableExistsError):
            db.create_table("events", [("id", "int")], ["id"])

    definition = {
        "table": "events",
        "columns": [["ts", "int"], ["user", "str"]],
        "sort_key": ["user", "ts"],
        "path": "tables/events",
        "op_id": op_id,
    }
    system_dir = data_dir / "_system"
    assert JsonlFile(system_dir / "catalog.jsonl").read_all() == [definition]
    assert JsonlFile(system_dir / "log.jsonl").read_all() == [
        {"op_id": op_id, "table": "events", "operation": "create", "status": "pending"},
        {"op_id": op_id, "status": "committed"},
    ]
    assert JsonlFile(system_dir / "parts.jsonl").read_all() == []
    assert list((data_dir / "tables" / "events" / "parts").iterdir()) == []
    with pipedb.open(data_dir) as db:
        assert db._system.committed_tables() == [definition]


@pytest.mark.parametrize(
    ("name", "columns", "sort_key"),
    [
        ("events", [("ts", "int")], []),
        ("events", [("ts", "int")], ["missing"]),
        ("events", [("ts", "int")], ["ts", "ts"]),
        ("events", [("ts", "int"), ("ts", "str")], ["ts"]),
        ("events", [("ts", "integer")], ["ts"]),
        ("../events", [("ts", "int")], ["ts"]),
        ("events", [("bad/name", "int")], ["bad/name"]),
    ],
)
def test_invalid_definition_creates_no_operation(data_dir, name, columns, sort_key):
    with pipedb.open(data_dir) as db:
        with pytest.raises(SchemaError):
            db.create_table(name, columns, sort_key)
        assert db._system.next_op_id() == 1
        assert db._system.committed_tables() == []
    assert not (data_dir / "tables").exists()
    assert (data_dir / "_system" / "log.jsonl").read_bytes() == b""


def test_create_and_lookup_after_reopen_skip_operation_log_and_part_registry(data_dir, monkeypatch):
    with pipedb.open(data_dir) as db:
        db.create_table("events", [("ts", "int")], ["ts"])
        for _ in range(100):
            op_id = db._system.next_op_id()
            part_id = db._system.next_part_id()
            db._system.log.start(op_id, "events", "insert")
            db._system.parts.add_part(part_id, "events", f"tables/events/parts/{part_id}", op_id, 1)
            db._system.parts.set_active(part_id, True)
            db._system.log.set_status(op_id, "committed")

    iter_records = JsonlFile.iter_records

    def catalog_only(file):
        assert file.path.name == "catalog.jsonl"
        return iter_records(file)

    def reject_suffix_read(*args):
        pytest.fail("Unexpected Operation Log or Part Registry record read")

    monkeypatch.setattr(JsonlFile, "iter_records", catalog_only)
    monkeypatch.setattr(system._RecoveryFile, "_records_from", staticmethod(reject_suffix_read))
    with pipedb.open(data_dir) as db:
        assert db.create_table("users", [("id", "int")], ["id"]) == 102
        assert [entry["table"] for entry in db._system.committed_tables()] == ["events", "users"]


@pytest.mark.parametrize("crash", [False, True])
def test_failed_create_leaves_directory_and_name_can_be_reused(data_dir, monkeypatch, crash):
    class SimulatedCrash(BaseException):
        pass

    failure = SimulatedCrash("interrupted create") if crash else OSError("interrupted create")
    parts_dir = data_dir / "tables" / "events" / "parts"
    mkdir = Path.mkdir

    def interrupt_create(path, *args, **kwargs):
        mkdir(path, *args, **kwargs)
        if path == parts_dir:
            raise failure

    catalog = JsonlFile(data_dir / "_system" / "catalog.jsonl")
    failed_record = {"table": "events", "op_id": 1, "status": "failed"}
    with pipedb.open(data_dir) as db:
        with monkeypatch.context() as patch:
            patch.setattr(Path, "mkdir", interrupt_create)
            with pytest.raises(type(failure)) as caught:
                db.create_table("events", [("ts", "int")], ["ts"])
            assert caught.value is failure
        assert parts_dir.is_dir()
        directory_inode = parts_dir.stat().st_ino
        if not crash:
            assert catalog.read_all()[-1] == failed_record
            assert db._system.committed_tables() == []
            assert db._system.pending_ops() == []

    with pipedb.open(data_dir) as db:
        assert catalog.read_all()[-1] == failed_record
        assert db._system.committed_tables() == []
        assert db.create_table("events", [("id", "int")], ["id"]) == 2
        assert parts_dir.stat().st_ino == directory_inode
        assert db._system.committed_tables() == [
            {
                "table": "events",
                "columns": [["id", "int"]],
                "sort_key": ["id"],
                "path": "tables/events",
                "op_id": 2,
            }
        ]

    with pipedb.open(data_dir) as db:
        assert db._system.committed_tables() == [catalog.read_all()[-1]]


def test_replayed_failure_does_not_hide_later_create(data_dir, monkeypatch):
    with pipedb.open(data_dir) as db:
        with monkeypatch.context() as patch:
            mkdir = Path.mkdir

            def fail_mkdir(path, *args, **kwargs):
                if path == data_dir / "tables" / "events" / "parts":
                    raise OSError("directory write interrupted")
                mkdir(path, *args, **kwargs)

            def fail_clear(op_id):
                raise OSError("recovery cleanup interrupted")

            patch.setattr(Path, "mkdir", fail_mkdir)
            patch.setattr(db._system._recovery, "clear", fail_clear)
            with pytest.raises(OSError, match="directory write interrupted"):
                db.create_table("events", [("ts", "int")], ["ts"])

        assert db._system.committed_tables() == []
        new_op_id = db.create_table("events", [("id", "int")], ["id"])

    with pipedb.open(data_dir) as db:
        assert [entry["op_id"] for entry in db._system.committed_tables()] == [new_op_id]


def test_closed_database_cannot_create_table(data_dir):
    with pipedb.open(data_dir) as closed:
        pass

    with pipedb.open(data_dir) as current:
        with pytest.raises(LockedError):
            closed.create_table("events", [("ts", "int")], ["ts"])
        assert current.create_table("events", [("ts", "int")], ["ts"]) == 1
