import json
from pathlib import Path

import pytest

import pipedb
from pipedb.core import part
from pipedb.core.jsonl import JsonlFile
from pipedb.core.part import Part

SCHEMA = [("id", "int"), ("name", "str")]
COLUMNS = [name for name, _ in SCHEMA]
ROW = (1, "alice")
PARTS_PATH = Path("tables/events/parts")


class SimulatedCrash(BaseException):
    """Bypass the operation's exception cleanup."""


def crash_after(patch, target, method, *, when=lambda *args, **kwargs: True):
    original = getattr(target, method)

    def interrupted(*args, **kwargs):
        result = original(*args, **kwargs)
        if when(*args, **kwargs):
            raise SimulatedCrash
        return result

    patch.setattr(target, method, interrupted)


def crash_before_clear(op_id):
    raise SimulatedCrash


def insert(db):
    return db.insert_from_statement("events", COLUMNS, [ROW])


def recovery_state(data_dir):
    return json.loads((data_dir / "_system/recovery.json").read_text(encoding="utf-8"))


def operation_statuses(data_dir):
    return {
        record["op_id"]: record["status"]
        for record in JsonlFile(data_dir / "_system/log.jsonl").read_all()
    }


@pytest.mark.parametrize(
    ("point", "status", "part_registered", "column_count"),
    [
        ("recovery.start", None, False, 0),
        ("log.start", "failed", False, 0),
        ("recovery.add_part", "failed", False, 0),
        ("parts.add_part", "failed", True, 0),
        ("write_column", "failed", True, 1),
        ("Part.write", "failed", True, 2),
        ("parts.set_active", "failed", True, 2),
        ("recovery.clear", "committed", True, 2),
    ],
)
def test_statement_insert_recovers(
    data_dir, monkeypatch, point, status, part_registered, column_count
):
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["id"])
        previous_op = insert(db)
        [previous_part] = db._system.parts_for_op(previous_op)
        system = db._system
        op_id = system.next_op_id()
        part_id = system.next_part_id()
        part_dir = data_dir / PARTS_PATH / part_id
        with monkeypatch.context() as patch:
            if point == "recovery.clear":
                patch.setattr(system._recovery, "clear", crash_before_clear)
            else:
                target, method = {
                    "recovery.start": (system._recovery, "start"),
                    "log.start": (system.log, "start"),
                    "recovery.add_part": (system._recovery, "add_part"),
                    "parts.add_part": (system.parts, "add_part"),
                    "write_column": (part, "write_column"),
                    "Part.write": (Part, "write"),
                    "parts.set_active": (system.parts, "set_active"),
                }[point]
                crash_after(patch, target, method)
            with pytest.raises(SimulatedCrash):
                insert(db)

    before = set(data_dir.rglob("*"))
    expected_columns = {part_dir / f"{name}.col" for name in COLUMNS[:column_count]}
    assert set(part_dir.glob("*")) == expected_columns
    assert part_dir.is_dir() == bool(column_count)
    entry = recovery_state(data_dir)["entries"][str(op_id)]
    part_tracked = part_registered or point == "recovery.add_part"
    assert set(entry["parts"]) == ({part_id} if part_tracked else set())
    part_records = JsonlFile(data_dir / "_system/parts.jsonl").read_all()
    part_records = [record for record in part_records if record["part_id"] == part_id]
    active_flags = [record["active"] for record in part_records]
    if point in {"parts.set_active", "recovery.clear"}:
        assert active_flags == [False, True]
        assert part_records[0]["stats"] is None
        assert part_records[1]["stats"] == {"min": [ROW[0]], "max": [ROW[0]]}
    else:
        assert active_flags == ([False] if part_registered else [])
        assert all(record["stats"] is None for record in part_records)
    expected_before = "pending" if status == "failed" else status
    assert operation_statuses(data_dir).get(op_id) == expected_before

    with pipedb.open(data_dir) as db:
        assert set(data_dir.rglob("*")) == before
        assert operation_statuses(data_dir).get(op_id) == status
        assert db._system.pending_ops() == []
        assert recovery_state(data_dir)["entries"] == {}
        assert db._system.parts_for_op(previous_op) == [previous_part]
        parts = db._system.parts_for_op(op_id)
        if part_registered:
            [registered] = parts
            assert registered["part_id"] == part_id
            assert registered["active"] is (status == "committed")
            if status == "committed":
                assert registered["stats"] == {"min": [ROW[0]], "max": [ROW[0]]}
            else:
                assert "stats" not in registered
        else:
            assert parts == []

        new_op = insert(db)
        [new_part] = db._system.parts_for_op(new_op)
        assert new_op > op_id
        # The Part ID is used only once the recovery intent records it.
        last_part_id = part_id if part_tracked else previous_part["part_id"]
        assert int(new_part["part_id"]) > int(last_part_id)
        assert new_part["active"] is True
        assert operation_statuses(data_dir)[new_op] == "committed"


@pytest.mark.parametrize("point", ["log.start", "catalog.add_table", "mkdir"])
def test_create_recovers(data_dir, monkeypatch, point):
    with pipedb.open(data_dir) as db:
        op_id = db._system.next_op_id()
        with monkeypatch.context() as patch:
            if point == "mkdir":
                crash_after(
                    patch,
                    Path,
                    "mkdir",
                    when=lambda path, *args, **kw: path == data_dir / PARTS_PATH,
                )
            elif point == "catalog.add_table":
                crash_after(patch, db._system.main, "add_table")
            else:
                crash_after(patch, db._system.log, "start")
            with pytest.raises(SimulatedCrash):
                db.create_table("events", SCHEMA, ["id"])

    before = set(data_dir.rglob("*"))
    assert (data_dir / PARTS_PATH).is_dir() == (point == "mkdir")
    assert operation_statuses(data_dir)[op_id] == "pending"
    with pipedb.open(data_dir) as db:
        assert set(data_dir.rglob("*")) == before
        assert operation_statuses(data_dir)[op_id] == "failed"
        assert db._system.pending_ops() == []
        assert db._system.committed_tables() == []
        assert recovery_state(data_dir)["entries"] == {}

        retry = db.create_table("events", SCHEMA, ["id"])
        [table] = db._system.committed_tables()
        assert table["table"] == "events"
        assert table["op_id"] == retry > op_id
        assert operation_statuses(data_dir)[retry] == "committed"


def test_csv_insert_recovers_only_interrupted_chunk(data_dir, monkeypatch):
    csv_path = data_dir / "events.csv"
    csv_path.write_text("id,name\n1,alice\n2,bob\n3,carol\n", encoding="utf-8")
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["id"])
        with monkeypatch.context() as patch:
            crash_after(
                patch,
                db._system.parts,
                "set_active",
                when=lambda part_id, active, **kwargs: active and int(part_id) == 2,
            )
            with pytest.raises(SimulatedCrash):
                db.insert_from_file("events", csv_path, chunk_size=1)

    before = set(data_dir.rglob("*"))
    with pipedb.open(data_dir) as db:
        assert set(data_dir.rglob("*")) == before
        log = JsonlFile(data_dir / "_system/log.jsonl").read_all()
        chunks = [record for record in log if record.get("operation") == "insert"]
        assert [record["source"]["chunk"] for record in chunks] == [0, 1]
        first, interrupted = [record["op_id"] for record in chunks]
        statuses = operation_statuses(data_dir)
        assert statuses[first] == "committed"
        assert statuses[interrupted] == "failed"
        [first_part] = db._system.parts_for_op(first)
        [interrupted_part] = db._system.parts_for_op(interrupted)
        assert first_part["active"] is True
        assert interrupted_part["active"] is False
        assert first_part["stats"] == {"min": [ROW[0]], "max": [ROW[0]]}
        assert "stats" not in interrupted_part
        assert JsonlFile(data_dir / "_system/parts.jsonl").read_all()[-1] == {
            "part_id": interrupted_part["part_id"],
            "active": False,
            "stats": None,
        }
        assert Part(data_dir / first_part["path"], SCHEMA).read() == [ROW]
        assert Part(data_dir / interrupted_part["path"], SCHEMA).read() == [(2, "bob")]
        assert db._system.pending_ops() == []
        assert recovery_state(data_dir)["entries"] == {}


@pytest.mark.parametrize("filename", ["catalog.jsonl", "log.jsonl", "parts.jsonl"])
def test_torn_system_table_tail_is_ignored_on_reopen(data_dir, filename):
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["id"])
        original_op = insert(db)

    path = data_dir / "_system" / filename
    original = path.read_bytes()
    torn_tail = b'{"torn":'
    with path.open("ab") as file:
        file.write(torn_tail)

    with pipedb.open(data_dir) as db:
        assert [table["table"] for table in db._system.committed_tables()] == ["events"]
        assert db._system.pending_ops() == []
        [original_part] = db._system.parts_for_op(original_op)
        assert original_part["active"] is True

        new_op = insert(db)
        [new_part] = db._system.parts_for_op(new_op)
        assert new_part["active"] is True
        assert operation_statuses(data_dir)[new_op] == "committed"
        if filename == "catalog.jsonl":
            db.create_table("other_events", SCHEMA, ["id"])

    contents = path.read_bytes()
    assert contents.startswith(original)
    assert contents.endswith(b"\n")
    assert torn_tail not in contents
