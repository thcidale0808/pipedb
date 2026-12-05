import json

import pytest

import pipedb
from pipedb.core.jsonl import JsonlFile
from pipedb.core.part import Part
from pipedb.errors import LockedError, SchemaError, TableNotFoundError, ValidationError

SCHEMA = [("ts", "int"), ("user", "str"), ("score", "float")]
COLUMNS = [name for name, _ in SCHEMA]


@pytest.fixture
def events_db(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["ts"])
        yield db


@pytest.mark.parametrize("pending_create", [False, True])
def test_insert_requires_visible_table(data_dir, pending_create):
    if pending_create:
        with pipedb.open(data_dir) as db:
            system = db._system
            op_id = system.next_op_id()
            system.log.start(op_id, "events", "create")
            system.main.add_table("events", SCHEMA, ["ts"], "tables/events", op_id)

    with pipedb.open(data_dir) as db:
        with pytest.raises(TableNotFoundError):
            db.insert_from_statement("events", COLUMNS, [(1, "alice", 1.0)])


@pytest.mark.parametrize(
    ("columns", "rows", "error"),
    [
        (["ts", "user"], [(1, "alice")], SchemaError),
        ([*COLUMNS, "extra"], [(1, "alice", 1.0, True)], SchemaError),
        ([*COLUMNS, "ts"], [(1, "alice", 1.0, 2)], SchemaError),
        (COLUMNS, [(1, "alice")], ValidationError),
        (COLUMNS, [(1, "alice", 1.0), ("bad", "bob", 2.0)], ValidationError),
        (COLUMNS, [(1, "alice", float("nan"))], ValidationError),
        (COLUMNS, [], ValidationError),
    ],
)
def test_invalid_insert_leaves_system_files_unchanged(events_db, data_dir, columns, rows, error):
    system_dir = data_dir / "_system"
    paths = [system_dir / name for name in ("log.jsonl", "parts.jsonl", "recovery.json")]
    before = [path.read_bytes() for path in paths]

    with pytest.raises(error):
        events_db.insert_from_statement("events", columns, rows)

    assert [path.read_bytes() for path in paths] == before


def test_insert_commits_one_part_in_stable_sort_order(events_db, data_dir):
    op_id = events_db.insert_from_statement(
        "events", ["user", "score", "ts"], [("alice", 2, 3), ["bob", 1, 1], ("carol", 3, 3)]
    )

    assert op_id == 2
    system_dir = data_dir / "_system"
    assert JsonlFile(system_dir / "log.jsonl").read_all()[2:] == [
        {
            "op_id": op_id,
            "table": "events",
            "operation": "insert",
            "status": "pending",
            "source": {"kind": "statement"},
        },
        {"op_id": op_id, "status": "committed"},
    ]
    part_id = "000000000001"
    path = f"tables/events/parts/{part_id}"
    assert events_db._system.parts_for_op(op_id) == [
        {
            "part_id": part_id,
            "table": "events",
            "path": path,
            "op_id": op_id,
            "active": True,
            "row_count": 3,
        }
    ]
    assert json.loads((system_dir / "recovery.json").read_text())["entries"] == {}
    assert Part(data_dir / path, SCHEMA).read() == [
        (1, "bob", 1.0),
        (3, "alice", 2.0),
        (3, "carol", 3.0),
    ]


def test_two_inserts_survive_reopen(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["ts"])
        first = db.insert_from_statement("events", COLUMNS, [(2, "alice", 1.0)])
        second = db.insert_from_statement("events", COLUMNS, [(1, "bob", 2.0)])
        assert first < second

    with pipedb.open(data_dir) as db:
        [first_part] = db._system.parts_for_op(first)
        [second_part] = db._system.parts_for_op(second)
        assert first_part["part_id"] != second_part["part_id"]
        assert first_part["active"] and second_part["active"]
        assert Part(data_dir / first_part["path"], SCHEMA).read() == [(2, "alice", 1.0)]
        assert Part(data_dir / second_part["path"], SCHEMA).read() == [(1, "bob", 2.0)]


def test_insert_write_failure_preserves_part_files(events_db, data_dir, monkeypatch):
    original_write = Part.write
    failure = OSError("part write interrupted")

    def fail_write(part, sort_key, rows):
        original_write(part, sort_key, rows)
        raise failure

    monkeypatch.setattr(Part, "write", fail_write)
    with pytest.raises(OSError) as caught:
        events_db.insert_from_statement("events", COLUMNS, [(1, "alice", 1.0)])
    assert caught.value is failure

    system_dir = data_dir / "_system"
    op = JsonlFile(system_dir / "log.jsonl").read_all()[-1]
    assert op["status"] == "failed"
    [part] = events_db._system.parts_for_op(op["op_id"])
    assert part["active"] is False
    assert Part(data_dir / part["path"], SCHEMA).read() == [(1, "alice", 1.0)]
    assert json.loads((system_dir / "recovery.json").read_text())["entries"] == {}


def test_closed_database_cannot_insert(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["ts"])

    with pytest.raises(LockedError):
        db.insert_from_statement("events", COLUMNS, [(1, "alice", 1.0)])
