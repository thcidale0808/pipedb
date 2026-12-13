import json

import pytest

import pipedb
from pipedb.core.jsonl import JsonlFile
from pipedb.core.part import Part
from pipedb.errors import (
    CsvInsertError,
    LockedError,
    SchemaError,
    TableNotFoundError,
    ValidationError,
)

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


@pytest.mark.parametrize(
    ("column_type", "row"),
    [
        ("str", "xy"),
        ("int", b"xy"),
        ("int", bytearray(b"xy")),
        ("int", memoryview(b"xy")),
        ("int", {0: 1, 1: 2}),
        ("int", {1, 2}),
        ("int", None),
    ],
)
def test_row_that_is_not_a_tuple_or_list_inserts_nothing(events_db, column_type, row):
    # Each character or byte fits its column, so only the type of the row is wrong.
    events_db.create_table("pair", [("a", column_type), ("b", column_type)], ["a"])
    good = ("a", "b") if column_type == "str" else (1, 2)
    with pytest.raises(ValidationError, match="must be a tuple or list"):
        events_db.insert_from_statement("pair", ["a", "b"], [good, row])
    assert list(events_db.scan("pair")) == []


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
            "stats": {"min": [1], "max": [3]},
        }
    ]
    assert json.loads((system_dir / "recovery.json").read_text())["entries"] == {}
    assert Part(data_dir / path, SCHEMA).read() == [
        (1, "bob", 1.0),
        (3, "alice", 2.0),
        (3, "carol", 3.0),
    ]


@pytest.mark.parametrize("source", ["statement", "csv"])
def test_part_stats_match_sorted_rows(data_dir, csv_file, source):
    rows = [(1, "bob", 1.0), (5, "alice", 1.0), (2, "alice", 1.0), (3, "bob", 1.0)]
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["user", "ts"])
        if source == "csv":
            path = csv_file("ts,user,score\n" + "".join(f"{t},{u},{s}\n" for t, u, s in rows))
            op_ids = db.insert_from_file("events", path, chunk_size=2)
            assert len(op_ids) == 2
        else:
            op_ids = [db.insert_from_statement("events", COLUMNS, rows)]

    with pipedb.open(data_dir) as db:
        for op_id in op_ids:
            [part] = db._system.parts_for_op(op_id)
            first, *_, last = Part(data_dir / part["path"], SCHEMA).read()
            assert part["stats"] == {"min": [first[1], first[0]], "max": [last[1], last[0]]}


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
    assert "stats" not in part
    assert Part(data_dir / part["path"], SCHEMA).read() == [(1, "alice", 1.0)]
    assert json.loads((system_dir / "recovery.json").read_text())["entries"] == {}


def test_insert_commit_failure_clears_stats(events_db, data_dir, monkeypatch):
    system = events_db._system
    op_id = system.next_op_id()
    assert system.parts_for_op(op_id) == []
    original_set_status = system.log.set_status

    def fail_commit(op_id, status):
        if status == "committed":
            [part] = system.parts_for_op(op_id)
            assert part["stats"] == {"min": [1], "max": [1]}
            raise OSError("commit interrupted")
        original_set_status(op_id, status)

    monkeypatch.setattr(system.log, "set_status", fail_commit)
    with pytest.raises(OSError, match="commit interrupted"):
        events_db.insert_from_statement("events", COLUMNS, [(1, "alice", 1.0)])

    [part] = system.parts_for_op(op_id)
    assert part["active"] is False
    assert "stats" not in part
    assert JsonlFile(data_dir / "_system/parts.jsonl").read_all()[-1] == {
        "part_id": part["part_id"],
        "active": False,
        "stats": None,
    }


def test_closed_database_cannot_insert(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", SCHEMA, ["ts"])

    with pytest.raises(LockedError):
        db.insert_from_statement("events", COLUMNS, [(1, "alice", 1.0)])


@pytest.fixture
def csv_file(tmp_path):
    def write_csv(contents):
        path = tmp_path / "events.csv"
        path.write_text(contents, encoding="utf-8")
        return path

    return write_csv


@pytest.mark.parametrize("header", ["", "ts,user", "ts,user,score,extra", "ts,user,ts"])
def test_invalid_csv_header_leaves_system_files_unchanged(events_db, data_dir, csv_file, header):
    paths = sorted(path for path in (data_dir / "_system").rglob("*") if path.is_file())
    before = [path.read_bytes() for path in paths]

    with pytest.raises(SchemaError):
        events_db.insert_from_file("events", csv_file(f"{header}\n"))

    assert [path.read_bytes() for path in paths] == before


def test_csv_commits_sorted_chunks_with_reordered_columns(events_db, data_dir, csv_file):
    path = csv_file("user,score,ts\n" + "".join(f"alice,1,{i}\n" for i in range(25, 0, -1)))
    op_ids = events_db.insert_from_file("events", path, chunk_size=10)

    assert op_ids == [2, 3, 4]
    log = JsonlFile(data_dir / "_system/log.jsonl").read_all()[2:]
    for chunk, (op_id, low, high) in enumerate(zip(op_ids, [16, 6, 1], [25, 15, 5], strict=True)):
        assert log[2 * chunk]["source"] == {
            "kind": "csv",
            "path": str(path.absolute()),
            "chunk": chunk,
            "rows": [chunk * 10, min((chunk + 1) * 10, 25)],
        }
        assert log[2 * chunk + 1] == {"op_id": op_id, "status": "committed"}
        [part] = events_db._system.parts_for_op(op_id)
        assert part["active"]
        assert Part(data_dir / part["path"], SCHEMA).read() == [
            (i, "alice", 1.0) for i in range(low, high + 1)
        ]


@pytest.mark.parametrize("bad_record", ["bad,alice,1", "5,alice"])
def test_csv_bad_row_preserves_only_earlier_chunks(events_db, data_dir, csv_file, bad_record):
    path = csv_file(
        'ts,user,score\n1,"alice\nsmith",1\n2,bob,2\n3,carol,3\n4,dan,4\n'
        f"5,eve,5\n{bad_record}\n7,frank,7\n8,grace,8\n"
    )
    with pytest.raises(CsvInsertError) as caught:
        events_db.insert_from_file("events", path, chunk_size=2)

    error = caught.value
    assert error.code == "VALUE_INVALID"
    assert error.committed_chunks == 2
    assert error.op_ids == [2, 3]
    assert error.chunk == 2
    assert error.row == 6
    assert isinstance(error.__cause__, ValidationError)
    log = JsonlFile(data_dir / "_system/log.jsonl").read_all()[2:]
    assert [(entry["op_id"], entry["status"]) for entry in log] == [
        (2, "pending"),
        (2, "committed"),
        (3, "pending"),
        (3, "committed"),
    ]


def test_csv_part_write_failure(events_db, data_dir, csv_file, monkeypatch):
    failure = OSError("part write interrupted")

    def fail_write(part, sort_key, rows):
        raise failure

    monkeypatch.setattr(Part, "write", fail_write)
    path = csv_file("ts,user,score\n1,alice,1\n")
    with pytest.raises(CsvInsertError) as caught:
        events_db.insert_from_file("events", path)

    error = caught.value
    assert error.code == "PART_WRITE_FAILED"
    assert str(error) == f"[PART_WRITE_FAILED] {error.message}"
    assert error.__cause__ is failure
    assert error.committed_chunks == 0
    assert error.op_ids == []
    assert error.chunk == 0
    assert error.row is None
    op = JsonlFile(data_dir / "_system/log.jsonl").read_all()[-1]
    assert op["status"] == "failed"
    [part] = events_db._system.parts_for_op(op["op_id"])
    assert part["active"] is False


def test_header_only_csv_logs_no_operations(events_db, data_dir, csv_file):
    log = data_dir / "_system/log.jsonl"
    before = log.read_bytes()
    assert events_db.insert_from_file("events", csv_file("ts,user,score\n")) == []
    assert log.read_bytes() == before


@pytest.mark.parametrize("options", [{"file_type": "json"}, {"chunk_size": 0}])
def test_csv_rejects_invalid_options(events_db, options):
    with pytest.raises(ValueError):
        events_db.insert_from_file("events", "unused.csv", **options)
