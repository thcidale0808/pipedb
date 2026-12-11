from collections import Counter

import pytest

import pipedb
from pipedb.core import scan
from pipedb.core.system import OperationLog
from pipedb.errors import LockedError, SchemaError, TableNotFoundError


@pytest.fixture
def events_db(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table(
            "events",
            [("value", "str"), ("id", "int"), ("group_id", "int"), ("ignored", "bool")],
            ["group_id", "id"],
        )
        yield db


def insert(db, *rows):
    db.insert_from_statement("events", ["value", "id", "group_id", "ignored"], rows)


def test_scan_merges_interleaved_parts_and_keeps_ties_in_part_order(events_db):
    first = ("first", 2, 1, True)
    last = ("last", 1, 2, False)
    second = ("second", 2, 1, False)
    earliest = ("earliest", 1, 1, True)
    middle = ("middle", 3, 1, True)
    insert(events_db, last, first)
    insert(events_db, second, earliest)
    insert(events_db, middle)

    assert list(events_db.scan("events")) == [earliest, first, second, middle, last]


def test_scan_skips_part_deactivated_after_failed_commit(events_db, data_dir, monkeypatch):
    visible = ("visible", 1, 1, True)
    insert(events_db, visible)
    set_status = OperationLog.set_status

    def fail_commit(log, op_id, status):
        if status == "committed":
            raise OSError("commit interrupted")
        set_status(log, op_id, status)

    monkeypatch.setattr(OperationLog, "set_status", fail_commit)
    with pytest.raises(OSError, match="commit interrupted"):
        insert(events_db, ("hidden", 2, 1, False))

    inactive = data_dir / "tables/events/parts/000000000002"
    assert (inactive / "value.col").is_file()
    read_column = scan.read_column

    def read_active_column(path):
        assert path.parent != inactive
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", read_active_column)
    assert list(events_db.scan("events")) == [visible]


def test_scan_snapshots_parts_before_and_during_iteration(events_db):
    first = ("first", 1, 1, True)
    second = ("second", 3, 1, True)
    before_next = ("before next", 2, 1, False)
    during_scan = ("during scan", 4, 1, False)
    insert(events_db, first, second)
    rows = events_db.scan("events")

    insert(events_db, before_next)
    assert next(rows) == first
    insert(events_db, during_scan)

    assert list(rows) == [second]
    assert list(events_db.scan("events")) == [first, before_next, second, during_scan]


def test_scan_rejects_unknown_table_eagerly(events_db):
    with pytest.raises(TableNotFoundError):
        events_db.scan("missing")


@pytest.mark.parametrize("columns", [[], ["missing"], ["id", "id"]])
def test_scan_rejects_invalid_projection_eagerly(events_db, columns):
    with pytest.raises(SchemaError):
        events_db.scan("events", columns)


def test_scan_empty_table(events_db):
    assert list(events_db.scan("events")) == []


def test_scan_lazily_reads_only_projected_and_sort_key_columns(events_db, monkeypatch):
    insert(events_db, ("later", 2, 1, True))
    insert(events_db, ("earlier", 1, 1, False))
    read_column = scan.read_column
    reads = Counter()

    def record_read(path):
        reads[path.name] += 1
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", record_read)
    columns = ["value"]
    rows = events_db.scan("events", columns)
    assert not reads
    columns[0] = "ignored"
    assert list(rows) == [("earlier",), ("later",)]
    assert reads == {"value.col": 2, "group_id.col": 2, "id.col": 2}


def test_scan_closed_database(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", [("id", "int")], ["id"])

    with pytest.raises(LockedError):
        db.scan("events")


def test_scan_stops_after_database_closes(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", [("id", "int")], ["id"])
        db.insert_from_statement("events", ["id"], [(1,), (2,)])
        rows = db.scan("events")
        assert next(rows) == (1,)

    with pytest.raises(LockedError, match="Database is closed"):
        next(rows)
