import os

import pytest

import pipedb
from pipedb.core.encoding import write_column
from pipedb.core.part import Part
from pipedb.core.types import ColumnType
from pipedb.errors import CorruptionError, SchemaError, ValidationError

SCHEMA = [("label", "str"), ("priority", "int"), ("group", "int"), ("ready", "bool")]


def test_part_round_trip_uses_stable_sort_key_order(tmp_path):
    part_dir = tmp_path / "000000000001"
    rows = [
        ("first", 2, 1, True),
        ("later group", 0, 2, False),
        ("earlier priority", 1, 1, True),
        ("second", 2, 1, False),
    ]
    bounds = Part(part_dir, SCHEMA).write(["group", "priority"], rows)

    assert bounds == (rows[2], rows[1])

    assert Part(part_dir, SCHEMA).read() == [rows[2], rows[0], rows[3], rows[1]]
    assert {path.name for path in part_dir.iterdir()} == {f"{name}.col" for name, _ in SCHEMA}
    assert not hasattr(pipedb, "Part")


def test_existing_part_is_immutable(tmp_path):
    part_dir = tmp_path / "000000000001"
    schema = [("id", ColumnType.INT)]
    Part(part_dir, schema).write(["id"], [(1,)])
    original = (part_dir / "id.col").read_bytes()

    with pytest.raises(FileExistsError):
        Part(part_dir, schema).write(["id"], [(2,)])

    assert (part_dir / "id.col").read_bytes() == original


def test_part_syncs_columns_before_part_and_parent(tmp_path, monkeypatch):
    part_dir = tmp_path / "000000000001"
    real_open = os.open
    real_fsync = os.fsync
    paths = {}
    synced = []

    def track_open(path, flags, *args, **kwargs):
        fd = real_open(path, flags, *args, **kwargs)
        paths[fd] = path
        return fd

    def track_fsync(fd):
        synced.append(paths[fd])
        real_fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", track_open)
        patch.setattr(os, "fsync", track_fsync)
        Part(part_dir, SCHEMA).write(["group"], [("value", 1, 1, True)])

    assert synced == [*(part_dir / f"{name}.col" for name, _ in SCHEMA), part_dir, tmp_path]


def test_failed_part_write_keeps_files_and_prevents_retry(tmp_path, monkeypatch):
    part_dir = tmp_path / "000000000001"

    def fail_sync(fd):
        raise OSError("sync failed")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", fail_sync)
        with pytest.raises(OSError, match="sync failed"):
            Part(part_dir, SCHEMA).write(["group"], [("value", 1, 1, True)])

    assert (part_dir / "label.col").is_file()
    with pytest.raises(FileExistsError):
        Part(part_dir, SCHEMA).write(["group"], [("value", 1, 1, True)])


@pytest.mark.parametrize("fault", ["missing", "type", "count"])
def test_read_part_rejects_inconsistent_columns(tmp_path, fault):
    schema = [("id", "int"), ("value", "str")]
    write_column(tmp_path / "id.col", ColumnType.INT, [1])
    if fault == "type":
        write_column(tmp_path / "value.col", ColumnType.BOOL, [True])
    if fault == "count":
        write_column(tmp_path / "value.col", ColumnType.STR, [])

    with pytest.raises(CorruptionError):
        Part(tmp_path, schema).read()


@pytest.mark.parametrize("sort_key", [[], ["unknown"], ["id", "id"]])
def test_write_part_rejects_invalid_sort_key(tmp_path, sort_key):
    with pytest.raises(SchemaError):
        Part(tmp_path / "part", [("id", "int")]).write(sort_key, [(1,)])


def test_write_part_rejects_wrong_row_width(tmp_path):
    with pytest.raises(ValidationError):
        Part(tmp_path / "part", [("id", "int")]).write(["id"], [(1, 2)])


def test_empty_part_round_trip(tmp_path):
    part_dir = tmp_path / "part"
    assert Part(part_dir, SCHEMA).write(["group"], []) is None
    assert Part(part_dir, SCHEMA).read() == []
