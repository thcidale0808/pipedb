import os

import pytest

from pipedb.core.jsonl import JsonlFile
from pipedb.errors import CorruptionError


def test_append_creates_file_and_preserves_record_order(tmp_path):
    path = tmp_path / "log.jsonl"
    store = JsonlFile(path)
    assert store.read_all() == []

    records = [{"op_id": 1, "status": "pending"}, {"op_id": 1, "status": "committed"}]
    for record in records:
        store.append(record)

    assert path.read_bytes().count(b"\n") == 2
    assert JsonlFile(path).read_all() == records


@pytest.mark.parametrize("invalid", [b'{"table":"\xc3', b'{"op_id":', b"[]", b"", b'{"op_id":NaN}'])
def test_invalid_complete_final_line_raises(tmp_path, invalid):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":1}\n' + invalid + b"\n")

    with pytest.raises(CorruptionError, match="line 2"):
        JsonlFile(path).read_all()


def test_corrupt_middle_line_raises(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":1}\ninvalid\n{"op_id":2}\n')

    with pytest.raises(CorruptionError, match="line 2"):
        JsonlFile(path).read_all()


def test_iter_records_streams_in_order(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":1}\n{"op_id":2}\n')

    records = JsonlFile(path).iter_records()
    assert next(records) == {"op_id": 1}
    assert next(records) == {"op_id": 2}
    with pytest.raises(StopIteration):
        next(records)


@pytest.mark.parametrize("tail", [b'{"op_id":', b'{"op_id":2}'])
def test_iter_records_ignores_torn_tail(tmp_path, tail):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":1}\n' + tail)

    assert list(JsonlFile(path).iter_records()) == [{"op_id": 1}]


@pytest.mark.parametrize("following", [b"", b'{"op_id":3}\n'])
def test_iter_records_raises_on_invalid_complete_line(tmp_path, following):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":1}\ninvalid\n' + following)

    records = JsonlFile(path).iter_records()
    assert next(records) == {"op_id": 1}
    with pytest.raises(CorruptionError, match="line 2"):
        next(records)


@pytest.mark.parametrize("tail", [b'{"table":"\xc3', b'{"op_id":2}', b"x" * 16384])
def test_append_after_torn_line_preserves_complete_lines(tmp_path, tail):
    path = tmp_path / "log.jsonl"
    store = JsonlFile(path)
    store.append({"op_id": 1})
    original = path.read_bytes()
    with path.open("ab") as file:
        file.write(tail)

    assert store.read_all() == [{"op_id": 1}]
    store.append({"op_id": 2})

    assert path.read_bytes() == original + b'{"op_id":2}\n'
    assert store.read_all() == [{"op_id": 1}, {"op_id": 2}]


def test_torn_tail_without_any_complete_lines(tmp_path):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":1}')
    store = JsonlFile(path)

    assert store.read_all() == []
    store.append({"op_id": 2})
    assert path.read_bytes() == b'{"op_id":2}\n'


def test_append_syncs_truncation_before_writing_and_syncing_record(tmp_path, monkeypatch):
    path = tmp_path / "log.jsonl"
    path.write_bytes(b'{"op_id":')
    calls = []
    write = os.write
    fsync = os.fsync
    truncate = os.ftruncate

    def record_truncate(fd, size):
        calls.append(("truncate", fd, size))
        truncate(fd, size)

    def record_write(fd, data):
        calls.append(("write", fd, data))
        return write(fd, data)

    def record_fsync(fd):
        calls.append(("fsync", fd))
        fsync(fd)

    monkeypatch.setattr(os, "write", record_write)
    monkeypatch.setattr(os, "fsync", record_fsync)
    monkeypatch.setattr(os, "ftruncate", record_truncate)

    JsonlFile(path).append({"op_id": 2})

    _, fd, _ = calls[0]
    assert calls == [
        ("truncate", fd, 0),
        ("fsync", fd),
        ("write", fd, b'{"op_id":2}\n'),
        ("fsync", fd),
    ]
