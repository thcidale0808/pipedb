import struct
import zlib

import pytest

from pipedb.core.encoding import read_column, write_column
from pipedb.core.types import ColumnType
from pipedb.errors import CorruptionError, ValidationError


def header(code, count):
    return struct.pack("<4sBBQ", b"PDBC", 1, code, count)


@pytest.mark.parametrize(
    ("column_type", "code", "values", "payload"),
    [
        (ColumnType.INT, 1, [-(2**63), 2**63 - 1], struct.pack("<qq", -(2**63), 2**63 - 1)),
        (ColumnType.FLOAT, 2, [-0.0, 1.25], struct.pack("<dd", -0.0, 1.25)),
        (ColumnType.STR, 3, ["", "é🙂"], struct.pack("<II", 0, 6) + "é🙂".encode()),
        (ColumnType.BOOL, 4, [True, False], b"\x01\x00"),
    ],
)
def test_column_round_trip(tmp_path, column_type, code, values, payload):
    path = tmp_path / "value.col"
    write_column(path, column_type, iter(values))
    assert path.read_bytes() == header(code, len(values)) + zlib.compress(payload)
    assert read_column(path) == (column_type, values)


@pytest.mark.parametrize("column_type", list(ColumnType))
def test_empty_column(tmp_path, column_type):
    path = tmp_path / "empty.col"
    write_column(path, column_type, [])
    assert path.read_bytes()[6:] == bytes(8) + zlib.compress(b"")
    assert read_column(path) == (column_type, [])


@pytest.mark.parametrize(
    "contents",
    [
        b"",
        header(1, 0)[:-1],
        b"FAIL" + header(1, 0)[4:] + zlib.compress(b""),
        b"PDBC\x02" + header(1, 0)[5:] + zlib.compress(b""),
        header(5, 0) + zlib.compress(b""),
        header(1, 0),
        header(1, 0) + zlib.compress(b"")[:-1],
        header(1, 0) + zlib.compress(b"")[:-1] + b"\x00",
        header(1, 0) + zlib.compress(b"") + b"extra",
        header(1, 0) + zlib.compress(b"") * 2,
        header(1, 2) + zlib.compress(struct.pack("<q", 1)),
        header(1, 1) + zlib.compress(struct.pack("<qq", 1, 2)),
        header(1, 1) + zlib.compress(struct.pack("<q", 1) + b"x"),
        header(3, 2) + zlib.compress(struct.pack("<I", 0)),
        header(3, 1) + zlib.compress(struct.pack("<I", 1)),
        header(3, 1) + zlib.compress(struct.pack("<I", 1) + b"\xff"),
        header(3, 1) + zlib.compress(struct.pack("<I", 0) + b"x"),
        header(2, 1) + zlib.compress(struct.pack("<d", float("inf"))),
        header(4, 1) + zlib.compress(b"\x02"),
    ],
)
def test_corrupt_column(tmp_path, contents):
    path = tmp_path / "corrupt.col"
    path.write_bytes(contents)
    with pytest.raises(CorruptionError):
        read_column(path)


def test_writer_validates_before_replacing_file(tmp_path):
    path = tmp_path / "value.col"
    write_column(str(path), ColumnType.FLOAT, [1])
    with pytest.raises(ValidationError):
        write_column(path, ColumnType.FLOAT, [None])
    assert read_column(str(path)) == (ColumnType.FLOAT, [1.0])
