"""Read and write the column files of a Part."""

import math
import zlib
from collections.abc import Iterable
from pathlib import Path
from struct import Struct

from pipedb.core.types import ColumnType, validate
from pipedb.errors import CorruptionError, ValidationError

_MAGIC = b"PDBC"
_VERSION = 1
_HEADER = Struct("<4sBBQ")
_STRING_LENGTH = Struct("<I")
_TYPE_CODES = {
    ColumnType.INT: 1,
    ColumnType.FLOAT: 2,
    ColumnType.STR: 3,
    ColumnType.BOOL: 4,
}
_COLUMN_TYPES = {code: column_type for column_type, code in _TYPE_CODES.items()}
_FIXED_FORMATS = {
    ColumnType.INT: Struct("<q"),
    ColumnType.FLOAT: Struct("<d"),
    ColumnType.BOOL: Struct("<?"),
}


def write_column(path: str | Path, column_type: ColumnType, values: Iterable[object]) -> None:
    """Write validated values in order to one column file."""
    payload = bytearray()
    row_count = 0
    for value in values:
        value = validate(value, column_type)
        if isinstance(value, str):
            encoded = value.encode("utf-8")
            if len(encoded) > 0xFFFFFFFF:
                raise ValidationError("String exceeds the column file length limit")
            payload.extend(_STRING_LENGTH.pack(len(encoded)))
            payload.extend(encoded)
        else:
            payload.extend(_FIXED_FORMATS[column_type].pack(value))
        row_count += 1

    header = _HEADER.pack(_MAGIC, _VERSION, _TYPE_CODES[column_type], row_count)
    Path(path).write_bytes(header + zlib.compress(payload))


def read_column(path: str | Path) -> tuple[ColumnType, list[int | float | str | bool]]:
    """Read and verify one column file."""
    data = Path(path).read_bytes()
    if len(data) < _HEADER.size:
        raise CorruptionError("Truncated column file header")
    magic, version, code, row_count = _HEADER.unpack_from(data)
    if magic != _MAGIC or version != _VERSION or code not in _COLUMN_TYPES:
        raise CorruptionError("Invalid column file header")
    column_type = _COLUMN_TYPES[code]

    stream = zlib.decompressobj()
    try:
        payload = stream.decompress(memoryview(data)[_HEADER.size :])
    except zlib.error as exc:
        raise CorruptionError("Invalid column file zlib stream") from exc
    if not stream.eof or stream.unused_data:
        raise CorruptionError("Incomplete zlib stream or trailing compressed data")

    if column_type is ColumnType.STR:
        return column_type, _read_strings(payload, row_count)

    value_format = _FIXED_FORMATS[column_type]
    if len(payload) != row_count * value_format.size:
        raise CorruptionError("Column payload size does not match row count")
    if column_type is ColumnType.BOOL and any(byte > 1 for byte in payload):
        raise CorruptionError("Invalid boolean in column file")
    values = [value for (value,) in value_format.iter_unpack(payload)]
    if column_type is ColumnType.FLOAT and not all(map(math.isfinite, values)):
        raise CorruptionError("Non-finite float in column file")
    return column_type, values


def _read_strings(payload: bytes, row_count: int) -> list[str]:
    values = []
    offset = 0
    for _ in range(row_count):
        if offset + _STRING_LENGTH.size > len(payload):
            raise CorruptionError("Truncated string length in column file")
        (size,) = _STRING_LENGTH.unpack_from(payload, offset)
        offset += _STRING_LENGTH.size
        end = offset + size
        if end > len(payload):
            raise CorruptionError("Truncated string in column file")
        try:
            values.append(payload[offset:end].decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise CorruptionError("Invalid UTF-8 in column file") from exc
        offset = end
    if offset != len(payload):
        raise CorruptionError("Trailing bytes in column payload")
    return values
