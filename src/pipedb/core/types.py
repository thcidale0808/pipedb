"""Column types and validation for statement inserts and CSV fields."""

import math
import re
from enum import StrEnum

from pipedb.errors import SchemaError, ValidationError

_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class ColumnType(StrEnum):
    INT = "int"
    FLOAT = "float"
    STR = "str"
    BOOL = "bool"


def validate(value: object, column_type: ColumnType) -> int | float | str | bool:
    """Return a value suitable for storage in the given column type."""
    if column_type is ColumnType.INT and isinstance(value, int) and not isinstance(value, bool):
        if _INT64_MIN <= value <= _INT64_MAX:
            return value
        raise ValidationError("Integer is outside the int64 range")

    if column_type is ColumnType.FLOAT:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            try:
                number = float(value)
            except OverflowError as exc:
                raise ValidationError("Number is outside the float64 range") from exc
            if math.isfinite(number):
                return number
            raise ValidationError("Float must be finite")

    if column_type is ColumnType.STR and isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValidationError("String must be encodable as UTF-8") from exc
        return value

    if column_type is ColumnType.BOOL and isinstance(value, bool):
        return value

    raise ValidationError(f"Expected {column_type}, got {type(value).__name__}")


def parse(text: str, column_type: ColumnType) -> int | float | str | bool:
    """Parse and validate a CSV field for the given column type."""
    if not isinstance(text, str) or not text:
        raise ValidationError("Expected a non-empty CSV field")

    value: object = text
    try:
        if column_type is ColumnType.INT:
            value = int(text)
        elif column_type is ColumnType.FLOAT:
            value = float(text)
        elif column_type is ColumnType.BOOL:
            token = text.lower()
            if token not in ("true", "false"):
                raise ValidationError("Expected true or false in a CSV field")
            value = token == "true"
    except ValueError as exc:
        raise ValidationError(f"Invalid {column_type} CSV field") from exc

    return validate(value, column_type)


def validate_identifier(name: object) -> None:
    """Check that a Table or column name can be used as a path component."""
    if not isinstance(name, str) or _IDENTIFIER.fullmatch(name) is None:
        raise SchemaError(f"Invalid Table or column name {name!r}")
