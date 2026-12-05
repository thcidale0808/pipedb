import pytest

from pipedb.core.insert import parse
from pipedb.core.types import ColumnType, validate, validate_identifier
from pipedb.errors import SchemaError, ValidationError


def test_column_type_values() -> None:
    assert {column_type.value for column_type in ColumnType} == {"int", "float", "str", "bool"}


@pytest.mark.parametrize("column_type", list(ColumnType))
def test_nulls_are_rejected(column_type: ColumnType) -> None:
    with pytest.raises(ValidationError):
        validate(None, column_type)
    with pytest.raises(ValidationError):
        parse("", column_type)


@pytest.mark.parametrize(
    ("value", "column_type", "expected"),
    [
        (-(2**63), ColumnType.INT, -(2**63)),
        (2**63 - 1, ColumnType.INT, 2**63 - 1),
        (42, ColumnType.FLOAT, 42.0),
        (1.25, ColumnType.FLOAT, 1.25),
        ("", ColumnType.STR, ""),
        ("café 🐍", ColumnType.STR, "café 🐍"),
        (True, ColumnType.BOOL, True),
        (False, ColumnType.BOOL, False),
    ],
)
def test_validate(value: object, column_type: ColumnType, expected: object) -> None:
    result = validate(value, column_type)
    assert result == expected
    assert type(result) is type(expected)


@pytest.mark.parametrize(
    ("value", "column_type"),
    [
        (True, ColumnType.INT),
        (-(2**63) - 1, ColumnType.INT),
        (2**63, ColumnType.INT),
        (1.0, ColumnType.INT),
        ("1", ColumnType.INT),
        (True, ColumnType.FLOAT),
        ("1.0", ColumnType.FLOAT),
        (10**400, ColumnType.FLOAT),
        (float("nan"), ColumnType.FLOAT),
        (float("inf"), ColumnType.FLOAT),
        (float("-inf"), ColumnType.FLOAT),
        (b"text", ColumnType.STR),
        ("\ud800", ColumnType.STR),
        (1, ColumnType.BOOL),
        (0, ColumnType.BOOL),
        ("true", ColumnType.BOOL),
    ],
)
def test_validate_invalid_value(value: object, column_type: ColumnType) -> None:
    with pytest.raises(ValidationError):
        validate(value, column_type)


@pytest.mark.parametrize(
    ("text", "column_type", "expected"),
    [
        ("-9223372036854775808", ColumnType.INT, -(2**63)),
        ("9223372036854775807", ColumnType.INT, 2**63 - 1),
        ("-1.25e2", ColumnType.FLOAT, -125.0),
        (" café ", ColumnType.STR, " café "),
        ("TrUe", ColumnType.BOOL, True),
        ("FALSE", ColumnType.BOOL, False),
    ],
)
def test_parse(text: str, column_type: ColumnType, expected: object) -> None:
    result = parse(text, column_type)
    assert result == expected
    assert type(result) is type(expected)


@pytest.mark.parametrize(
    ("text", "column_type"),
    [
        ("1.0", ColumnType.INT),
        ("9223372036854775808", ColumnType.INT),
        ("bad", ColumnType.FLOAT),
        ("NaN", ColumnType.FLOAT),
        ("inf", ColumnType.FLOAT),
        ("-inf", ColumnType.FLOAT),
        ("1e999", ColumnType.FLOAT),
        ("1", ColumnType.BOOL),
        ("0", ColumnType.BOOL),
        ("yes", ColumnType.BOOL),
        (" true ", ColumnType.BOOL),
    ],
)
def test_parse_invalid_field(text: str, column_type: ColumnType) -> None:
    with pytest.raises(ValidationError):
        parse(text, column_type)


@pytest.mark.parametrize("name", ["a", "_", "Event_42"])
def test_valid_identifier(name: str) -> None:
    validate_identifier(name)


@pytest.mark.parametrize(
    "name", ["", "42event", "a-b", "a b", "café", "../events", "a/b", "a\\b", "name\n", None]
)
def test_invalid_identifier(name: object) -> None:
    with pytest.raises(SchemaError):
        validate_identifier(name)
