from pathlib import Path

import pytest

from pipedb.errors import (
    CorruptionError,
    CsvInsertError,
    LockedError,
    ParameterCountError,
    PipeDBError,
    SchemaError,
    TableExistsError,
    TableNotFoundError,
    ValidationError,
)


def test_base_error_is_exception() -> None:
    assert issubclass(PipeDBError, Exception)


@pytest.mark.parametrize(
    ("error_type", "code"),
    [
        (LockedError, "LOCKED"),
        (TableExistsError, "TABLE_EXISTS"),
        (TableNotFoundError, "TABLE_NOT_FOUND"),
        (SchemaError, "SCHEMA_INVALID"),
        (ValidationError, "VALUE_INVALID"),
        (CorruptionError, "DATA_CORRUPT"),
        (ParameterCountError, "PARAM_COUNT"),
    ],
)
def test_errors_share_base_and_preserve_message(error_type: type[PipeDBError], code: str) -> None:
    assert issubclass(error_type, PipeDBError)
    message = "Something went wrong"
    with pytest.raises(PipeDBError) as caught:
        raise error_type(message)
    assert type(caught.value) is error_type
    assert caught.value.code == code
    assert caught.value.message == message
    assert str(caught.value) == f"[{code}] {message}"
    assert caught.value.args == (message,)


def test_csv_insert_error_default_code() -> None:
    error = CsvInsertError("Chunk failed", op_ids=[2], chunk=1)
    assert error.code == "PART_WRITE_FAILED"
    assert str(error) == "[PART_WRITE_FAILED] Chunk failed"


def test_error_code_can_be_overridden() -> None:
    error = ValidationError("Invalid value", code="CUSTOM")
    assert str(error) == "[CUSTOM] Invalid value"


@pytest.mark.parametrize("case", [0, 1])
def test_data_dir_is_fresh_tmp_path(data_dir: Path, tmp_path: Path, case: int) -> None:
    assert data_dir == tmp_path
    assert data_dir.is_dir()
    assert list(data_dir.iterdir()) == []
    (data_dir / f"marker-{case}").touch()


def test_sql_syntax_error_carries_position() -> None:
    from pipedb.errors import SqlSyntaxError

    error = SqlSyntaxError("unexpected character '#'", position=7)
    assert isinstance(error, PipeDBError)
    assert error.code == "SQL_SYNTAX"
    assert error.position == 7
    assert error.reason == "unexpected character '#'"
    assert str(error) == "[SQL_SYNTAX] unexpected character '#' at position 7"


def test_sql_unsupported_error_carries_code_and_position() -> None:
    from pipedb.errors import SqlUnsupportedError

    error = SqlUnsupportedError("JOIN is not supported", position=16)
    assert isinstance(error, PipeDBError)
    assert error.code == "SQL_UNSUPPORTED"
    assert error.position == 16
    assert error.reason == "JOIN is not supported"
    assert str(error) == "[SQL_UNSUPPORTED] JOIN is not supported at position 16"
