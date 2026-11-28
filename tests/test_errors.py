from pathlib import Path

import pytest

from pipedb.errors import (
    CorruptionError,
    LockedError,
    PipeDBError,
    SchemaError,
    TableExistsError,
    TableNotFoundError,
    ValidationError,
)


def test_base_error_is_exception() -> None:
    assert issubclass(PipeDBError, Exception)


@pytest.mark.parametrize(
    "error_type",
    [
        LockedError,
        TableExistsError,
        TableNotFoundError,
        SchemaError,
        ValidationError,
        CorruptionError,
    ],
)
def test_errors_share_base_and_preserve_message(error_type: type[PipeDBError]) -> None:
    assert issubclass(error_type, PipeDBError)
    message = "Something went wrong"
    with pytest.raises(PipeDBError) as caught:
        raise error_type(message)
    assert type(caught.value) is error_type
    assert str(caught.value) == message
    assert caught.value.args == (message,)


@pytest.mark.parametrize("case", [0, 1])
def test_data_dir_is_fresh_tmp_path(data_dir: Path, tmp_path: Path, case: int) -> None:
    assert data_dir == tmp_path
    assert data_dir.is_dir()
    assert list(data_dir.iterdir()) == []
    (data_dir / f"marker-{case}").touch()
