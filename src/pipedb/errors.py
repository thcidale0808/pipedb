"""Exceptions raised by pipedb."""


class PipeDBError(Exception):
    """Base exception for pipedb errors."""

    code = "PIPEDB_ERROR"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.code = type(self).code if code is None else code

    def __str__(self) -> str:
        return f"[{self.code}] {self.message}"


class LockedError(PipeDBError):
    """The data directory is already locked."""

    code = "LOCKED"


class TableExistsError(PipeDBError):
    """The Table already exists."""

    code = "TABLE_EXISTS"


class TableNotFoundError(PipeDBError):
    """The requested Table does not exist."""

    code = "TABLE_NOT_FOUND"


class SchemaError(PipeDBError):
    """A Table definition is invalid or columns do not match."""

    code = "SCHEMA_INVALID"


class ValidationError(PipeDBError):
    """A value is invalid."""

    code = "VALUE_INVALID"


class CorruptionError(PipeDBError):
    """Stored data is corrupt."""

    code = "DATA_CORRUPT"


class CsvInsertError(PipeDBError):
    """A CSV Chunk failed after zero or more Chunks committed."""

    code = "PART_WRITE_FAILED"

    def __init__(
        self,
        message: str,
        *,
        op_ids: list[int],
        chunk: int,
        row: int | None = None,
        code: str | None = None,
    ) -> None:
        super().__init__(message, code=code)
        self.op_ids = op_ids.copy()
        self.committed_chunks = len(op_ids)
        self.chunk = chunk
        self.row = row


class ParameterCountError(PipeDBError, ValueError):
    """A statement was given more or fewer values than it has parameters."""

    code = "PARAM_COUNT"


class SqlSyntaxError(PipeDBError):
    """SQL text could not be tokenized or parsed.

    ``position`` is the 0-based character offset in the SQL text where the problem was found.
    ``reason`` is the message without that position.
    """

    code = "SQL_SYNTAX"

    def __init__(self, message: str, *, position: int, code: str | None = None) -> None:
        super().__init__(f"{message} at position {position}", code=code)
        self.reason = message
        self.position = position


class SqlUnsupportedError(PipeDBError):
    """SQL text is valid SQL but uses a feature pipedb does not support, such as ``JOIN``.

    ``position`` is the 0-based character offset of the unsupported construct.
    ``reason`` is the message without that position.
    """

    code = "SQL_UNSUPPORTED"

    def __init__(self, message: str, *, position: int, code: str | None = None) -> None:
        super().__init__(f"{message} at position {position}", code=code)
        self.reason = message
        self.position = position
