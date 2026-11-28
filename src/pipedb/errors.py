"""Exceptions raised by pipedb."""


class PipeDBError(Exception):
    """Base exception for pipedb errors."""


class LockedError(PipeDBError):
    """The data directory is already locked."""


class TableExistsError(PipeDBError):
    """The Table already exists."""


class TableNotFoundError(PipeDBError):
    """The requested Table does not exist."""


class SchemaError(PipeDBError):
    """A Table definition is invalid or columns do not match."""


class ValidationError(PipeDBError):
    """A value is invalid."""


class CorruptionError(PipeDBError):
    """Stored data is corrupt."""
