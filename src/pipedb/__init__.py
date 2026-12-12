"""pipedb."""

from os import PathLike as _PathLike

from pipedb import errors
from pipedb.core.database import Database as _Database
from pipedb.core.interface import Database
from pipedb.dbapi import connect

__version__ = "0.1.0"
__all__ = ["Database", "connect", "errors", "open"]


def open(path: str | _PathLike[str]) -> Database:
    """Open a Database and hold its data directory lock until it closes."""
    return _Database.open(path)
