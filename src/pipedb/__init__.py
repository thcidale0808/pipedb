"""pipedb."""

from pipedb.core.database import Database as _Database

__version__ = "0.1.0"
__all__ = ["open"]

open = _Database.open
