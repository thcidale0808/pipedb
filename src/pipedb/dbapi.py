"""PEP 249 (DB-API 2.0) driver for a Database in this process."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime, time
from itertools import islice
from os import PathLike
from types import TracebackType
from typing import Any, Self

from pipedb.core.database import Database
from pipedb.core.types import ColumnType
from pipedb.errors import LockedError, PipeDBError, ValidationError
from pipedb.pg.catalog import VirtualTable
from pipedb.sql import ast
from pipedb.sql.binding import bind
from pipedb.sql.executor import Result, Row
from pipedb.sql.parser import Parser

apilevel = "2.0"
threadsafety = 2  # threads may share a Connection, but not a Cursor
paramstyle = "qmark"

# -- exceptions ------------------------------------------------------------------------


class Warning(Exception):
    """Required by PEP 249; pipedb never raises it."""


class Error(Exception):
    """Base class of the driver's errors.

    ``code`` is the code of the pipedb error this one wraps, such as ``LOCKED``, or ``None`` when
    the driver found the problem itself. The pipedb error is ``__cause__``.
    """

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        self.code = code


class InterfaceError(Error):
    """The driver was misused, such as by using a closed Connection or Cursor."""


class DatabaseError(Error):
    """The Database reported an error."""


class DataError(DatabaseError):
    """A value is invalid."""


class OperationalError(DatabaseError):
    """The Database cannot work now: its data directory is locked, or the disk failed."""


class IntegrityError(DatabaseError):
    """Required by PEP 249; pipedb has no constraints, so it never raises it."""


class InternalError(DatabaseError):
    """Stored data is corrupt."""


class ProgrammingError(DatabaseError):
    """The SQL, its parameters or the order of the calls is wrong."""


class NotSupportedError(DatabaseError):
    """The SQL uses a feature pipedb does not support."""


class _WrapErrors:
    """A context manager that raises errors from the Database as PEP 249 exceptions."""

    CLASSES = {
        "LOCKED": OperationalError,
        "TABLE_EXISTS": ProgrammingError,
        "TABLE_NOT_FOUND": ProgrammingError,
        "SCHEMA_INVALID": ProgrammingError,
        "VALUE_INVALID": DataError,
        "DATA_CORRUPT": InternalError,
        "PART_WRITE_FAILED": OperationalError,
        "PARAM_COUNT": ProgrammingError,
        "SQL_SYNTAX": ProgrammingError,
        "SQL_UNSUPPORTED": NotSupportedError,
    }

    def __init__(self, connection: Connection | None = None) -> None:
        self._connection = connection

    def __enter__(self) -> None:
        pass

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        match exc_value:
            case LockedError() if self._connection is not None and self._connection.closed:
                # Another thread closed the Connection during the call, so retrying cannot help.
                raise InterfaceError("Connection is closed") from exc_value
            case PipeDBError(code=code):
                error = self.CLASSES.get(code, DatabaseError)
                raise error(str(exc_value), code=code) from exc_value
            case OSError():
                raise OperationalError(str(exc_value)) from exc_value
            case ValueError():  # such as a path with a NUL character
                raise ProgrammingError(str(exc_value)) from exc_value


# -- types -----------------------------------------------------------------------------


class _TypeObject:
    """Equal to the type code of every column type it stands for."""

    def __init__(self, *types: ColumnType) -> None:
        self._types = types

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _TypeObject):
            return self is other
        return other in self._types

    # One type object equals several type codes, so no hash could match all of them.
    __hash__ = None


STRING = _TypeObject(ColumnType.STR)
NUMBER = _TypeObject(ColumnType.INT, ColumnType.FLOAT)
BOOLEAN = _TypeObject(ColumnType.BOOL)  # not in PEP 249, which has no type object for bool
# Required by PEP 249, but no pipedb column has these types.
BINARY = _TypeObject()
DATETIME = _TypeObject()
ROWID = _TypeObject()

# Also required by PEP 249. Using one of these values as a parameter raises DataError.
Date = date
Time = time
Timestamp = datetime
Binary = bytes
DateFromTicks = date.fromtimestamp
TimestampFromTicks = datetime.fromtimestamp


def TimeFromTicks(ticks: float) -> time:
    """Return the local time of day at ``ticks`` seconds since the epoch."""
    return datetime.fromtimestamp(ticks).time()


# -- connections and cursors -----------------------------------------------------------

_Description = tuple[str, ColumnType, None, None, None, None, None]


def connect(path: str | PathLike[str]) -> Connection:
    """Open the Database at ``path`` and hold its data directory lock until the Connection closes.

    Only one Connection can be open per data directory; another raises ``OperationalError``.
    """
    with _WrapErrors():
        return Connection(Database.open(path))


class Connection:
    """An open Database. Every INSERT commits at once.

    Leaving a ``with`` block closes the Connection, and so does garbage collection once neither
    the Connection nor any of its Cursors is in use.

    There is no ``rollback``: PEP 249 leaves it out for a database without transactions.
    """

    def __init__(self, database: Database) -> None:
        self._database = database
        self.closed = False

    def cursor(self) -> Cursor:
        """Return a new Cursor; each one has its own result."""
        self._open_database()
        return Cursor(self)

    def commit(self) -> None:
        """Do nothing, because every INSERT has already committed."""
        self._open_database()

    def close(self) -> None:
        """Release the data directory lock; closing again does nothing."""
        if not self.closed:
            self.closed = True
            with _WrapErrors():
                self._database.close()

    def __enter__(self) -> Self:
        self._open_database()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()

    def _open_database(self) -> Database:
        if self.closed:
            raise InterfaceError("Connection is closed")
        return self._database


class Cursor:
    """Runs statements and holds the result of the last one.

    ``description`` has one 7-item tuple per output column, of which only the name and the type
    code are set. It is ``None`` when the last statement returned no rows.

    ``rowcount`` is the number of rows inserted or read. A SELECT reads its rows lazily, so it is
    -1 until a fetch finds that there are no more: ``fetchall()``, or a fetch that returns fewer
    rows than asked for. It is also -1 for statements without a count.
    """

    def __init__(self, connection: Connection) -> None:
        self.connection = connection
        self.arraysize = 1
        self._closed = False
        self._reset()

    def execute(self, operation: str, parameters: Sequence[object] = ()) -> None:
        """Run one SQL statement, with ``parameters`` replacing its ``?`` parameters.

        A SELECT sees the rows committed before this call, whenever they are fetched.
        """
        database = self._open_database()
        self._reset()
        self._check_parameters(parameters)
        with _WrapErrors(self.connection):
            result = database.execute(operation, parameters)
        self.rowcount = self._row_count(result)
        if result.columns:
            self._result = result
            self.description = [
                (name, column_type, None, None, None, None, None)
                for name, column_type in result.columns
            ]

    def executemany(self, operation: str, seq_of_parameters: Iterable[Sequence[object]]) -> None:
        """Run an INSERT once for each item of ``seq_of_parameters``.

        All the rows go into one Part, so they are inserted together or, on an error, not at all.
        Any other statement raises ``ProgrammingError``.
        """
        database = self._open_database()
        self._reset()
        with _WrapErrors(self.connection):
            parser = Parser(operation)
            start = parser.current.pos
            statement = parser.parse_statement()
        if not isinstance(statement, ast.Insert):
            raise ProgrammingError("executemany() can only run INSERT")
        with _WrapErrors(self.connection):
            VirtualTable.reject_write("INSERT", statement.schema, statement.table, start)
        values = []
        for parameters in seq_of_parameters:  # its own errors are the caller's, so not wrapped
            self._check_parameters(parameters)
            with _WrapErrors(self.connection):
                bound = bind(statement, parameters)
            values += [[literal.value for literal in row] for row in bound.rows]
        with _WrapErrors(self.connection):
            try:
                database.insert_from_statement(statement.table, statement.columns, values)
            except ValidationError:
                # With no rows this is the only complaint left: the Table and columns are right.
                if values:
                    raise
        self.rowcount = len(values)

    def fetchone(self) -> Row | None:
        """Return the next row, or ``None`` when there are no more."""
        rows = self._fetch(1)
        return rows[0] if rows else None

    def fetchmany(self, size: int | None = None) -> list[Row]:
        """Return the next ``size`` rows, or ``arraysize`` rows by default."""
        size = self.arraysize if size is None else size
        if size < 0:
            raise ProgrammingError(f"Cannot fetch {size} rows")
        return self._fetch(size)

    def fetchall(self) -> list[Row]:
        """Return the remaining rows."""
        return self._fetch(None)

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Row:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def setinputsizes(self, sizes: Sequence[Any]) -> None:
        """Do nothing; PEP 249 requires the method."""

    def setoutputsize(self, size: int, column: int | None = None) -> None:
        """Do nothing; PEP 249 requires the method."""

    def close(self) -> None:
        """Drop the result; closing again does nothing."""
        self._closed = True
        self._reset()

    def _reset(self) -> None:
        self._result: Result | None = None
        self.description: list[_Description] | None = None
        self.rowcount = -1

    def _open_database(self) -> Database:
        if self._closed:
            raise InterfaceError("Cursor is closed")
        return self.connection._open_database()

    def _fetch(self, count: int | None) -> list[Row]:
        self._open_database()
        result = self._result
        if result is None:
            raise ProgrammingError("There are no rows to fetch: execute a SELECT first")
        try:
            with _WrapErrors(self.connection):
                rows = list(islice(result, count))
        except KeyboardInterrupt:
            # The rows read so far are lost, so a later fetch must not carry on after them.
            self._reset()
            raise
        self.rowcount = self._row_count(result)
        return rows

    @staticmethod
    def _check_parameters(parameters: object) -> None:
        # A string is a sequence too, but passing one means a forgotten ``(value,)``.
        if not isinstance(parameters, Sequence) or isinstance(
            parameters, (str, bytes, bytearray, memoryview)
        ):
            raise ProgrammingError(
                f"Parameters must be a tuple or list, got {type(parameters).__name__}"
            )

    @staticmethod
    def _row_count(result: Result) -> int:
        """Return the count at the end of the command tag, or -1 if it has none (yet)."""
        count = (result.tag or "").rpartition(" ")[2]
        return int(count) if count.isdecimal() else -1
