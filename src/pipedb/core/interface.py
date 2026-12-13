"""Public Database protocol."""

from collections.abc import Iterator, Sequence
from os import PathLike
from types import TracebackType
from typing import Protocol, Self

from pipedb.pg.catalog import DEFAULT_SESSION, Session
from pipedb.sql.executor import Description, Result


class Database(Protocol):
    """An open Database with exclusive access to its data directory."""

    @classmethod
    def open(cls, path: str | PathLike[str]) -> Self:
        """Lock the data directory and recover its System Tables."""
        ...

    def create_table(self, name: str, columns: list[tuple[str, str]], sort_key: list[str]) -> int:
        """Create a Table and return its Operation ID."""
        ...

    def insert_from_statement(
        self, table_name: str, columns: Sequence[str], values: Sequence[Sequence[object]]
    ) -> int:
        """Insert rows as one Part and return the Operation ID.

        A row that is not a tuple, list or similar, such as a bare string, raises ValidationError.
        """
        ...

    def insert_from_file(
        self,
        table_name: str,
        path: str | PathLike[str],
        file_type: str = "csv",
        chunk_size: int = 10_000,
    ) -> list[int]:
        """Insert one Part per CSV Chunk and return their Operation IDs."""
        ...

    def scan(
        self, table_name: str, columns: Sequence[str] | None = None
    ) -> Iterator[tuple[int | float | str | bool, ...]]:
        """Capture the Active Parts now and yield their rows lazily in Sort Key order.

        Use the requested column order, or Table order when columns is None.
        An empty projection, duplicate column, or unknown column raises SchemaError.
        Advancing the iterator after the Database closes raises LockedError.
        """
        ...

    def execute(
        self, sql: str, params: Sequence[object] = (), session: Session = DEFAULT_SESSION
    ) -> Result:
        """Run one SQL statement, with params replacing its ``?`` or ``$n`` parameters.

        CREATE TABLE and INSERT finish before this returns. A SELECT captures the Active Parts
        now and reads its rows lazily; advancing it after the Database closes raises LockedError.
        EXPLAIN returns the Query Plan as one text column, ``QUERY PLAN``, without reading any
        Part; EXPLAIN ANALYZE also runs the whole Query before this returns.
        BEGIN, COMMIT, ROLLBACK and SET do nothing: every INSERT commits at once, so ROLLBACK
        cannot undo it. Missing or extra params raise ParameterCountError,
        which is also a ValueError. Params that are not a row of values, such as a bare
        string or a dict, raise a plain ValueError. DEALLOCATE does nothing here,
        because only a connection to the Server has prepared statements.

        The Postgres tables in ``pg_catalog`` and ``information_schema`` describe the Tables.
        They are read-only, and the only ones whose rows can hold None, for NULL. SHOW gives a
        setting's fixed value; SET does not change it. ``session`` has the database and user names
        that these report.

        An unqualified name that a ``pg_catalog`` table has, such as ``pg_type``, means that table.
        A Table of the same name needs its schema: ``public.pg_type``.
        """
        ...

    def describe(self, sql: str) -> Description:
        """Return the types of a statement's parameters and output columns without running it.

        Each parameter gets the type of what it is compared with or inserted into. An unknown
        Table, or an unknown column in a SELECT, raises the same error as ``execute``.
        """
        ...

    def close(self) -> None:
        """Release the data directory lock."""
        ...

    def __enter__(self) -> Self:
        """Return the open Database."""
        ...

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the Database when leaving the context."""
        ...
