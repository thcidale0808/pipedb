"""Public Database protocol."""

from collections.abc import Iterator, Sequence
from os import PathLike
from types import TracebackType
from typing import Protocol, Self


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
