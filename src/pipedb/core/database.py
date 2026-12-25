"""Open a Database and hold its data directory lock."""

from collections.abc import Iterator, Sequence
from os import PathLike
from pathlib import Path
from threading import Lock
from types import TracebackType
from typing import Self

from pipedb.core.create import create_table
from pipedb.core.insert import _get_table, insert_from_file, insert_from_statement
from pipedb.core.lock import DirLock
from pipedb.core.scan import SnapshotScan
from pipedb.core.system import SystemTables
from pipedb.errors import LockedError

_Row = tuple[int | float | str | bool, ...]


class Database:
    """An open Database with exclusive access to its data directory."""

    def __init__(self, data_dir: Path, lock: DirLock, system: SystemTables) -> None:
        self._data_dir = data_dir
        self._lock = lock
        self._system = system
        self._operation_lock = Lock()
        self._closed = False

    @classmethod
    def open(cls, path: str | PathLike[str]) -> Self:
        """Create the data directory if needed, lock it, and recover its System Tables."""
        data_dir = Path(path).absolute()
        data_dir.mkdir(parents=True, exist_ok=True)
        lock = DirLock(data_dir)
        lock.acquire()
        try:
            system = SystemTables.bootstrap(data_dir)
            system.recover()
            return cls(data_dir, lock, system)
        except BaseException:
            lock.release()
            raise

    def create_table(self, name: str, columns: list[tuple[str, str]], sort_key: list[str]) -> int:
        """Create a Table and return its Operation ID."""
        with self._operation_lock:
            if self._closed:
                raise LockedError(f"Database is closed: {self._data_dir}")
            return create_table(self._data_dir, self._system, name, columns, sort_key)

    def insert_from_statement(
        self, table_name: str, columns: Sequence[str], values: Sequence[Sequence[object]]
    ) -> int:
        """Insert rows as one Part and return the Operation ID."""
        with self._operation_lock:
            if self._closed:
                raise LockedError(f"Database is closed: {self._data_dir}")
            return insert_from_statement(self._data_dir, self._system, table_name, columns, values)

    def insert_from_file(
        self,
        table_name: str,
        path: str | PathLike[str],
        file_type: str = "csv",
        chunk_size: int = 10_000,
    ) -> list[int]:
        """Insert a CSV file as one Part per Chunk and return the Operation IDs."""
        with self._operation_lock:
            if self._closed:
                raise LockedError(f"Database is closed: {self._data_dir}")
            return insert_from_file(
                self._data_dir, self._system, table_name, Path(path), file_type, chunk_size
            )

    def scan(self, table_name: str, columns: Sequence[str] | None = None) -> Iterator[_Row]:
        """Capture the Active Parts and return their rows lazily in Sort Key order."""
        with self._operation_lock:
            self._check_open()
            table = _get_table(self._system, table_name)
            snapshot = self._system.active_parts(table_name)
            rows = SnapshotScan(self._data_dir, table, snapshot, columns)

        return self._while_open(iter(rows))

    def _while_open(self, rows: Iterator[_Row]) -> Iterator[_Row]:
        """Yield ``rows``, raising LockedError once the Database closes."""
        while True:
            self._check_open()
            row = next(rows, None)
            if row is None:
                return
            self._check_open()
            yield row

    def _check_open(self) -> None:
        if self._closed:
            raise LockedError(f"Database is closed: {self._data_dir}")

    def close(self) -> None:
        """Release the data directory lock."""
        with self._operation_lock:
            self._lock.release()
            self._closed = True

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
