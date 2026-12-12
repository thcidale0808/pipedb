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
from pipedb.core.scan import scan_parts
from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType
from pipedb.errors import LockedError, SqlUnsupportedError
from pipedb.pg.catalog import FUNCTIONS, find_setting, find_table
from pipedb.sql import ast
from pipedb.sql.binding import bind
from pipedb.sql.executor import Result, output_columns, run
from pipedb.sql.parser import parse
from pipedb.sql.planner import plan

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
            rows = scan_parts(self._data_dir, table, snapshot, columns)

        return self._while_open(rows)

    def execute(self, sql: str, params: Sequence[object] = ()) -> Result:
        """Run one SQL statement and return its Result; a SELECT reads its rows lazily."""
        self._check_open()
        statement = bind(parse(sql), params)
        match statement:
            case ast.Select():
                with self._operation_lock:
                    self._check_open()
                    tree = plan(statement, self._system)
                rows = self._while_open(run(tree, self._data_dir))
                return Result(None, output_columns(tree), rows)
            case ast.SelectFunctions(functions):
                names = [function.name for function in functions]
                row = tuple(FUNCTIONS[name] for name in names)
                return Result(None, [(name, ColumnType.STR) for name in names], [row])
            case ast.CreateTable(table, columns, sort_key):
                self.create_table(table, list(columns), list(sort_key))
                return Result("CREATE TABLE")
            case ast.Insert(table, columns, rows, schema):
                if find_table(schema, table) is not None:
                    raise SqlUnsupportedError(
                        f"INSERT into the virtual table {table!r} is not supported", position=0
                    )
                values = [[literal.value for literal in row] for row in rows]
                self.insert_from_statement(table, columns, values)
                return Result(f"INSERT 0 {len(values)}")
            case ast.Show(name):
                setting = find_setting(name)
                if setting is None:
                    raise SqlUnsupportedError(f"SHOW {name} is not supported", position=0)
                name, value = setting
                return Result("SHOW", [(name, ColumnType.STR)], [(value,)])
            case ast.Set() | ast.SetTransaction():
                return Result("SET")
            case ast.Begin() | ast.Commit() | ast.Rollback():
                return Result(type(statement).__name__.upper())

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
