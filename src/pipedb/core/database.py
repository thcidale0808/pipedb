"""Open a Database and hold its data directory lock."""

from os import PathLike
from pathlib import Path
from types import TracebackType
from typing import Self

from pipedb.core.lock import DirLock
from pipedb.core.system import SystemTables


class Database:
    """An open Database with exclusive access to its data directory."""

    def __init__(self, data_dir: Path, lock: DirLock, system: SystemTables) -> None:
        self._data_dir = data_dir
        self._lock = lock
        self._system = system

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

    def close(self) -> None:
        """Release the data directory lock."""
        self._lock.release()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
