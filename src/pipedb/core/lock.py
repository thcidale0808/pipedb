"""Exclusive lock for a data directory."""

import errno
import fcntl
import os
from pathlib import Path
from types import TracebackType
from typing import Self

from pipedb.errors import LockedError


class DirLock:
    """Hold an exclusive lock on the data directory's persistent LOCK file."""

    def __init__(self, data_dir: str | os.PathLike[str]) -> None:
        self._path = Path(data_dir) / "LOCK"
        self._fd: int | None = None

    def acquire(self) -> None:
        if self._fd is not None:
            raise LockedError(f"Data directory is already locked: {self._path.parent}")

        fd = os.open(self._path, os.O_CREAT | os.O_RDWR, 0o666)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException as exc:
            os.close(fd)
            if isinstance(exc, OSError) and exc.errno in (errno.EACCES, errno.EAGAIN):
                raise LockedError(f"Data directory is already locked: {self._path.parent}") from exc
            raise
        self._fd = fd

    def release(self) -> None:
        if self._fd is not None:
            fd, self._fd = self._fd, None
            os.close(fd)

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release()
