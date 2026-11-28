"""Append-only JSON Lines storage for System Tables."""

import json
import os
from collections.abc import Iterator
from pathlib import Path

from pipedb.errors import CorruptionError

ENCODING = "utf-8"


class JsonlFile:
    """Store JSON objects in append order."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)

    @staticmethod
    def _reject_constant(value: str) -> None:
        raise ValueError(f"Invalid JSON constant {value}")

    @staticmethod
    def _complete_end(fd: int, end: int) -> int:
        """Find the byte offset just after the last newline."""
        while end:
            start = max(0, end - 8192)
            block = os.pread(fd, end - start, start)
            newline = block.rfind(b"\n")
            if newline != -1:
                return start + newline + 1
            end = start
        return 0

    def append(self, record: dict) -> None:
        """Append a record and sync the file before returning."""
        line = json.dumps(record, allow_nan=False, separators=(",", ":")).encode(ENCODING) + b"\n"

        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        try:
            end = os.lseek(fd, 0, os.SEEK_END)
            complete_end = self._complete_end(fd, end)
            if complete_end != end:
                os.ftruncate(fd, complete_end)
                os.fsync(fd)
            if os.write(fd, line) != len(line):
                raise OSError(f"Short write appending to {self.path}")
            os.fsync(fd)
        finally:
            os.close(fd)

    def read_all(self) -> list[dict]:
        """Read complete records in order, ignoring a torn tail."""
        return list(self.iter_records())

    def iter_records(self) -> Iterator[dict]:
        """Yield complete records in order, ignoring a torn tail."""
        try:
            file = self.path.open("rb")
        except FileNotFoundError:
            return

        with file:
            for line_number, line in enumerate(file, start=1):
                if not line.endswith(b"\n"):
                    break
                try:
                    record = json.loads(line.decode(ENCODING), parse_constant=self._reject_constant)
                    if not isinstance(record, dict):
                        raise ValueError("Expected a JSON object")
                except ValueError as exc:
                    raise CorruptionError(
                        f"{self.path}: invalid JSONL at line {line_number}"
                    ) from exc
                yield record
