import multiprocessing
from collections.abc import Callable
from pathlib import Path

import pytest

from pipedb.core.lock import DirLock
from pipedb.errors import LockedError


def _expect_locked(data_dir: Path) -> None:
    with pytest.raises(LockedError):
        DirLock(data_dir).acquire()


def _acquire_and_exit(data_dir: Path) -> None:
    lock = DirLock(data_dir)
    lock.acquire()


def _run_in_child(target: Callable[[Path], None], data_dir: Path) -> None:
    process = multiprocessing.get_context("spawn").Process(target=target, args=(data_dir,))
    process.start()
    try:
        process.join(timeout=10)
        assert process.exitcode == 0
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        process.close()


def test_acquire_rejects_another_process_until_release(data_dir: Path) -> None:
    lock = DirLock(data_dir)
    lock.acquire()
    try:
        _run_in_child(_expect_locked, data_dir)
    finally:
        lock.release()

    assert (data_dir / "LOCK").is_file()
    _run_in_child(_acquire_and_exit, data_dir)


def test_process_exit_releases_lock(data_dir: Path) -> None:
    _run_in_child(_acquire_and_exit, data_dir)
    assert (data_dir / "LOCK").is_file()

    with DirLock(data_dir):
        _run_in_child(_expect_locked, data_dir)


def test_context_manager_releases_lock_on_exception(data_dir: Path) -> None:
    with pytest.raises(RuntimeError, match="body failed"), DirLock(data_dir):
        raise RuntimeError("body failed")

    assert (data_dir / "LOCK").is_file()
    with DirLock(data_dir):
        pass


def test_same_instance_can_be_reused_after_release(data_dir: Path) -> None:
    lock = DirLock(data_dir)
    with lock:
        with pytest.raises(LockedError):
            lock.acquire()

    lock.release()
    with lock:
        pass
