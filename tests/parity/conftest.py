"""Shared by the parity tests. Build first: ``cargo build --manifest-path rust/Cargo.toml``."""

import os
from pathlib import Path

import pytest

_DEFAULT = Path(__file__).parents[2] / "rust" / "target" / "debug" / "pipedb"


@pytest.fixture(scope="session")
def rust_binary() -> Path:
    """Return the Rust ``pipedb`` binary, skipping the test when it is not built."""
    binary = Path(os.environ.get("PIPEDB_RUST_BINARY", _DEFAULT))
    if not binary.is_file():
        pytest.skip(f"Rust binary not built: {binary}")
    return binary
