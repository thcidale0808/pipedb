from pathlib import Path

import pytest


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    """Provide a fresh data directory for each test."""
    return tmp_path
