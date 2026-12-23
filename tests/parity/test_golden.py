"""The fixtures of the Rust tests are still what Python pipedb does."""

import pytest

from . import golden


@pytest.mark.parametrize("name", golden.BUILDERS)
def test_fixtures_are_current(name):
    saved = (golden.FIXTURES / f"{name}.json").read_text(encoding="utf-8")
    assert golden.build(name) == saved, f"run python -m tests.parity.golden {name}"
