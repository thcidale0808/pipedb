"""Describe a Query Plan as text for EXPLAIN and EXPLAIN ANALYZE."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Iterator, Sequence
from time import perf_counter

from pipedb.sql.executor import Measurement, Row
from pipedb.sql.plan import PlanNode


def explain(node: PlanNode) -> list[str]:
    """Return one line per Operator, each indented under its parent as Postgres does."""
    return _tree(operator.describe() for operator in _operators(node))


def explain_analyze(
    node: PlanNode, rows: Iterable[Row], measurements: Sequence[Measurement]
) -> list[str]:
    """Pull every row, then return the lines of ``explain`` with what each Operator did.

    ``rows`` must come from running ``node`` with ``measurements``. As in Postgres, the time of
    an Operator includes the time of its child.
    """
    started = perf_counter()
    deque(rows, maxlen=0)
    seconds = perf_counter() - started
    lines = _tree(
        f"{operator.describe()} ({_actual(measured)})"
        for operator, measured in zip(_operators(node), measurements, strict=True)
    )
    return [*lines, f"Execution Time: {_milliseconds(seconds)}"]


def _operators(node: PlanNode | None) -> Iterator[PlanNode]:
    """Yield the Operators from the root of the plan to its leaf."""
    while node is not None:
        yield node
        node = getattr(node, "child", None)


def _tree(descriptions: Iterable[str]) -> list[str]:
    return [
        f"{' ' * (6 * depth - 4)}->  {text}" if depth else text
        for depth, text in enumerate(descriptions)
    ]


def _actual(measured: Measurement) -> str:
    text = f"actual rows={measured.rows} time={_milliseconds(measured.seconds)}"
    if measured.parts_read is not None:
        text += f" parts_read={measured.parts_read} bytes_read={measured.bytes_read}"
    return text


def _milliseconds(seconds: float) -> str:
    return f"{seconds * 1000:.3f} ms"
