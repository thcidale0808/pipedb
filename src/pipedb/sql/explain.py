"""Describe a Query Plan as text for EXPLAIN and EXPLAIN ANALYZE."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from time import perf_counter

from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType
from pipedb.pg.catalog import Session
from pipedb.sql import ast
from pipedb.sql.executor import Measurement, Row, run
from pipedb.sql.plan import PlanNode, Scan
from pipedb.sql.planner import plan


class Explainer:
    """Plans a Query and describes its Query Plan, with one line per Operator.

    Each Operator is indented under its parent, as Postgres does. Create it under the Database's
    operation lock, as ``plan`` needs; describing and running the plan need no lock.
    """

    COLUMNS = (("QUERY PLAN", ColumnType.STR),)

    def __init__(self, query: ast.Select, catalog: SystemTables, session: Session) -> None:
        started = perf_counter()
        self._plan = plan(query, catalog, session)
        self._planning_seconds = perf_counter() - started

    def explain(self) -> list[str]:
        """Describe the plan without running it."""
        return self._indent(node.describe() for node in self._operators())

    def analyze(self, data_dir: Path, guard: Callable[[Iterator[Row]], Iterator[Row]]) -> list[str]:
        """Run the whole plan, then describe it with what each Operator did.

        ``guard`` is as for ``run``. As in Postgres, an Operator's time includes its child's.
        Planning has its own time, which includes building the rows of a virtual table.
        """
        measurements: list[Measurement] = []
        started = perf_counter()
        deque(run(self._plan, data_dir, guard, measurements), maxlen=0)
        seconds = perf_counter() - started
        lines = self._indent(
            f"{node.describe()} ({self._actual(node, measured)})"
            for node, measured in zip(self._operators(), measurements, strict=True)
        )
        return [
            *lines,
            f"Planning Time: {self._milliseconds(self._planning_seconds)}",
            f"Execution Time: {self._milliseconds(seconds)}",
        ]

    def _operators(self) -> Iterator[PlanNode]:
        """Yield the Operators from the root of the plan to its leaf."""
        node: PlanNode | None = self._plan
        while node is not None:
            yield node
            node = getattr(node, "child", None)

    @staticmethod
    def _indent(descriptions: Iterable[str]) -> list[str]:
        return [
            f"{' ' * (6 * depth - 4)}->  {text}" if depth else text
            for depth, text in enumerate(descriptions)
        ]

    def _actual(self, node: PlanNode, measured: Measurement) -> str:
        text = f"actual rows={measured.rows} time={self._milliseconds(measured.seconds)}"
        if isinstance(node, Scan):
            text += f" parts_read={measured.parts_read} bytes_read={measured.bytes_read}"
        return text

    @staticmethod
    def _milliseconds(seconds: float) -> str:
        return f"{seconds * 1000:.3f} ms"
