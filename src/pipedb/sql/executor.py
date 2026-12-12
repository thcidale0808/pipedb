"""Run a Query Plan with the Volcano model: each Operator pulls rows from its child."""

from __future__ import annotations

import operator
import sys
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from itertools import islice
from pathlib import Path
from time import perf_counter
from typing import Self

from pipedb.core.scan import scan_parts
from pipedb.core.types import ColumnType
from pipedb.sql import ast
from pipedb.sql.plan import Filter, Limit, PlanNode, Project, Scan, Sort, chain_operands

Row = tuple[int | float | str | bool, ...]

_COMPARE = {
    "=": operator.eq,
    "<>": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}


class Result:
    """What a statement returned: an iterator of rows, plus a description of them.

    ``columns`` has the name and type of each output column, and is empty for a statement that
    returns no rows. ``tag`` is the Postgres command tag, such as ``INSERT 0 2``. The tag of a
    ``SELECT`` counts its rows, so it is ``None`` until the last row has been read.
    """

    def __init__(
        self,
        tag: str | None,
        columns: Sequence[tuple[str, ColumnType]] = (),
        rows: Iterable[Row] = (),
    ) -> None:
        self.tag = tag
        self.columns = tuple(columns)
        self._rows = iter(rows)
        self._count = 0

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Row:
        try:
            row = next(self._rows)
        except StopIteration:
            if self.tag is None:
                self.tag = f"SELECT {self._count}"
            raise
        self._count += 1
        return row


@dataclass(slots=True)
class Measurement:
    """What one Operator did while its plan ran.

    ``seconds`` includes the time of the Operator's child. ``parts_read`` and ``bytes_read``
    are ``None`` unless the Operator is a Scan.
    """

    rows: int = 0
    seconds: float = 0.0
    parts_read: int | None = None
    bytes_read: int | None = None

    def add_part(self, size: int) -> None:
        self.parts_read += 1
        self.bytes_read += size

    def measure(self, rows: Iterator[Row]) -> Iterator[Row]:
        """Yield ``rows``, counting them and the time spent waiting for each."""
        while True:
            started = perf_counter()
            row = next(rows, None)
            self.seconds += perf_counter() - started
            if row is None:
                return
            self.rows += 1
            yield row


def run(
    node: PlanNode, data_dir: Path, measurements: list[Measurement] | None = None
) -> Iterator[Row]:
    """Return the rows of a Query Plan without parameters.

    No Part is read before the first row is pulled, and each Operator pulls only the rows it
    needs. The Scan holds its own Snapshot, so the caller needs no lock.

    With ``measurements``, append one ``Measurement`` per Operator, from the root to the Scan.
    They fill in as rows are pulled.
    """
    if measurements is None:
        return _run(node, data_dir, None, None)
    measurement = Measurement()
    measurements.append(measurement)
    return measurement.measure(_run(node, data_dir, measurements, measurement))


def _run(
    node: PlanNode,
    data_dir: Path,
    measurements: list[Measurement] | None,
    measurement: Measurement | None,
) -> Iterator[Row]:
    match node:
        case Scan(table, columns, parts):
            if measurement is None:
                return scan_parts(data_dir, table, parts, columns)
            measurement.parts_read = measurement.bytes_read = 0
            return scan_parts(data_dir, table, parts, columns, measurement.add_part)
        case Filter(child, expr):
            return filter(_compile(expr, _positions(child)), run(child, data_dir, measurements))
        case Sort(child, keys):
            return _sort(run(child, data_dir, measurements), keys, _positions(child))
        case Limit(child, count):
            # islice rejects a stop above sys.maxsize, which no row count can reach.
            return islice(run(child, data_dir, measurements), min(count, sys.maxsize))
        case Project(child, columns):
            positions = _positions(child)
            return _project(
                run(child, data_dir, measurements), [positions[name] for name in columns]
            )


def output_columns(node: PlanNode) -> list[tuple[str, ColumnType]]:
    """Return the name and type of each column in the node's rows."""
    names = _names(node)
    while not isinstance(node, Scan):
        node = node.child
    types = dict(node.table["columns"])
    return [(name, ColumnType(types[name])) for name in names]


def _names(node: PlanNode) -> tuple[str, ...]:
    while not isinstance(node, (Scan, Project)):
        node = node.child
    return node.columns


def _positions(node: PlanNode) -> dict[str, int]:
    return {name: index for index, name in enumerate(_names(node))}


def _sort(
    rows: Iterator[Row], keys: tuple[ast.OrderItem, ...], positions: dict[str, int]
) -> Iterator[Row]:
    ordered = list(rows)
    # Sorts are stable, so sorting by the least significant key first orders by all of them.
    for key in reversed(keys):
        ordered.sort(key=operator.itemgetter(positions[key.column]), reverse=key.descending)
    yield from ordered


def _project(rows: Iterator[Row], positions: list[int]) -> Iterator[Row]:
    return (tuple(row[index] for index in positions) for row in rows)


def _compile(
    expr: ast.Expr, positions: dict[str, int]
) -> Callable[[Row], int | float | str | bool]:
    """Return a function that computes ``expr`` for a row."""
    match expr:
        case ast.Literal(value):
            return lambda row: value
        case ast.Column(name):
            return operator.itemgetter(positions[name])
        case ast.Comparison(op, left, right):
            compare = _COMPARE[op]
            get_left, get_right = _compile(left, positions), _compile(right, positions)
            return lambda row: compare(get_left(row), get_right(row))
        case ast.Not(operand):
            test = _compile(operand, positions)
            return lambda row: not test(row)
        case ast.And() | ast.Or():
            tests = [_compile(operand, positions) for operand in chain_operands(expr)]
            combine = all if isinstance(expr, ast.And) else any
            return lambda row: combine(test(row) for test in tests)
        case ast.Param(index):
            raise ValueError(f"Parameter ${index} has no value")
