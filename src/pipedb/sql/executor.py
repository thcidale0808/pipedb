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

from pipedb.core.scan import SnapshotScan
from pipedb.core.types import ColumnType
from pipedb.errors import PipeDBError
from pipedb.sql import ast
from pipedb.sql.plan import Filter, Limit, PlanNode, Project, Scan, Sort, VirtualScan

# User data has no NULLs. Only the virtual tables hold them, as None.
Value = int | float | str | bool | None
Row = tuple[Value, ...]

_COMPARE = {
    "=": operator.eq,
    "<>": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}


@dataclass(frozen=True, slots=True)
class Description:
    """What a statement takes and returns: its parameters' types and its output columns.

    ``columns`` is the same as in the statement's ``Result``.
    """

    param_types: tuple[ColumnType, ...] = ()
    columns: tuple[tuple[str, ColumnType], ...] = ()


class Result:
    """What a statement returned: an iterator of rows, plus a description of them.

    ``columns`` has the name and type of each output column, and is empty for a statement that
    returns no rows. ``tag`` is the Postgres command tag, such as ``INSERT 0 2``. The tag of a
    ``SELECT`` counts its rows, so it is ``None`` until the last row has been read. If reading a
    row fails, every later read raises the same error, so a partial result never looks complete.
    After an interrupted read, such as by Ctrl-C, later reads raise ``PipeDBError``.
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
        self._error: BaseException | None = None

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> Row:
        if self._error is not None:
            raise self._error
        try:
            row = next(self._rows)
        except StopIteration:
            if self.tag is None:
                self.tag = f"SELECT {self._count}"
            raise
        except BaseException as exc:
            # The iterator is finished now, and would report a normal end from here on.
            if isinstance(exc, Exception):
                self._error = exc
            else:
                self._error = PipeDBError("Reading the rows was interrupted")
            raise
        self._count += 1
        return row


@dataclass(slots=True)
class Measurement:
    """What one Operator did while its plan ran.

    ``seconds`` includes the time of the Operator's child. ``parts_read`` and ``bytes_read``
    stay 0 unless the Operator is a Scan.
    """

    rows: int = 0
    seconds: float = 0.0
    parts_read: int = 0
    bytes_read: int = 0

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
    node: PlanNode,
    data_dir: Path,
    guard: Callable[[Iterator[Row]], Iterator[Row]],
    measurements: list[Measurement] | None = None,
) -> Iterator[Row]:
    """Return the rows of a Query Plan without parameters or functions, which ``bind`` replaces.

    No Part is read before the first row is pulled, and each Operator pulls only the rows it
    needs. The Scan holds its own Snapshot, so the caller needs no lock.
    ``guard`` wraps the rows of the Scan or VirtualScan, and may raise to stop the Query between
    two of them.

    With ``measurements``, append one ``Measurement`` per Operator, from the root to the leaf.
    They fill in as rows are pulled.
    """
    measurement = None if measurements is None else Measurement()
    if measurement is not None:
        measurements.append(measurement)

    match node:
        case Scan(table, columns, parts):
            on_read = None if measurement is None else measurement.add_part
            rows = guard(iter(SnapshotScan(data_dir, table, parts, columns, on_read)))
        case VirtualScan(rows=virtual_rows):
            rows = guard(iter(virtual_rows))
        case Filter(child, expr):
            test = _compile(expr, _positions(child))
            rows = filter(test, run(child, data_dir, guard, measurements))
        case Sort(child, keys):
            rows = _sort(run(child, data_dir, guard, measurements), keys, _positions(child))
        case Limit(child, count):
            # islice rejects a stop above sys.maxsize, which no row count can reach.
            rows = islice(run(child, data_dir, guard, measurements), min(count, sys.maxsize))
        case Project(child, columns):
            positions = _positions(child)
            rows = _project(
                run(child, data_dir, guard, measurements), [positions[name] for name in columns]
            )
    return rows if measurement is None else measurement.measure(rows)


def output_columns(node: PlanNode) -> list[tuple[str, ColumnType]]:
    """Return the name and type of each column in the node's rows."""
    names = _names(node)
    while not isinstance(node, (Scan, VirtualScan)):
        node = node.child
    types = dict(node.columns if isinstance(node, VirtualScan) else node.table["columns"])
    return [(name, ColumnType(types[name])) for name in names]


def _names(node: PlanNode) -> tuple[str, ...]:
    while not isinstance(node, (Scan, VirtualScan, Project)):
        node = node.child
    if isinstance(node, VirtualScan):
        return tuple(name for name, _ in node.columns)
    return node.columns


def _positions(node: PlanNode) -> dict[str, int]:
    return {name: index for index, name in enumerate(_names(node))}


def _sort(
    rows: Iterator[Row], keys: tuple[ast.OrderItem, ...], positions: dict[str, int]
) -> Iterator[Row]:
    ordered = list(rows)
    # Sorts are stable, so sorting by the least significant key first orders by all of them.
    for key in reversed(keys):
        position = positions[key.column]
        # NULL sorts as the greatest value, as in Postgres.
        nulls = [row for row in ordered if row[position] is None]
        if nulls:
            ordered = [row for row in ordered if row[position] is not None]
        ordered.sort(key=operator.itemgetter(position), reverse=key.descending)
        if nulls:
            ordered = nulls + ordered if key.descending else ordered + nulls
    yield from ordered


def _project(rows: Iterator[Row], positions: list[int]) -> Iterator[Row]:
    return (tuple(row[index] for index in positions) for row in rows)


def _compile(expr: ast.Expr, positions: dict[str, int]) -> Callable[[Row], Value]:
    """Return a function that computes ``expr`` for a row.

    A NULL operand makes the result NULL, unless the other operands of an AND or OR decide it.
    """
    match expr:
        case ast.Literal(value):
            return lambda row: value
        case ast.Column(name):
            return operator.itemgetter(positions[name])
        case ast.Comparison(op, left, right):
            compare = _COMPARE[op]
            get_left, get_right = _compile(left, positions), _compile(right, positions)

            def compare_values(row: Row) -> bool | None:
                a, b = get_left(row), get_right(row)
                return None if a is None or b is None else compare(a, b)

            return compare_values
        case ast.Not(operand):
            test = _compile(operand, positions)

            def negate(row: Row) -> bool | None:
                value = test(row)
                return None if value is None else not value

            return negate
        case ast.And() | ast.Or():
            tests = [_compile(operand, positions) for operand in expr.operands()]
            deciding = isinstance(expr, ast.Or)  # one TRUE decides an OR, one FALSE an AND

            def combine(row: Row) -> bool | None:
                result = not deciding
                for test in tests:
                    value = test(row)
                    if value is deciding:
                        return deciding
                    if value is None:
                        result = None
                return result

            return combine
        case ast.Param(index):
            raise ValueError(f"Parameter ${index} has no value")
        case ast.Function(name):
            raise ValueError(f"Function {name} has no value")
