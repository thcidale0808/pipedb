"""Run a Query Plan with the Volcano model: each Operator pulls rows from its child."""

from __future__ import annotations

import operator
import sys
from collections.abc import Callable, Iterable, Iterator, Sequence
from itertools import islice
from pathlib import Path
from typing import Self

from pipedb.core.scan import SnapshotScan
from pipedb.core.types import ColumnType
from pipedb.errors import PipeDBError
from pipedb.sql import ast
from pipedb.sql.plan import Filter, Limit, PlanNode, Project, Scan, Sort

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


def run(
    node: PlanNode, data_dir: Path, guard: Callable[[Iterator[Row]], Iterator[Row]]
) -> Iterator[Row]:
    """Return the rows of a Query Plan without parameters.

    No Part is read before the first row is pulled, and each Operator pulls only the rows it
    needs. The Scan holds its own Snapshot, so the caller needs no lock.
    ``guard`` wraps the rows of the Scan, and may raise to stop the Query between two of them.
    """
    match node:
        case Scan(table, columns, parts):
            return guard(iter(SnapshotScan(data_dir, table, parts, columns)))
        case Filter(child, expr):
            return filter(_compile(expr, _positions(child)), run(child, data_dir, guard))
        case Sort(child, keys):
            return _sort(run(child, data_dir, guard), keys, _positions(child))
        case Limit(child, count):
            # islice rejects a stop above sys.maxsize, which no row count can reach.
            return islice(run(child, data_dir, guard), min(count, sys.maxsize))
        case Project(child, columns):
            positions = _positions(child)
            return _project(run(child, data_dir, guard), [positions[name] for name in columns])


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
            tests = [_compile(operand, positions) for operand in expr.operands()]
            combine = all if isinstance(expr, ast.And) else any
            return lambda row: combine(test(row) for test in tests)
        case ast.Param(index):
            raise ValueError(f"Parameter ${index} has no value")
