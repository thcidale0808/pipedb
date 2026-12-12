"""Find the types of a parsed statement's parameters, and replace them with values."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from functools import reduce

from pipedb.core.types import ColumnType
from pipedb.errors import ValidationError
from pipedb.sql import ast
from pipedb.sql.plan import chain_operands


def bind(statement: ast.Statement, params: Sequence[object]) -> ast.Statement:
    """Return ``statement`` with each ``Param`` replaced by its value from ``params``.

    Raises ``ValueError`` unless ``params`` has exactly one value per parameter; ``$n``
    parameters need values up to the highest ``n``. The planner and the insert then check the
    values' types as they do for constants in the SQL text.
    """
    binder = _Binder(params)
    bound = binder.statement(statement)
    if binder.expected != len(params):
        raise ValueError(f"Statement takes {binder.expected} parameters, got {len(params)}")
    return bound


def infer_param_types(
    statement: ast.Statement, schema: Mapping[str, ColumnType]
) -> tuple[ColumnType, ...]:
    """Return the type each parameter needs, from ``$1`` up to the highest ``$n``.

    ``schema`` has the types of the columns that the statement uses. As in Postgres, the first
    use of a parameter decides its type, and one that nothing else determines is a str.
    """
    types: dict[int, ColumnType] = {}

    def visit(expr: ast.Expr, expected: ColumnType) -> None:
        match expr:
            case ast.Param(index):
                types.setdefault(index, expected)
            case ast.Comparison(_, left, right):
                visit(left, _known_type(right, schema) or ColumnType.STR)
                visit(right, _known_type(left, schema) or ColumnType.STR)
            case ast.Not(operand):
                visit(operand, ColumnType.BOOL)
            case ast.And() | ast.Or():
                for operand in chain_operands(expr):
                    visit(operand, ColumnType.BOOL)

    match statement:
        case ast.Select(where=where, limit=limit):
            if where is not None:
                visit(where, ColumnType.BOOL)
            if isinstance(limit, ast.Param):
                visit(limit, ColumnType.INT)
        case ast.Insert(columns=columns, rows=rows):
            for row in rows:
                for name, value in zip(columns, row, strict=True):
                    # The insert itself reports an unknown column.
                    visit(value, schema.get(name, ColumnType.STR))
    return tuple(types.get(n, ColumnType.STR) for n in range(1, max(types, default=0) + 1))


def _known_type(expr: ast.Expr, schema: Mapping[str, ColumnType]) -> ColumnType | None:
    match expr:
        case ast.Literal(value):
            return ColumnType(type(value).__name__)
        case ast.Column(name):
            return schema[name]
        case ast.Comparison() | ast.Not() | ast.And() | ast.Or():
            return ColumnType.BOOL
    return None


class _Binder:
    def __init__(self, params: Sequence[object]) -> None:
        self._params = params
        self.expected = 0

    def statement(self, statement: ast.Statement) -> ast.Statement:
        match statement:
            case ast.Select(where=where, limit=limit):
                if where is not None:
                    where = self._expr(where)
                if isinstance(limit, ast.Param):
                    limit = self._limit(limit)
                return replace(statement, where=where, limit=limit)
            case ast.Insert(rows=rows):
                bound = tuple(tuple(self._value(value) for value in row) for row in rows)
                return replace(statement, rows=bound)
        return statement

    def _expr(self, expr: ast.Expr) -> ast.Expr:
        match expr:
            case ast.Param() | ast.Literal():
                return self._value(expr)
            case ast.Comparison(op, left, right):
                return ast.Comparison(op, self._expr(left), self._expr(right))
            case ast.Not(operand):
                return ast.Not(self._expr(operand))
            case ast.And() | ast.Or():
                return reduce(type(expr), map(self._expr, chain_operands(expr)))
        return expr

    def _limit(self, param: ast.Param) -> int | ast.Param:
        value = self._value(param)
        if isinstance(value, ast.Param):
            return value
        count = value.value
        if not isinstance(count, int) or isinstance(count, bool) or count < 0:
            raise ValidationError(f"LIMIT must be a non-negative int, got {count!r}")
        return count

    def _value(self, value: ast.Literal | ast.Param) -> ast.Literal | ast.Param:
        if isinstance(value, ast.Literal):
            return value
        self.expected = max(self.expected, value.index)
        if value.index > len(self._params):
            return value  # bind() reports the missing value
        return ast.Literal(_plain(self._params[value.index - 1]))


def _plain(value: object) -> int | float | str | bool:
    """Return ``value`` as exactly one of the four column types, unwrapping subclasses."""
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return float(value)
    if isinstance(value, str):
        return str.__str__(value)
    raise ValidationError(f"Parameters must be int, float, str or bool, got {type(value).__name__}")
