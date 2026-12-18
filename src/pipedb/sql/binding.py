"""Infer the types of a parsed statement's parameters, and replace them and functions by values."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import replace
from functools import reduce

from pipedb.core.types import ColumnType, is_row
from pipedb.errors import ParameterCountError, ValidationError
from pipedb.pg.catalog import DEFAULT_SESSION, Session
from pipedb.sql import ast


class ParamTypes:
    """Infers the type each parameter of a statement needs, without its value.

    As in Postgres, the first use of a parameter decides its type, and one that nothing else
    determines is a str. ``schema`` has the types of the columns that the statement uses.
    """

    def __init__(self, schema: Mapping[str, ColumnType]) -> None:
        self._schema = schema
        self._types: dict[int, ColumnType] = {}

    def infer(self, statement: ast.Statement) -> tuple[ColumnType, ...]:
        """Return the types from ``$1`` up to the highest ``$n``."""
        match statement:
            case ast.Select(where=where, limit=limit):
                if where is not None:
                    self._visit(where, ColumnType.BOOL)
                if isinstance(limit, ast.Param):
                    self._visit(limit, ColumnType.INT)
            case ast.Insert(columns=columns, rows=rows):
                # The insert itself reports an unknown column.
                expected = [self._schema.get(name, ColumnType.STR) for name in columns]
                for row in rows:
                    for value, column_type in zip(row, expected, strict=True):
                        self._visit(value, column_type)
        highest = max(self._types, default=0)
        return tuple(self._types.get(n, ColumnType.STR) for n in range(1, highest + 1))

    def _visit(self, expr: ast.Expr, expected: ColumnType) -> None:
        match expr:
            case ast.Param(index):
                self._types.setdefault(index, expected)
            case ast.Comparison(_, left, right):
                self._visit(left, self._known_type(right) or ColumnType.STR)
                self._visit(right, self._known_type(left) or ColumnType.STR)
            case ast.Not(operand):
                self._visit(operand, ColumnType.BOOL)
            case ast.And() | ast.Or():
                for operand in expr.operands():
                    self._visit(operand, ColumnType.BOOL)

    def _known_type(self, expr: ast.Expr) -> ColumnType | None:
        match expr:
            case ast.Literal(value):
                return ColumnType(type(value).__name__)
            case ast.Column(name):
                return self._schema[name]
            case ast.Function():
                return ColumnType.STR
            case ast.Comparison() | ast.Not() | ast.And() | ast.Or():
                return ColumnType.BOOL
        return None


class Binder:
    """Replaces the parameters and functions of one statement by their values.

    Raises a plain ``ValueError`` if ``params`` is not a row of values, such as a bare string or
    a dict.
    """

    def __init__(self, params: Sequence[object], session: Session) -> None:
        if not is_row(params):
            raise ValueError(f"Parameters must be a tuple or list, got {type(params).__name__}")
        self._params = params
        self._session = session
        self._expected = 0

    def bind(self, statement: ast.Statement) -> ast.Statement:
        """Return ``statement`` with its values, checking that ``params`` has one for each."""
        bound = self._statement(statement)
        if self._expected != len(self._params):
            raise ParameterCountError(
                f"Statement takes {self._expected} parameters, got {len(self._params)}"
            )
        return bound

    def _statement(self, statement: ast.Statement) -> ast.Statement:
        match statement:
            case ast.Select(where=where, limit=limit):
                if where is not None:
                    where = self._expr(where)
                if isinstance(limit, ast.Param):
                    limit = self._limit(limit)
                return replace(statement, where=where, limit=limit)
            case ast.Explain(query=query):
                return replace(statement, query=self._statement(query))
            case ast.Insert(rows=rows):
                bound = tuple(tuple(self._value(value) for value in row) for row in rows)
                return replace(statement, rows=bound)
        return statement

    def _expr(self, expr: ast.Expr) -> ast.Expr:
        match expr:
            case ast.Param() | ast.Literal():
                return self._value(expr)
            case ast.Function(name):
                return ast.Literal(self._session.call(name))
            case ast.Comparison(op, left, right):
                return ast.Comparison(op, self._expr(left), self._expr(right))
            case ast.Not(operand):
                return ast.Not(self._expr(operand))
            case ast.And() | ast.Or():
                return reduce(type(expr), map(self._expr, expr.operands()))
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
        self._expected = max(self._expected, value.index)
        if value.index > len(self._params):
            return value  # bind() reports the missing value
        return ast.Literal(self._plain(self._params[value.index - 1]))

    @staticmethod
    def _plain(value: object) -> int | float | str | bool:
        """Return ``value`` as exactly one of the four column types, unwrapping subclasses."""
        if isinstance(value, bool):
            return value
        if isinstance(value, int):
            return int(value)
        if isinstance(value, float):
            if math.isnan(value):
                raise ValidationError("Parameters must not be NaN")
            return float(value)
        if isinstance(value, str):
            return str.__str__(value)
        raise ValidationError(
            f"Parameters must be int, float, str or bool, got {type(value).__name__}"
        )


def bind(
    statement: ast.Statement, params: Sequence[object], session: Session = DEFAULT_SESSION
) -> ast.Statement:
    """Return ``statement`` with each ``Param`` replaced by its value from ``params``.

    Each ``Function`` in a condition is replaced by its value for ``session``.

    Raises ``ParameterCountError`` unless ``params`` has exactly one value per parameter; ``$n``
    parameters need values up to the highest ``n``. Raises a plain ``ValueError`` if ``params`` is
    not a row of values, such as a bare string or a dict. The planner and the insert then check the
    values' types as they do for constants in the SQL text.
    """
    return Binder(params, session).bind(statement)
