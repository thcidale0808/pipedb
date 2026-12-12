"""Query Plan nodes: the tree of Operators the planner builds and the executor runs."""

from __future__ import annotations

import re
from dataclasses import dataclass

from pipedb.core.types import ColumnType
from pipedb.sql import ast
from pipedb.sql.lexer import KEYWORDS, NON_RESERVED_KEYWORDS

_PLAIN_NAME = re.compile(r"[a-z_][a-z0-9_]*")
_QUOTED_WORDS = (
    (KEYWORDS - NON_RESERVED_KEYWORDS)
    | {"TRUE", "FALSE"}
    | {name.upper() for name in ast.BARE_FUNCTIONS}
)


@dataclass(frozen=True, slots=True)
class Scan:
    """Read ``columns`` of ``parts`` in the Table's Sort Key order.

    ``table`` is the Table's Catalog record and ``parts`` the Part Registry records of the
    Snapshot, so running the Scan needs no further lookup in the System Tables. ``columns``
    holds only the columns the Query uses, in Table order.
    """

    table: dict
    columns: tuple[str, ...]
    parts: tuple[dict, ...]

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        table = _format_name(self.table["table"])
        return f"Scan {table} (parts {len(self.parts)}) cols=[{_format_names(self.columns)}]"


@dataclass(frozen=True, slots=True)
class VirtualScan:
    """Yield the rows of a virtual table, such as ``pg_catalog.pg_class``.

    ``columns`` holds only the columns the Query uses, with their types, in table order. The
    planner computes ``rows``, so they are the Catalog as the Query found it.
    """

    schema: str
    table: str
    columns: tuple[tuple[str, ColumnType], ...]
    rows: tuple[tuple, ...]

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        names = _format_names(tuple(name for name, _ in self.columns))
        return f"Scan {_format_name(self.schema)}.{_format_name(self.table)} cols=[{names}]"


@dataclass(frozen=True, slots=True)
class Filter:
    """Keep the rows for which ``expr`` is true."""

    child: PlanNode
    expr: ast.Expr

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        return f"Filter ({format_expr(self.expr)})"


@dataclass(frozen=True, slots=True)
class Sort:
    """Order the rows by ``keys``, most significant first."""

    child: PlanNode
    keys: tuple[ast.OrderItem, ...]

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        keys = (_format_name(key.column) + " DESC" * key.descending for key in self.keys)
        return f"Sort ({', '.join(keys)})"


@dataclass(frozen=True, slots=True)
class Limit:
    """Stop after ``count`` rows."""

    child: PlanNode
    count: int | ast.Param

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        count = format_expr(self.count) if isinstance(self.count, ast.Param) else self.count
        return f"Limit ({count})"


@dataclass(frozen=True, slots=True)
class Project:
    """Yield only ``columns``, in this order; a column may appear more than once."""

    child: PlanNode
    columns: tuple[str, ...]

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        return f"Project ({_format_names(self.columns)})"


PlanNode = Scan | VirtualScan | Filter | Sort | Limit | Project


def format_expr(expr: ast.Expr) -> str:
    """Return ``expr`` as one line of SQL, with only the parentheses it needs."""
    match expr:
        case ast.Literal(value):
            return _format_literal(value)
        case ast.Column(name):
            return _format_name(name)
        case ast.Function(name):
            return name if name in ast.BARE_FUNCTIONS else f"{name}()"
        case ast.Param(index):
            return f"${index}"
        case ast.Comparison(op, left, right):
            simple = (ast.Literal, ast.Column, ast.Function, ast.Param)
            sides = (_format_operand(side, not isinstance(side, simple)) for side in (left, right))
            return f" {op} ".join(sides)
        case ast.Not(operand):
            return f"NOT {_format_operand(operand, isinstance(operand, (ast.And, ast.Or)))}"
        case ast.And():
            inner = ast.And | ast.Or
            return " AND ".join(
                _format_operand(operand, isinstance(operand, inner))
                for operand in chain_operands(expr)
            )
        case ast.Or():
            return " OR ".join(
                _format_operand(operand, isinstance(operand, ast.Or))
                for operand in chain_operands(expr)
            )


def chain_operands(expr: ast.And | ast.Or) -> list[ast.Expr]:
    """Return the operands of ``a AND b AND ...`` (or ``OR``) from left to right.

    The parser nests a long chain to the left without limit, so recursing into ``left`` could
    exceed Python's recursion limit. Every other kind of nesting is bounded by the parser.
    """
    kind = type(expr)
    operands = []
    while isinstance(expr, kind):
        operands.append(expr.right)
        expr = expr.left
    operands.append(expr)
    operands.reverse()
    return operands


def _format_operand(expr: ast.Expr, parentheses: bool) -> str:
    return f"({format_expr(expr)})" if parentheses else format_expr(expr)


def _format_literal(value: int | float | str | bool) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, str):
        # Escape line breaks and other control characters to stay on one line.
        text = "".join(char if char.isprintable() else repr(char)[1:-1] for char in value)
        return "'" + text.replace("'", "''") + "'"
    return repr(value)


def _format_name(name: str) -> str:
    if _PLAIN_NAME.fullmatch(name) and name.upper() not in _QUOTED_WORDS:
        return name
    return f'"{name}"'


def _format_names(names: tuple[str, ...]) -> str:
    return ", ".join(map(_format_name, names))
