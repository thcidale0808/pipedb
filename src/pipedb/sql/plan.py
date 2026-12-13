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
_SHORT_ESCAPES = {"\\": r"\\", "\n": r"\n", "\r": r"\r", "\t": r"\t"}


@dataclass(frozen=True, slots=True)
class Scan:
    """Read ``columns`` of ``parts`` in the Table's Sort Key order.

    ``table`` is the Table's Catalog record and ``parts`` the Part Registry records of the
    Snapshot, so running the Scan needs no further lookup in the System Tables. ``columns``
    holds only the columns the Query uses, in Table order. ``pruned`` counts the Active Parts
    left out of ``parts`` because their Part Stats cannot match the Query.
    """

    table: dict
    columns: tuple[str, ...]
    parts: tuple[dict, ...]
    pruned: int = 0

    def __hash__(self) -> int:
        # The records are dicts, so hash what identifies them. This makes every node hashable.
        part_ids = tuple(part["part_id"] for part in self.parts)
        return hash((self.table["table"], self.columns, part_ids))

    def describe(self) -> str:
        """Return one line of text for EXPLAIN."""
        table = _format_name(self.table["table"])
        parts = str(len(self.parts))
        if self.pruned:
            parts += f" of {len(self.parts) + self.pruned}, {self.pruned} pruned"
        text = f"Scan {table} (parts {parts}) cols=[{_format_names(self.columns)}]"
        # A Scan always reads the Sort Key to merge the Parts, even if the Query does not use it.
        key_only = tuple(name for name in self.table["sort_key"] if name not in self.columns)
        return f"{text} key_cols=[{_format_names(key_only)}]" if key_only else text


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
        count = self.count if isinstance(self.count, ast.Param) else ast.Literal(self.count)
        return f"Limit ({format_expr(count)})"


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
    """Return ``expr`` as one line of Postgres SQL, with only the parentheses it needs.

    Text with control characters uses the ``E'...'`` and ``U&"..."`` escape forms, which
    pipedb's own parser does not read. The loop keeps its own stack, so the depth of ``expr``
    does not matter.
    """
    text = []
    pending: list[ast.Expr | str] = [expr]
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            text.append(item)
        else:
            pending.extend(reversed(_expr_pieces(item)))
    return "".join(text)


def _expr_pieces(expr: ast.Expr) -> list[ast.Expr | str]:
    """Return the text of ``expr`` from left to right, with its operands left unformatted."""
    match expr:
        case ast.Literal(value):
            return [_format_literal(value)]
        case ast.Column(name):
            return [_format_name(name)]
        case ast.Function(name):
            return [name if name in ast.BARE_FUNCTIONS else f"{name}()"]
        case ast.Param(index):
            return [f"${index}"]
        case ast.Comparison(op, left, right):
            nested = (ast.Comparison, ast.Not, ast.And, ast.Or)
            return [*_wrap(left, nested), f" {op} ", *_wrap(right, nested)]
        case ast.Not(operand):
            return ["NOT ", *_wrap(operand, (ast.And, ast.Or))]
        case ast.And(left, right):
            return [*_wrap(left, (ast.Or,)), " AND ", *_wrap(right, (ast.And, ast.Or))]
        case ast.Or(left, right):
            return [left, " OR ", *_wrap(right, (ast.Or,))]


def _wrap(operand: ast.Expr, kinds: tuple[type, ...]) -> list[ast.Expr | str]:
    """Put parentheses around ``operand`` if it is one of ``kinds``."""
    return ["(", operand, ")"] if isinstance(operand, kinds) else [operand]


def _format_literal(value: int | float | str | bool) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if not isinstance(value, str):
        try:
            return repr(value)
        except ValueError:  # Python limits how many decimal digits it converts, but not hex.
            return hex(value)
    quoted = "'" + value.replace("'", "''") + "'"
    if value.isprintable():
        return quoted
    return "E" + "".join(map(_escape_char, quoted))


def _escape_char(char: str) -> str:
    if char in _SHORT_ESCAPES:
        return _SHORT_ESCAPES[char]
    if char.isprintable():
        return char
    return f"\\u{ord(char):04x}" if ord(char) <= 0xFFFF else f"\\U{ord(char):08x}"


def _format_name(name: str) -> str:
    if _PLAIN_NAME.fullmatch(name) and name.upper() not in _QUOTED_WORDS:
        return name
    quoted = '"' + name.replace('"', '""') + '"'
    if name.isprintable():
        return quoted
    return "U&" + "".join(map(_escape_name_char, quoted))


def _escape_name_char(char: str) -> str:
    if char == "\\":
        return r"\\"
    if char.isprintable():
        return char
    return f"\\{ord(char):04x}" if ord(char) <= 0xFFFF else f"\\+{ord(char):06x}"


def _format_names(names: tuple[str, ...]) -> str:
    return ", ".join(map(_format_name, names))
