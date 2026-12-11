"""AST nodes produced by the SQL parser."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal as _Literal

ComparisonOp = _Literal["=", "<>", "<", "<=", ">", ">="]


@dataclass(frozen=True, slots=True)
class Literal:
    """A constant: an int, float, str or bool."""

    value: int | float | str | bool


@dataclass(frozen=True, slots=True)
class Column:
    """A reference to a column by name."""

    name: str


@dataclass(frozen=True, slots=True)
class Param:
    """A query parameter, numbered from 1.

    ``?`` parameters are numbered in the order they appear; ``$n`` keeps its ``n``.
    """

    index: int


@dataclass(frozen=True, slots=True)
class Comparison:
    """``left op right``; ``!=`` is normalised to ``<>``."""

    op: ComparisonOp
    left: Expr
    right: Expr


@dataclass(frozen=True, slots=True)
class And:
    left: Expr
    right: Expr


@dataclass(frozen=True, slots=True)
class Or:
    left: Expr
    right: Expr


@dataclass(frozen=True, slots=True)
class Not:
    operand: Expr


Expr = Literal | Column | Param | Comparison | And | Or | Not
