"""AST nodes produced by the SQL parser."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal as _Literal

ComparisonOp = _Literal["=", "<>", "<", "<=", ">", ">="]


@dataclass(frozen=True, slots=True, eq=False)
class Literal:
    """A constant: an int, float, str or bool.

    Equality includes the type, because Python treats ``1``, ``1.0`` and ``True`` as equal.
    """

    value: int | float | str | bool

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Literal):
            return NotImplemented
        return type(self.value) is type(other.value) and self.value == other.value

    def __hash__(self) -> int:
        return hash((type(self.value), self.value))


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


# -- statements ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OrderItem:
    """One ``ORDER BY`` key."""

    column: str
    descending: bool = False


@dataclass(frozen=True, slots=True)
class Select:
    """``SELECT columns FROM table [WHERE] [ORDER BY] [LIMIT]``.

    ``columns`` is ``None`` for ``*``. ``limit`` is an int, a ``Param`` or ``None``.
    """

    table: str
    columns: tuple[str, ...] | None
    where: Expr | None = None
    order_by: tuple[OrderItem, ...] = ()
    limit: int | Param | None = None


@dataclass(frozen=True, slots=True)
class CreateTable:
    """``CREATE TABLE name (col TYPE, ...) ORDER BY (cols)``; types are pipedb type names."""

    table: str
    columns: tuple[tuple[str, str], ...]
    sort_key: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Insert:
    """``INSERT INTO table (cols) VALUES (...), ...``; each value is a ``Literal`` or ``Param``."""

    table: str
    columns: tuple[str, ...]
    rows: tuple[tuple[Literal | Param, ...], ...]


@dataclass(frozen=True, slots=True)
class Set:
    """``SET name {= | TO} value``; ``value`` is a constant or a bare word."""

    name: str
    value: int | float | str | bool


@dataclass(frozen=True, slots=True)
class Show:
    """``SHOW name``; ``SHOW ALL`` has the name ``all``."""

    name: str


@dataclass(frozen=True, slots=True)
class Begin:
    pass


@dataclass(frozen=True, slots=True)
class Commit:
    pass


@dataclass(frozen=True, slots=True)
class Rollback:
    pass


Statement = Select | CreateTable | Insert | Set | Show | Begin | Commit | Rollback
