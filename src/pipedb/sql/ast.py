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


# Functions called as ``name()``, and those Postgres also or only accepts as a bare word. A bare
# word is reserved: a column with that name must be quoted.
CALLED_FUNCTIONS = ("version", "current_schema", "current_database")
BARE_FUNCTIONS = ("current_user", "session_user", "current_schema", "current_catalog")


@dataclass(frozen=True, slots=True)
class Function:
    """A function without arguments that describes the session, such as ``version()``.

    Its value is a constant str.
    """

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


Expr = Literal | Column | Function | Param | Comparison | And | Or | Not


# -- statements ------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OrderItem:
    """One ``ORDER BY`` key."""

    column: str
    descending: bool = False


@dataclass(frozen=True, slots=True)
class Select:
    """``SELECT columns FROM table [WHERE] [ORDER BY] [LIMIT]``.

    ``columns`` is ``None`` for ``*``. ``limit`` is an int, a ``Param`` or ``None``. ``schema``
    is ``None`` when the table name is unqualified.
    """

    table: str
    columns: tuple[str, ...] | None
    where: Expr | None = None
    order_by: tuple[OrderItem, ...] = ()
    limit: int | Param | None = None
    schema: str | None = None


@dataclass(frozen=True, slots=True)
class SelectFunctions:
    """``SELECT function, ...`` without a table, which returns one row."""

    functions: tuple[Function, ...]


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
    schema: str | None = None


@dataclass(frozen=True, slots=True)
class Set:
    """``SET [SESSION | LOCAL] name {= | TO} value, ...``.

    A bare word is a string ``Literal``. ``SET TIME ZONE x`` sets ``timezone``.
    """

    name: str
    values: tuple[Literal, ...]
    local: bool = False


@dataclass(frozen=True, slots=True)
class SetTransaction:
    """``SET TRANSACTION modes``, or ``SET SESSION CHARACTERISTICS AS TRANSACTION modes``.

    ``modes`` are lower-case, such as ``"read only"`` or ``"isolation level serializable"``.
    ``session`` is true for the second form, which sets the default for later transactions.
    """

    modes: tuple[str, ...]
    session: bool = False


@dataclass(frozen=True, slots=True)
class Show:
    """``SHOW name``; ``SHOW ALL`` has the name ``all``.

    ``SHOW TRANSACTION ISOLATION LEVEL`` has the name ``transaction_isolation``, as in Postgres.
    """

    name: str


@dataclass(frozen=True, slots=True)
class Begin:
    """``BEGIN [modes]``; see ``SetTransaction`` for ``modes``."""

    modes: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Commit:
    pass


@dataclass(frozen=True, slots=True)
class Rollback:
    pass


Statement = (
    Select
    | SelectFunctions
    | CreateTable
    | Insert
    | Set
    | SetTransaction
    | Show
    | Begin
    | Commit
    | Rollback
)
