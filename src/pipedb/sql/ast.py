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

    Its value is a str, the same for the whole session.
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


class _Chain:
    """Shared methods of ``And`` and ``Or`` that do not recurse into ``left``.

    The parser nests ``a AND b AND ...`` to the left without limit, so the methods a dataclass
    generates would exceed Python's recursion limit on a long chain.
    """

    __slots__ = ()

    def operands(self) -> list[Expr]:
        """Return ``[a, b, c]`` for ``a AND b AND c``, or the same with ``OR``."""
        operands = []
        node = self
        while type(node) is type(self):
            operands.append(node.right)
            node = node.left
        operands.append(node)
        operands.reverse()
        return operands

    def __eq__(self, other: object) -> bool:
        if type(other) is not type(self):
            return NotImplemented
        return self.operands() == other.operands()

    def __hash__(self) -> int:
        return hash((type(self), *self.operands()))

    def __repr__(self) -> str:
        first, *rest = self.operands()
        opening = f"{type(self).__name__}(left=" * len(rest)
        return opening + repr(first) + "".join([f", right={operand!r})" for operand in rest])


@dataclass(frozen=True, slots=True, eq=False, repr=False)
class And(_Chain):
    left: Expr
    right: Expr


@dataclass(frozen=True, slots=True, eq=False, repr=False)
class Or(_Chain):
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
class Explain:
    """``EXPLAIN [ANALYZE] query``; ``analyze`` also runs the query."""

    query: Select
    analyze: bool = False


@dataclass(frozen=True, slots=True)
class CreateTable:
    """``CREATE TABLE [schema.]name (col TYPE, ...) ORDER BY (cols)``.

    The types are pipedb type names.
    """

    table: str
    columns: tuple[tuple[str, str], ...]
    sort_key: tuple[str, ...]
    schema: str | None = None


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


@dataclass(frozen=True, slots=True)
class Deallocate:
    """``DEALLOCATE [PREPARE] {name | ALL}``; ``name`` is ``None`` for ``ALL``."""

    name: str | None


Statement = (
    Select
    | SelectFunctions
    | Explain
    | CreateTable
    | Insert
    | Set
    | SetTransaction
    | Show
    | Begin
    | Commit
    | Rollback
    | Deallocate
)
