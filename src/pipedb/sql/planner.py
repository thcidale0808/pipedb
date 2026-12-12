"""Turn a parsed Query into a Query Plan without reading any Part."""

from __future__ import annotations

from pipedb.core.insert import _get_table
from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType
from pipedb.errors import SchemaError, ValidationError
from pipedb.pg.catalog import DEFAULT_SESSION, Session, VirtualTable
from pipedb.sql import ast
from pipedb.sql.plan import (
    Filter,
    Limit,
    PlanNode,
    Project,
    Scan,
    Sort,
    VirtualScan,
    format_expr,
)

_Value = int | float | str | bool


class Planner:
    """Plans one ``SELECT``, which reads exactly one Table or virtual table.

    The parser rejects joins and several tables in ``FROM`` with ``SqlUnsupportedError``, so
    they never reach the planner.

    A ``Param`` has no type yet, so it is accepted wherever a value is. Whoever binds the
    parameters must check their types.
    """

    _NUMERIC = (ColumnType.INT, ColumnType.FLOAT)

    def __init__(self, select: ast.Select, catalog: SystemTables, session: Session) -> None:
        self._select = select
        self._catalog = catalog
        self._session = session
        self._virtual = VirtualTable.find(select.schema, select.table)
        self._schema: dict[str, ColumnType]
        self._sort_key: list[str]
        if self._virtual is None:
            self._table = _get_table(catalog, select.table)
            self._schema = {name: ColumnType(kind) for name, kind in self._table["columns"]}
            self._sort_key = self._table["sort_key"]
        else:
            self._schema = dict(self._virtual.columns)
            self._sort_key = []  # its rows come in no promised order
        self._used: set[str] = set()

    def plan(self) -> PlanNode:
        """Check the names and types in the Query and build its Operators."""
        select = self._select
        output = tuple(self._schema) if select.columns is None else select.columns
        for name in output:
            self._resolve(name)
        if select.where is not None:
            self._require_bool(select.where)
        for item in select.order_by:
            self._resolve(item.column)

        # Every column the Query uses is known only after the checks above.
        columns = tuple(name for name in self._schema if name in self._used)
        node: PlanNode = self._scan(columns)
        if select.where is not None:
            node = Filter(node, select.where)
        keys = self._sort_keys()
        if not self._scan_yields(keys):
            node = Sort(node, keys)
        if select.limit is not None:
            node = Limit(node, select.limit)
        return Project(node, output)

    def _scan(self, columns: tuple[str, ...]) -> Scan | VirtualScan:
        """Build the leaf that reads ``columns``, with the Snapshot or the rows it yields."""
        if self._virtual is not None:
            typed = tuple((name, self._schema[name]) for name in columns)
            rows = self._virtual.rows(self._catalog.committed_tables(), columns, self._session)
            return VirtualScan(self._virtual.schema, self._virtual.name, typed, rows)
        snapshot = tuple(self._catalog.active_parts(self._select.table))
        parts = PartPruner(self._select.where, self._sort_key[0]).prune(snapshot)
        return Scan(self._table, columns, parts, pruned=len(snapshot) - len(parts))

    # -- sorting -----------------------------------------------------------------------

    def _sort_keys(self) -> tuple[ast.OrderItem, ...]:
        """Drop repeated columns: rows that reach the second mention are equal on that column."""
        keys: dict[str, ast.OrderItem] = {}
        for item in self._select.order_by:
            keys.setdefault(item.column, item)
        return tuple(keys.values())

    def _scan_yields(self, keys: tuple[ast.OrderItem, ...]) -> bool:
        """True when ``keys`` is a prefix of the Sort Key, which is always ascending."""
        return not any(key.descending for key in keys) and (
            [key.column for key in keys] == self._sort_key[: len(keys)]
        )

    # -- names and types ---------------------------------------------------------------

    def _resolve(self, name: str) -> ColumnType:
        """Return the column's type and record that the Query uses it."""
        if name not in self._schema:
            raise SchemaError(f"Unknown column {name!r}")
        self._used.add(name)
        return self._schema[name]

    def _type_of(self, expr: ast.Expr) -> ColumnType | None:
        """Check ``expr`` and return its type, or None for a parameter."""
        match expr:
            case ast.Literal(value):
                return ColumnType(type(value).__name__)
            case ast.Column(name):
                return self._resolve(name)
            case ast.Function():
                return ColumnType.STR
            case ast.Param():
                return None
            case ast.Comparison(op, left, right):
                left_type = self._type_of(left)
                right_type = self._type_of(right)
                if not self._comparable(left_type, right_type):
                    raise ValidationError(
                        f"Cannot compare {left_type} {op} {right_type} in {format_expr(expr)}"
                    )
            case ast.Not(operand):
                self._require_bool(operand)
            case ast.And() | ast.Or():
                for operand in expr.operands():
                    self._require_bool(operand)
        return ColumnType.BOOL

    def _require_bool(self, expr: ast.Expr) -> None:
        expr_type = self._type_of(expr)
        if expr_type not in (ColumnType.BOOL, None):
            raise ValidationError(f"Expected a bool condition, got {expr_type} {format_expr(expr)}")

    def _comparable(self, left: ColumnType | None, right: ColumnType | None) -> bool:
        if left is None or right is None or left is right:
            return True
        return left in self._NUMERIC and right in self._NUMERIC


class PartPruner:
    """Drops the Parts whose Part Stats show that no row can match a ``WHERE`` clause.

    ``column`` is the first Sort Key column, the only one whose minimum and maximum the Part
    Stats give.
    """

    # Each range comparison with its sides swapped: ``5 < a`` is ``a > 5``.
    _SWAPPED = {"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}

    def __init__(self, where: ast.Expr | None, column: str) -> None:
        self._column = column
        self._range = _Range()
        if where is not None:
            self._narrow(where)

    def prune(self, parts: tuple[dict, ...]) -> tuple[dict, ...]:
        """Return the Parts that may hold a matching row, in order."""
        return tuple(part for part in parts if self._may_match(part))

    def _narrow(self, condition: ast.Expr) -> None:
        """Narrow the range by a condition that every matching row meets.

        A row can match without meeting a condition under ``OR`` or ``NOT``, so those change
        nothing. The exception is ``NOT column`` on a bool column, which means ``= FALSE``.
        """
        match condition:
            case ast.And():
                for operand in condition.operands():
                    self._narrow(operand)
            case ast.Column(self._column):
                self._range.narrow("=", True)
            case ast.Not(ast.Column(self._column)):
                self._range.narrow("=", False)
            case ast.Comparison(op, ast.Column(self._column), ast.Literal(value)):
                if op in self._SWAPPED:
                    self._range.narrow(op, value)
            case ast.Comparison(op, ast.Literal(value), ast.Column(self._column)):
                if op in self._SWAPPED:
                    self._range.narrow(self._SWAPPED[op], value)

    def _may_match(self, part: dict) -> bool:
        stats = part.get("stats")
        return not stats or self._range.overlaps(stats["min"][0], stats["max"][0])


class _Range:
    """The values that satisfy every comparison given to ``narrow``; at first, all values."""

    def __init__(self) -> None:
        # Each bound is (value, whether the value itself is excluded), or None for no bound.
        self._low: tuple[_Value, bool] | None = None
        self._high: tuple[_Value, bool] | None = None

    def narrow(self, op: str, value: _Value) -> None:
        """Keep only the values ``x`` for which ``x op value`` is true."""
        bound = (value, op in ("<", ">"))
        if op in ("=", ">", ">="):
            # At equal values the excluding bound is tighter, and True sorts after False.
            self._low = bound if self._low is None else max(self._low, bound)
        if op in ("=", "<", "<="):
            self._high = (
                bound
                if self._high is None
                else min(self._high, bound, key=lambda bound: (bound[0], not bound[1]))
            )

    def overlaps(self, low: _Value, high: _Value) -> bool:
        """True when the range is not empty and shares values with ``low`` to ``high``."""
        return (
            self._ordered(self._low, self._high)
            and self._ordered(self._low, (high, False))
            and self._ordered((low, False), self._high)
        )

    @staticmethod
    def _ordered(low: tuple[_Value, bool] | None, high: tuple[_Value, bool] | None) -> bool:
        """True unless ``low`` is above ``high``, or they meet at a value that one excludes."""
        if low is None or high is None:
            return True
        return low[0] < high[0] or (low[0] == high[0] and not low[1] and not high[1])


def plan(
    statement: ast.Statement, catalog: SystemTables, session: Session = DEFAULT_SESSION
) -> PlanNode:
    """Build the Query Plan for a ``SELECT``, capturing the Table's Active Parts as its Snapshot.

    The caller must hold the Database's operation lock. Only a ``Select`` has a plan; any
    other statement raises ``TypeError``.
    """
    if not isinstance(statement, ast.Select):
        raise TypeError(f"{type(statement).__name__} statements have no Query Plan")
    return Planner(statement, catalog, session).plan()
