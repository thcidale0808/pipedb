"""Turn a parsed Query into a Query Plan without reading any Part."""

from __future__ import annotations

from pipedb.core.insert import _get_table
from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType
from pipedb.errors import SchemaError, ValidationError
from pipedb.sql import ast
from pipedb.sql.plan import Filter, Limit, PlanNode, Project, Scan, Sort, format_expr


class Planner:
    """Plans one ``SELECT``, which reads exactly one Table.

    The parser rejects joins and several tables in ``FROM`` with ``SqlUnsupportedError``, so
    they never reach the planner.

    A ``Param`` has no type yet, so it is accepted wherever a value is. Whoever binds the
    parameters must check their types.
    """

    _NUMERIC = (ColumnType.INT, ColumnType.FLOAT)

    def __init__(self, select: ast.Select, catalog: SystemTables) -> None:
        self._select = select
        self._table = _get_table(catalog, select.table)
        self._parts = tuple(catalog.active_parts(select.table))
        self._schema = {name: ColumnType(type_name) for name, type_name in self._table["columns"]}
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
        node: PlanNode = Scan(self._table, columns, self._parts)
        if select.where is not None:
            node = Filter(node, select.where)
        keys = self._sort_keys()
        if not self._scan_yields(keys):
            node = Sort(node, keys)
        if select.limit is not None:
            node = Limit(node, select.limit)
        return Project(node, output)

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
            [key.column for key in keys] == self._table["sort_key"][: len(keys)]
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


def plan(statement: ast.Statement, catalog: SystemTables) -> PlanNode:
    """Build the Query Plan for a ``SELECT``, capturing the Table's Active Parts as its Snapshot.

    The caller must hold the Database's operation lock. Only a ``Select`` has a plan; any
    other statement raises ``TypeError``.
    """
    if not isinstance(statement, ast.Select):
        raise TypeError(f"{type(statement).__name__} statements have no Query Plan")
    return Planner(statement, catalog).plan()
