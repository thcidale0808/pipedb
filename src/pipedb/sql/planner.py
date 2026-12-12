"""Turn a parsed Query into a Query Plan without reading any Part."""

from __future__ import annotations

from pipedb.core.insert import _get_table
from pipedb.core.system import SystemTables
from pipedb.core.types import ColumnType
from pipedb.errors import SchemaError, ValidationError
from pipedb.pg.catalog import find_table
from pipedb.sql import ast
from pipedb.sql.plan import (
    Filter,
    Limit,
    PlanNode,
    Project,
    Scan,
    Sort,
    VirtualScan,
    chain_operands,
    format_expr,
)

_NUMERIC = (ColumnType.INT, ColumnType.FLOAT)


def plan(statement: ast.Statement, catalog: SystemTables) -> PlanNode:
    """Build the Query Plan for a ``SELECT``, capturing the Table's Active Parts as its Snapshot.

    The caller must hold the Database's operation lock. Only a ``Select`` has a plan; any
    other statement raises ``TypeError``.

    A ``Param`` has no type yet, so it is accepted wherever a value is. Whoever binds the
    parameters must check their types.
    """
    if not isinstance(statement, ast.Select):
        raise TypeError(f"{type(statement).__name__} statements have no Query Plan")

    virtual = find_table(statement.schema, statement.table)
    if virtual is None:
        table = _get_table(catalog, statement.table)
        schema = {name: ColumnType(type_name) for name, type_name in table["columns"]}
        sort_key = table["sort_key"]
    else:
        schema = dict(virtual.columns)
        sort_key = []
    output = tuple(schema) if statement.columns is None else statement.columns
    used = set()
    for name in output:
        _resolve(name, schema, used)
    if statement.where is not None:
        _require_bool(statement.where, schema, used)
    for item in statement.order_by:
        _resolve(item.column, schema, used)

    columns = tuple(name for name in schema if name in used)
    node: PlanNode
    if virtual is None:
        node = Scan(table, columns, tuple(catalog.active_parts(statement.table)))
    else:
        rows = virtual.rows(catalog.committed_tables(), columns)
        typed = tuple((name, schema[name]) for name in columns)
        node = VirtualScan(virtual.schema, virtual.name, typed, rows)
    if statement.where is not None:
        node = Filter(node, statement.where)
    keys = _distinct_keys(statement.order_by)
    if not _is_sort_key_prefix(keys, sort_key):
        node = Sort(node, keys)
    if statement.limit is not None:
        node = Limit(node, statement.limit)
    return Project(node, output)


def _resolve(name: str, schema: dict[str, ColumnType], used: set[str]) -> ColumnType:
    """Return the column's type and record that the Query uses it."""
    if name not in schema:
        raise SchemaError(f"Unknown column {name!r}")
    used.add(name)
    return schema[name]


def _distinct_keys(order_by: tuple[ast.OrderItem, ...]) -> tuple[ast.OrderItem, ...]:
    """Drop repeated columns: rows that reach the second mention are equal on that column."""
    keys: dict[str, ast.OrderItem] = {}
    for item in order_by:
        keys.setdefault(item.column, item)
    return tuple(keys.values())


def _is_sort_key_prefix(keys: tuple[ast.OrderItem, ...], sort_key: list[str]) -> bool:
    """True when a Scan already yields rows in this order, which is always ascending."""
    return not any(key.descending for key in keys) and (
        [key.column for key in keys] == sort_key[: len(keys)]
    )


def _type_of(expr: ast.Expr, schema: dict[str, ColumnType], used: set[str]) -> ColumnType | None:
    """Check ``expr`` and return its type, or None for a parameter."""
    match expr:
        case ast.Literal(value):
            return ColumnType(type(value).__name__)
        case ast.Column(name):
            return _resolve(name, schema, used)
        case ast.Function():
            return ColumnType.STR
        case ast.Param():
            return None
        case ast.Comparison(op, left, right):
            left_type = _type_of(left, schema, used)
            right_type = _type_of(right, schema, used)
            if not _comparable(left_type, right_type):
                raise ValidationError(
                    f"Cannot compare {left_type} {op} {right_type} in {format_expr(expr)}"
                )
        case ast.Not(operand):
            _require_bool(operand, schema, used)
        case ast.And() | ast.Or():
            for operand in chain_operands(expr):
                _require_bool(operand, schema, used)
    return ColumnType.BOOL


def _require_bool(expr: ast.Expr, schema: dict[str, ColumnType], used: set[str]) -> None:
    expr_type = _type_of(expr, schema, used)
    if expr_type not in (ColumnType.BOOL, None):
        raise ValidationError(f"Expected a bool condition, got {expr_type} {format_expr(expr)}")


def _comparable(left: ColumnType | None, right: ColumnType | None) -> bool:
    if left is None or right is None or left is right:
        return True
    return left in _NUMERIC and right in _NUMERIC
