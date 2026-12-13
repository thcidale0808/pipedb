import inspect
import sys
from pathlib import Path

import pytest

import pipedb
from pipedb.errors import SchemaError, TableNotFoundError, ValidationError
from pipedb.sql.ast import And, Column, Comparison, Literal, Not, Or, OrderItem, Param
from pipedb.sql.parser import MAX_DEPTH, parse, parse_expression
from pipedb.sql.plan import Filter, Limit, PlanNode, Project, Scan, Sort, VirtualScan, format_expr
from pipedb.sql.planner import plan


@pytest.fixture
def db(data_dir: Path):
    """A Table ``t`` with two Active Parts, and an empty Table with a quoted name."""
    with pipedb.open(data_dir) as db:
        db.create_table(
            "t", [("a", "int"), ("b", "str"), ("c", "float"), ("d", "bool")], ["a", "b"]
        )
        for a in (1, 2):
            db.insert_from_statement("t", ["a", "b", "c", "d"], [(a, "x", 1.5, True)])
        db.create_table("Order", [("Id", "int")], ["Id"])
        yield db


def _plan(db, sql: str) -> PlanNode:
    return plan(parse(sql), db._system)


def _scan(db, *columns: str) -> Scan:
    table = next(table for table in db._system.committed_tables() if table["table"] == "t")
    return Scan(table, columns, tuple(db._system.active_parts("t")))


def _lines(node: PlanNode) -> list[str]:
    lines = [node.describe()]
    while not isinstance(node, (Scan, VirtualScan)):
        node = node.child
        lines.append(node.describe())
    return lines


# -- trees -----------------------------------------------------------------------------


def test_select_star_scans_every_column(db) -> None:
    every = ("a", "b", "c", "d")
    tree = _plan(db, "SELECT * FROM t")

    assert tree == Project(_scan(db, *every), every)
    assert len(tree.child.parts) == 2


def test_full_query_stacks_every_operator(db) -> None:
    where = Comparison(">", Column("c"), Literal(1))
    tree = _plan(db, "SELECT b FROM t WHERE c > 1 ORDER BY d DESC LIMIT 10")

    assert tree == Project(
        Limit(Sort(Filter(_scan(db, "b", "c", "d"), where), (OrderItem("d", True),)), 10),
        ("b",),
    )


@pytest.mark.parametrize(
    ("sql", "columns"),
    [
        ("SELECT a FROM t", ("a",)),
        ("SELECT c FROM t", ("c",)),
        ("SELECT a FROM t WHERE c > 1", ("a", "c")),
        ("SELECT a FROM t ORDER BY d", ("a", "d")),
        ("SELECT d FROM t WHERE NOT (b = 'x' OR c = 1) ORDER BY a", ("a", "b", "c", "d")),
        ("SELECT c, a, c FROM t", ("a", "c")),
    ],
)
def test_scan_reads_only_the_columns_the_query_uses(db, sql: str, columns) -> None:
    node = _plan(db, sql)
    while not isinstance(node, (Scan, VirtualScan)):
        node = node.child
    assert node.columns == columns


def test_project_keeps_the_select_list_order_and_repeats(db) -> None:
    assert _plan(db, "SELECT c, a, c FROM t") == Project(_scan(db, "a", "c"), ("c", "a", "c"))


@pytest.mark.parametrize("limit", ["0", "$1"])
def test_limit_keeps_zero_and_parameters(db, limit: str) -> None:
    count = 0 if limit == "0" else Param(1)
    assert _plan(db, f"SELECT a FROM t LIMIT {limit}") == Project(
        Limit(_scan(db, "a"), count), ("a",)
    )


def test_empty_table_has_no_parts(db) -> None:
    assert _plan(db, 'SELECT * FROM "Order"').child.parts == ()


def test_parts_are_a_snapshot(db) -> None:
    tree = _plan(db, "SELECT a FROM t")
    db.insert_from_statement("t", ["a", "b", "c", "d"], [(3, "x", 1.5, True)])
    assert len(tree.child.parts) == 2


def test_planning_opens_no_part(db, data_dir: Path) -> None:
    for path in data_dir.rglob("*.col"):
        path.unlink()
    _plan(db, "SELECT * FROM t WHERE a = 1 ORDER BY c")


# -- pruning ---------------------------------------------------------------------------


@pytest.fixture
def ranges(data_dir: Path):
    """A Table ``r`` sorted by (a, b), with Parts covering a = 0-9, 10-19 and 20-29."""
    with pipedb.open(data_dir) as db:
        db.create_table("r", [("b", "int"), ("a", "int")], ["a", "b"])
        for start in (0, 10, 20):
            db.insert_from_statement("r", ["a", "b"], [(start, 5), (start + 9, 5)])
        yield db


def _scan_of(db, where: str) -> Scan:
    node = _plan(db, f"SELECT * FROM r WHERE {where}")
    while not isinstance(node, Scan):
        node = node.child
    return node


@pytest.mark.parametrize(
    ("where", "starts"),
    [
        ("a = 10", [10]),
        ("a = 19", [10]),
        ("a = 9.5", []),
        ("a < 10", [0]),
        ("a <= 10", [0, 10]),
        ("a > 19", [20]),
        ("a >= 19", [10, 20]),
        ("10 > a", [0]),
        ("10 >= a", [0, 10]),
        ("19 < a", [20]),
        ("19 <= a", [10, 20]),
        ("10 = a", [10]),
        ("a > 9 AND a < 20", [10]),
        ("b = 5 AND (b > 1 AND a < 10)", [0]),
        ("a >= 20 AND (a = 1 OR b = 5)", [20]),
        ("a > 100", []),
        ("a = 3 AND a = 7", []),
        ("a > 5 AND a < 3", []),
        ("a > 5 AND a <= 5", []),
        ("a >= 5 AND a < 5", []),
        ("a >= 5 AND a <= 5", [0]),
        ("a >= 9 AND a > 9 AND a < 20 AND a <= 20", [10]),
        ("a > 9 AND a >= 9 AND a <= 20 AND a < 20", [10]),
        ("a > 3 AND a > 15 AND a < 100 AND a < 18", [10]),
    ],
)
def test_range_on_the_first_sort_key_column_prunes_parts(ranges, where: str, starts) -> None:
    scan = _scan_of(ranges, where)
    assert [part["stats"]["min"][0] for part in scan.parts] == starts
    assert scan.pruned == 3 - len(starts)


@pytest.mark.parametrize(
    "where",
    [
        "a = 10 OR a = 100",
        "a = 100 OR b = 100",
        "NOT a < 100",
        "a <> 100",
        "100 <> a",
        "b = 100",
        "a = b",
        "a = $1",
        "(a = 100) = FALSE",
    ],
)
def test_other_conditions_prune_nothing(ranges, where: str) -> None:
    scan = _scan_of(ranges, where)
    assert (len(scan.parts), scan.pruned) == (3, 0)


@pytest.mark.parametrize(
    ("where", "kept"),
    [
        ("d", [True]),
        ("d = TRUE", [True]),
        ("NOT d", [False]),
        ("d = FALSE", [False]),
        ("d AND a = 1", [True]),
        ("d AND NOT d", []),
        ("d OR a = 1", [False, True]),
        ("NOT (d AND a = 1)", [False, True]),
    ],
)
def test_bool_column_is_a_condition(db, where: str, kept) -> None:
    db.create_table("u", [("d", "bool"), ("a", "int")], ["d"])
    for d in (False, True):
        db.insert_from_statement("u", ["d", "a"], [(d, 1)])
    scan = _plan(db, f"SELECT * FROM u WHERE {where}").child.child
    assert [part["stats"]["min"][0] for part in scan.parts] == kept


@pytest.mark.parametrize("legacy", [{}, {"stats": None}])
def test_parts_without_stats_are_kept(ranges, monkeypatch, legacy: dict) -> None:
    first, *others = ranges._system.active_parts("r")
    del first["stats"]
    first |= legacy
    monkeypatch.setattr(ranges._system, "active_parts", lambda table: [first, *others])

    for where in ("a > 100", "a > 5 AND a < 3"):
        scan = _scan_of(ranges, where)
        assert (scan.parts, scan.pruned) == ((first,), 2)


@pytest.mark.parametrize(
    ("where", "parts"), [("a = 10", "1 of 3, 2 pruned"), ("a > 100", "0 of 3, 3 pruned")]
)
def test_describe_shows_pruned_parts(ranges, where: str, parts: str) -> None:
    assert _scan_of(ranges, where).describe() == f"Scan r (parts {parts}) cols=[b, a]"


# -- sort ------------------------------------------------------------------------------


@pytest.mark.parametrize("order_by", ["a", "a ASC", "a, b", "a, a", "a, a DESC, b"])
def test_order_by_a_sort_key_prefix_needs_no_sort(db, order_by: str) -> None:
    assert _plan(db, f"SELECT a, b FROM t ORDER BY {order_by}") == Project(
        _scan(db, "a", "b"), ("a", "b")
    )


@pytest.mark.parametrize(
    ("order_by", "keys"),
    [
        ("b", (OrderItem("b"),)),
        ("b, a", (OrderItem("b"), OrderItem("a"))),
        ("a DESC", (OrderItem("a", True),)),
        ("a, b DESC", (OrderItem("a"), OrderItem("b", True))),
        ("a, b, c", (OrderItem("a"), OrderItem("b"), OrderItem("c"))),
        ("c, c DESC", (OrderItem("c"),)),
    ],
)
def test_any_other_order_by_sorts(db, order_by: str, keys) -> None:
    tree = _plan(db, f"SELECT a FROM t ORDER BY {order_by}")
    assert isinstance(tree.child, Sort)
    assert tree.child.keys == keys


# -- errors ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "where",
    [
        "a = 'x'",
        "b > 1",
        "'x' = a",
        "d = 1",
        "a = TRUE",
        "a = b",
        "1 = 'x'",
        "(a = 1) = 1",
        "a = 1 AND b = 2",
        "a = 1 OR NOT b = 2",
        "a",
        "1",
        "NOT b",
        "d AND a",
    ],
)
def test_incompatible_types_fail_at_plan_time(db, where: str) -> None:
    with pytest.raises(ValidationError) as caught:
        _plan(db, f"SELECT a FROM t WHERE {where}")
    assert caught.value.code == "VALUE_INVALID"


@pytest.mark.parametrize(
    "where",
    [
        "a = 1.5",
        "c = 1",
        "a < c",
        "b = 'x'",
        "d",
        "NOT d",
        "TRUE",
        "d = (a = 1)",
        "a = ?",
        "? = b",
        "? = ?",
        "?",
        "d AND ?",
    ],
)
def test_compatible_types_are_accepted(db, where: str) -> None:
    tree = _plan(db, f"SELECT a FROM t WHERE {where}")
    assert tree.child.expr == parse_expression(where)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT nope FROM t",
        "SELECT a FROM t WHERE nope = 1",
        "SELECT a FROM t WHERE d OR nope = ?",
        "SELECT a FROM t ORDER BY nope",
        "SELECT a FROM t ORDER BY a, nope",
        'SELECT "A" FROM t',
    ],
)
def test_unknown_column_is_a_schema_error(db, sql: str) -> None:
    with pytest.raises(SchemaError, match="Unknown column"):
        _plan(db, sql)


def test_unknown_table(db) -> None:
    with pytest.raises(TableNotFoundError):
        _plan(db, "SELECT a FROM nope")


def test_only_a_select_has_a_plan(db) -> None:
    with pytest.raises(TypeError, match="Begin"):
        _plan(db, "BEGIN")


# -- describe --------------------------------------------------------------------------


def test_describe_gives_one_line_per_node(db) -> None:
    assert _lines(
        _plan(db, "SELECT b FROM t WHERE c > 1 AND b <> 'it''s' ORDER BY d DESC, a LIMIT 10")
    ) == [
        "Project (b)",
        "Limit (10)",
        "Sort (d DESC, a)",
        "Filter (c > 1 AND b <> 'it''s')",
        "Scan t (parts 2) cols=[a, b, c, d]",
    ]


def test_virtual_table_plan(db) -> None:
    sql = "SELECT relname FROM pg_class WHERE relkind = 'r' ORDER BY relname"
    assert _lines(_plan(db, sql)) == [
        "Project (relname)",
        "Sort (relname)",
        "Filter (relkind = 'r')",
        "Scan pg_catalog.pg_class cols=[relname, relkind]",
    ]


def test_describe_quotes_names_and_shows_parameters(db) -> None:
    assert _lines(_plan(db, 'SELECT "Id" FROM "Order" LIMIT ?')) == [
        'Project ("Id")',
        "Limit ($1)",
        'Scan "Order" (parts 0) cols=["Id"]',
    ]


@pytest.mark.parametrize(
    "sql",
    [
        "a = 1 AND b = 'x' AND d",
        "a = 1 AND b = 'x' OR d",
        "(a = 1 OR d) AND b = 'x'",
        "a = 1 OR (d OR b = 'x')",
        "a = 1 AND (d AND b = 'x')",
        "NOT (d OR a = 1)",
        "NOT NOT a = -1",
        "(a = 1) = TRUE",
        "(NOT d) = FALSE",
        "c >= 1.5",
        '"Mixed" = "select"',
        "\"true\" = 'it''s'",
        '"a""b" = 1',
        'b = current_user AND b = version() AND b = "current_user"',
    ],
)
def test_format_expr_round_trips(sql: str) -> None:
    assert format_expr(parse_expression(sql)) == sql


@pytest.mark.parametrize(
    ("value", "text"),
    [
        ("x\ny", r"E'x\ny'"),
        (r"x\ny", r"'x\ny'"),
        ("\\\n", r"E'\\\n'"),
        ("it's\t", r"E'it''s\t'"),
        ("é" + chr(0x2028) + chr(0xE0001), r"E'é\u2028\U000e0001'"),
    ],
)
def test_strings_stay_on_one_line_and_distinct(value: str, text: str) -> None:
    assert format_expr(Literal(value)) == text


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("a\nb", r'U&"a\000ab"'),
        ("\\\n", r'U&"\\\000a"'),
        (chr(0xE0001), r'U&"\+0e0001"'),
        ("a\\b", r'"a\b"'),
    ],
)
def test_names_stay_on_one_line(name: str, text: str) -> None:
    assert format_expr(Column(name)) == text


@pytest.mark.parametrize(("word", "kind"), [("AND", And), ("OR", Or)])
def test_long_chains_do_not_hit_the_recursion_limit(db, word: str, kind: type) -> None:
    where = f" {word} ".join(["a = 1"] * 5000)
    tree = _plan(db, f"SELECT a FROM t WHERE {where}")
    assert isinstance(tree.child.expr, kind)
    assert tree.child.describe() == f"Filter ({where})"


@pytest.mark.parametrize("word", ["AND", "OR"])
def test_plans_with_long_chains_compare_hash_and_print(db, word: str) -> None:
    sql = "SELECT a FROM t WHERE " + f" {word} ".join(["a = 1"] * 5000)
    tree = _plan(db, sql)
    assert tree == _plan(db, sql)
    assert tree != _plan(db, sql.replace("a = 1", "a = 2", 1))
    assert hash(tree) == hash(_plan(db, sql))
    assert repr(tree).count("Comparison(") == 5000


def test_every_node_is_hashable(db) -> None:
    sql = "SELECT b FROM t WHERE c > 1 ORDER BY d LIMIT 10"
    node = _plan(db, sql)
    counts = {node: 1}
    while not isinstance(node, Scan):
        node = node.child
        counts[node] = 1
    assert len(counts) == 5
    assert _plan(db, sql) in counts


def test_deepest_mixed_nesting_describes_within_few_frames(db) -> None:
    where = "d"
    for _ in range(MAX_DEPTH):
        where = f"({where}) = TRUE AND d OR d"
    node = _plan(db, f"SELECT a FROM t WHERE {where}").child
    # The parser drops only the parentheses around the innermost plain column.
    expected = where.replace("(d)", "d", 1)

    limit = sys.getrecursionlimit()
    sys.setrecursionlimit(len(inspect.stack()) + 50)
    try:
        text = node.describe()
    finally:
        sys.setrecursionlimit(limit)
    assert text == f"Filter ({expected})"


def test_deep_nesting_within_the_parser_limit_plans(db) -> None:
    where = "NOT (" * 50 + "d" + ")" * 50
    tree = _plan(db, f"SELECT a FROM t WHERE {where}")
    assert isinstance(tree.child.expr, Not)
    assert tree.child.describe().startswith("Filter (NOT NOT ")
