import pytest

from pipedb.errors import SqlSyntaxError
from pipedb.sql.ast import And, Column, Comparison, Literal, Not, Or, Param
from pipedb.sql.lexer import NON_RESERVED_KEYWORDS
from pipedb.sql.parser import MAX_DEPTH, parse_expression

a, b, c = Column("a"), Column("b"), Column("c")


def eq(col: Column, value: object) -> Comparison:
    return Comparison("=", col, Literal(value))


@pytest.mark.parametrize(
    ("sql", "op"),
    [
        ("a = 1", "="),
        ("a <> 1", "<>"),
        ("a != 1", "<>"),
        ("a < 1", "<"),
        ("a <= 1", "<="),
        ("a > 1", ">"),
        ("a >= 1", ">="),
    ],
)
def test_comparison_operators(sql: str, op: str) -> None:
    assert parse_expression(sql) == Comparison(op, a, Literal(1))


def test_literals() -> None:
    assert parse_expression("a = 'x'") == eq(a, "x")
    assert parse_expression("a = 1.5") == eq(a, 1.5)
    assert parse_expression("a = TRUE") == eq(a, True)
    assert parse_expression("a > -3") == Comparison(">", a, Literal(-3))
    assert parse_expression("a > - 2.5") == Comparison(">", a, Literal(-2.5))
    assert parse_expression("a = +5") == eq(a, 5)


def test_literal_equality_includes_the_type() -> None:
    assert len({Literal(1), Literal(1.0), Literal(True)}) == 3
    assert Literal(1) != Literal(True)
    assert Literal(1) == Literal(1)
    assert Literal("1") != Column("1")


@pytest.mark.parametrize("name", sorted(NON_RESERVED_KEYWORDS))
def test_non_reserved_keywords_are_column_names(name: str) -> None:
    assert parse_expression(f"{name} = 1") == eq(Column(name.lower()), 1)


@pytest.mark.parametrize(
    ("prefix", "suffix", "width"), [("(", ")", 1), ("NOT ", "", 4)], ids=["parens", "not"]
)
def test_nesting_is_limited(prefix: str, suffix: str, width: int) -> None:
    parse_expression(prefix * MAX_DEPTH + "a" + suffix * MAX_DEPTH)
    with pytest.raises(SqlSyntaxError, match="nested too deeply") as caught:
        parse_expression(prefix * 250 + "a" + suffix * 250)
    assert caught.value.position == MAX_DEPTH * width


def test_nesting_limit_counts_depth_not_total_parentheses() -> None:
    parse_expression(" AND ".join(["(NOT a)"] * (MAX_DEPTH + 1)))


def test_column_on_both_sides_and_literal_on_left() -> None:
    assert parse_expression("1 < a") == Comparison("<", Literal(1), a)
    assert parse_expression("a = b") == Comparison("=", a, b)


def test_bare_operand_is_an_expression() -> None:
    assert parse_expression("flag") == Column("flag")
    assert parse_expression("TRUE") == Literal(True)


def test_not_binds_tighter_than_and_which_binds_tighter_than_or() -> None:
    expr = parse_expression("NOT a = 1 AND b = 2 OR c = 3")
    assert expr == Or(And(Not(eq(a, 1)), eq(b, 2)), eq(c, 3))


def test_or_on_left_still_lower_than_and() -> None:
    assert parse_expression("a = 1 OR b = 2 AND c = 3") == Or(eq(a, 1), And(eq(b, 2), eq(c, 3)))


def test_and_or_are_left_associative() -> None:
    assert parse_expression("a = 1 AND b = 2 AND c = 3") == And(And(eq(a, 1), eq(b, 2)), eq(c, 3))
    assert parse_expression("a = 1 OR b = 2 OR c = 3") == Or(Or(eq(a, 1), eq(b, 2)), eq(c, 3))


def test_parentheses_override_precedence() -> None:
    expr = parse_expression("(a = 1 OR b = 2) AND NOT (c = 3)")
    assert expr == And(Or(eq(a, 1), eq(b, 2)), Not(eq(c, 3)))


def test_double_not() -> None:
    assert parse_expression("NOT NOT a = 1") == Not(Not(eq(a, 1)))


def test_qmark_parameters_numbered_in_order() -> None:
    expr = parse_expression("a = ? AND b > ?")
    assert expr == And(Comparison("=", a, Param(1)), Comparison(">", b, Param(2)))


def test_dollar_parameters_keep_their_number() -> None:
    expr = parse_expression("a = $2 OR b = $1")
    assert expr == Or(Comparison("=", a, Param(2)), Comparison("=", b, Param(1)))


@pytest.mark.parametrize(
    ("sql", "position"),
    [
        ("a = ? AND b = $1", 14),
        ("a =", 3),
        ("a = 1 AND", 9),
        ("(a = 1", 6),
        ("a = 1)", 5),
        ("a = 1 b", 6),
        ("a < b < c", 6),
        ("a = - b", 6),
        ("a = + b", 6),
        ("order = 1", 0),
        ("AND a = 1", 0),
        ("a = 'x", 4),
    ],
)
def test_syntax_errors_report_position(sql: str, position: int) -> None:
    with pytest.raises(SqlSyntaxError) as caught:
        parse_expression(sql)
    assert caught.value.code == "SQL_SYNTAX"
    assert caught.value.position == position


def test_and_or_repr_equality_and_hash_follow_the_tree() -> None:
    chain = parse_expression("a AND b AND c")
    grouped = parse_expression("a AND (b AND c)")
    assert repr(chain) == (
        "And(left=And(left=Column(name='a'), right=Column(name='b')), right=Column(name='c'))"
    )
    assert chain == And(And(Column("a"), Column("b")), Column("c"))
    assert hash(chain) == hash(And(And(Column("a"), Column("b")), Column("c")))
    assert chain != grouped
    assert And(Column("a"), Column("b")) != Or(Column("a"), Column("b"))
