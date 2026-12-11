import pytest

from pipedb.errors import SchemaError, SqlSyntaxError, SqlUnsupportedError
from pipedb.sql.ast import (
    And,
    Begin,
    Column,
    Commit,
    Comparison,
    CreateTable,
    Insert,
    Literal,
    OrderItem,
    Param,
    Rollback,
    Select,
    Set,
    Show,
)
from pipedb.sql.parser import parse

# -- round trips -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SELECT * FROM t", Select("t", None)),
        ('select a, B, "Mixed" from T', Select("t", ("a", "b", "Mixed"))),
        (
            "SELECT a FROM t WHERE a > 1 AND b = 'x'",
            Select(
                "t",
                ("a",),
                And(
                    Comparison(">", Column("a"), Literal(1)),
                    Comparison("=", Column("b"), Literal("x")),
                ),
            ),
        ),
        (
            "SELECT * FROM t ORDER BY a, b DESC, c ASC",
            Select("t", None, order_by=(OrderItem("a"), OrderItem("b", True), OrderItem("c"))),
        ),
        ("SELECT * FROM t LIMIT 10", Select("t", None, limit=10)),
        ("SELECT * FROM t LIMIT 0", Select("t", None, limit=0)),
        ("SELECT * FROM t LIMIT ?", Select("t", None, limit=Param(1))),
        (
            "SELECT a FROM t WHERE a = $1 ORDER BY a DESC LIMIT $2;",
            Select(
                "t",
                ("a",),
                Comparison("=", Column("a"), Param(1)),
                (OrderItem("a", True),),
                Param(2),
            ),
        ),
    ],
)
def test_select(sql: str, expected: Select) -> None:
    assert parse(sql) == expected


def test_qmark_params_number_across_where_and_limit() -> None:
    statement = parse("SELECT * FROM t WHERE a = ? LIMIT ?")
    assert statement.where == Comparison("=", Column("a"), Param(1))
    assert statement.limit == Param(2)


def test_non_reserved_keywords_are_names_in_every_statement() -> None:
    assert parse("SELECT values FROM t WHERE values = 1 ORDER BY values") == Select(
        "t", ("values",), Comparison("=", Column("values"), Literal(1)), (OrderItem("values"),)
    )
    assert parse("CREATE TABLE t (values INT) ORDER BY (values)") == CreateTable(
        "t", (("values", "int"),), ("values",)
    )
    assert parse("INSERT INTO t (values) VALUES (+1)") == Insert("t", ("values",), ((Literal(1),),))


def test_create_table() -> None:
    assert parse("CREATE TABLE events (ts BIGINT, name TEXT, ok BOOLEAN) ORDER BY (ts, name)") == (
        CreateTable("events", (("ts", "int"), ("name", "str"), ("ok", "bool")), ("ts", "name"))
    )


@pytest.mark.parametrize(
    ("type_sql", "type_name"),
    [
        ("INT", "int"),
        ("integer", "int"),
        ("BIGINT", "int"),
        ("DOUBLE PRECISION", "float"),
        ("double precision", "float"),
        ("FLOAT", "float"),
        ("REAL", "float"),
        ("TEXT", "str"),
        ("VARCHAR", "str"),
        ("VARCHAR(255)", "str"),
        ("BOOLEAN", "bool"),
    ],
)
def test_type_names_map_to_pipedb_types(type_sql: str, type_name: str) -> None:
    statement = parse(f"CREATE TABLE t (a {type_sql}) ORDER BY (a)")
    assert statement.columns == (("a", type_name),)


@pytest.mark.parametrize("type_sql", ["DATE", "DOUBLE", "JSONB", "SERIAL"])
def test_unknown_type_is_schema_error(type_sql: str) -> None:
    with pytest.raises(SchemaError):
        parse(f"CREATE TABLE t (a {type_sql}) ORDER BY (a)")


def test_insert() -> None:
    assert parse("INSERT INTO t (a, b) VALUES (1, 'x'), (-2.5, TRUE), (?, ?)") == Insert(
        "t",
        ("a", "b"),
        (
            (Literal(1), Literal("x")),
            (Literal(-2.5), Literal(True)),
            (Param(1), Param(2)),
        ),
    )


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SET extra_float_digits = 3", Set("extra_float_digits", 3)),
        ("SET client_encoding TO 'UTF8'", Set("client_encoding", "UTF8")),
        ("SET datestyle = ISO", Set("datestyle", "iso")),
        ("set my.option = -1;", Set("my.option", -1)),
        ("SET my.option = +1", Set("my.option", 1)),
        ("SHOW server_version", Show("server_version")),
        ("SHOW ALL", Show("all")),
        ("BEGIN", Begin()),
        ("begin transaction;", Begin()),
        ("COMMIT", Commit()),
        ("COMMIT WORK", Commit()),
        ("ROLLBACK;", Rollback()),
    ],
)
def test_session_and_transaction_statements(sql: str, expected: object) -> None:
    assert parse(sql) == expected


def test_comments_and_whitespace_around_statement() -> None:
    assert parse("  -- hi\n SELECT * FROM t /* x */ ;  -- bye") == Select("t", None)


# -- syntax errors ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "position"),
    [
        ("SELECT * FROM t LIMIT 1 2", 24),
        ("SELECT * FROM t WHERE a = 1 b", 28),
        ("SELECT * FROM t; SELECT * FROM u", 17),
        ("SELECT * FROM t;;", 16),
        ("COMMIT; COMMIT", 8),
        ("SELECT * FROM t WHERE", 21),
        ("SELECT FROM t", 7),
        ("SELECT * t", 9),
        ("SELECT * FROM t LIMIT -1", 22),
        ("SELECT * FROM t LIMIT 1.5", 22),
        ("SELECT * FROM t ORDER a", 22),
        ("CREATE TABLE t (a INT)", 22),
        ("CREATE TABLE t (a INT) ORDER BY a", 32),
        ("INSERT INTO t VALUES (1)", 14),
        ("INSERT INTO t (a, b) VALUES (1)", 28),
        ("INSERT INTO t (a) VALUES (b)", 26),
        ("INSERT INTO t (a) VALUES (begin)", 26),
        ("INSERT INTO t (a) VALUES (1 = 1)", 28),
        ("SET x", 5),
        ("", 0),
        ("hello", 0),
    ],
)
def test_syntax_errors_carry_position(sql: str, position: int) -> None:
    with pytest.raises(SqlSyntaxError) as caught:
        parse(sql)
    assert caught.value.code == "SQL_SYNTAX"
    assert caught.value.position == position


# -- unsupported syntax ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "position"),
    [
        ("SELECT * FROM t JOIN u ON t.a = u.a", 16),
        ("SELECT * FROM t INNER JOIN u ON t.a = u.a", 16),
        ("SELECT * FROM t LEFT JOIN u ON t.a = u.a", 16),
        ("SELECT * FROM t, u", 15),
        ("SELECT a FROM t GROUP BY a", 16),
        ("SELECT a FROM t WHERE a = 1 GROUP BY a", 28),
        ("SELECT a FROM t GROUP BY a HAVING a > 1", 16),
        ("SELECT * FROM t UNION SELECT * FROM u", 16),
        ("SELECT * FROM t LIMIT 1 OFFSET 2", 24),
        ("SELECT DISTINCT a FROM t", 7),
        ("SELECT count(a) FROM t", 12),
        ("SELECT a AS b FROM t", 9),
        ("SELECT 1", 7),
        ("SELECT t.a FROM t", 8),
        ("SELECT * FROM t x", 16),
        ("SELECT * FROM t ORDER BY 1", 25),
        ("UPDATE t SET a = 1", 0),
        ("DELETE FROM t", 0),
        ("DROP TABLE t", 0),
        ("EXPLAIN SELECT * FROM t", 0),
        ("CREATE INDEX i ON t (a)", 7),
        ("INSERT INTO t (a) SELECT a FROM u", 18),
        ("INSERT INTO t (a) VALUES (NULL)", 26),
    ],
)
def test_unsupported_syntax(sql: str, position: int) -> None:
    with pytest.raises(SqlUnsupportedError) as caught:
        parse(sql)
    assert caught.value.code == "SQL_UNSUPPORTED"
    assert caught.value.position == position
