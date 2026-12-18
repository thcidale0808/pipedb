import pytest

from pipedb.errors import SchemaError, SqlSyntaxError, SqlUnsupportedError
from pipedb.sql.ast import (
    And,
    Begin,
    Column,
    Commit,
    Comparison,
    CreateTable,
    Deallocate,
    Explain,
    Function,
    Insert,
    Literal,
    OrderItem,
    Param,
    Rollback,
    Select,
    SelectFunctions,
    Set,
    SetTransaction,
    Show,
)
from pipedb.sql.parser import parse


def _set(name: str, *values: object) -> Set:
    return Set(name, tuple(Literal(value) for value in values))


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


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("EXPLAIN SELECT a FROM t", Explain(Select("t", ("a",)))),
        (
            "explain analyze SELECT * FROM t LIMIT ?;",
            Explain(Select("t", None, limit=Param(1)), True),
        ),
    ],
)
def test_explain(sql: str, expected: Explain) -> None:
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


@pytest.mark.parametrize(
    "type_sql", ["DATE", "DOUBLE", "JSONB", "SERIAL", '"int"', '"double" "precision"']
)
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
        ("SET extra_float_digits = 3", Set("extra_float_digits", (Literal(3),))),
        ("SET client_encoding TO 'UTF8'", Set("client_encoding", (Literal("UTF8"),))),
        ("SET datestyle = ISO", Set("datestyle", (Literal("iso"),))),
        ("set my.option = -1;", Set("my.option", (Literal(-1),))),
        ("SET my.option = +1", Set("my.option", (Literal(1),))),
        ('SET search_path = public, "$user"', _set("search_path", "public", "$user")),
        ("SET datestyle = ISO, MDY", _set("datestyle", "iso", "mdy")),
        ('SET search_path = "MySchema"', _set("search_path", "MySchema")),
        ("SET x = ON", _set("x", "on")),
        ("SET SESSION search_path TO DEFAULT", _set("search_path", "default")),
        ("SET LOCAL x = 1", Set("x", (Literal(1),), local=True)),
        ("SET session = 1", _set("session", 1)),
        ("SET TIME ZONE 'UTC'", _set("timezone", "UTC")),
        ("SET TRANSACTION READ ONLY", SetTransaction(("read only",))),
        (
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
            SetTransaction(("read write",), session=True),
        ),
        (
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
            SetTransaction(("isolation level read committed",), session=True),
        ),
        ("SHOW TRANSACTION ISOLATION LEVEL", Show("transaction_isolation")),
        ("show transaction_read_only", Show("transaction_read_only")),
        ("SHOW TIME ZONE", Show("timezone")),
        ("BEGIN READ ONLY", Begin(("read only",))),
        ("BEGIN ISOLATION LEVEL SERIALIZABLE;", Begin(("isolation level serializable",))),
        (
            "BEGIN WORK ISOLATION LEVEL REPEATABLE READ, READ WRITE NOT DEFERRABLE",
            Begin(("isolation level repeatable read", "read write", "not deferrable")),
        ),
        ("SHOW server_version", Show("server_version")),
        ("SHOW ALL", Show("all")),
        ("BEGIN", Begin()),
        ("begin transaction;", Begin()),
        ("COMMIT", Commit()),
        ("COMMIT WORK", Commit()),
        ("ROLLBACK;", Rollback()),
        ("DEALLOCATE s", Deallocate("s")),
        ('deallocate prepare "S";', Deallocate("S")),
        ("DEALLOCATE ALL", Deallocate(None)),
        ("DEALLOCATE prepare", Deallocate("prepare")),
    ],
)
def test_session_and_transaction_statements(sql: str, expected: object) -> None:
    assert parse(sql) == expected


def test_set_distinguishes_value_types() -> None:
    assert parse("SET x = 1") != parse("SET x = TRUE")
    assert parse("SET x = 1") != parse("SET x = 1.0")


def test_quoted_names_are_not_bare_words() -> None:
    assert parse('SELECT "is" FROM "cross" WHERE "in" = 1') == Select(
        "cross", ("is",), Comparison("=", Column("in"), Literal(1))
    )
    assert parse("CREATE TABLE t (generated INT) ORDER BY (generated)").sort_key == ("generated",)
    assert parse('CREATE TABLE t ("primary" INT) ORDER BY ("primary")').sort_key == ("primary",)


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
        ("INSERT INTO t (a, b) VALUES (1)", 28),
        ("INSERT INTO t (a) VALUES (b)", 26),
        ("INSERT INTO t (a) VALUES (begin)", 26),
        ("SET x", 5),
        ("SET x = 1,", 10),
        ('SET x "to" 1', 6),
        ('BEGIN "work"', 6),
        ("BEGIN READ", 6),
        ("BEGIN READ ONLY,", 16),
        ("BEGIN ISOLATION LEVEL READ", 22),
        ("SELECT * FROM t WHERE a = 1 = 2", 28),
        ("SELECT a, FROM t", 10),
        ("SELECT * FROM a.", 16),
        ("CREATE TABLE t (id INT, current_user TEXT) ORDER BY (id)", 24),
        ("CREATE TABLE t (a INT) ORDER BY (session_user)", 33),
        ("CREATE TABLE current_catalog (a INT) ORDER BY (a)", 13),
        ("INSERT INTO t (id, current_schema) VALUES (1, 'x')", 19),
        ("SELECT * FROM current_user", 14),
        ("SELECT version(),", 17),
        ("SELECT version(1)", 15),
        ("SELECT current_user()", 19),
        ("SELECT current_user.version()", 19),
        ("", 0),
        ("hello", 0),
        ("EXPLAIN", 7),
        ("EXPLAIN ANALYZE", 15),
        ("EXPLAIN hello", 8),
        ("EXPLAIN SELECT a FROM t; SELECT a FROM t", 25),
    ],
)
def test_syntax_errors_carry_position(sql: str, position: int) -> None:
    with pytest.raises(SqlSyntaxError) as caught:
        parse(sql)
    assert caught.value.code == "SQL_SYNTAX"
    assert caught.value.position == position


# -- schemas and functions -------------------------------------------------------------


def test_table_names_may_have_a_schema() -> None:
    assert parse('SELECT a FROM Public."T"') == Select("T", ("a",), schema="public")
    assert parse("INSERT INTO s.t (a) VALUES (1)") == Insert(
        "t", ("a",), ((Literal(1),),), schema="s"
    )


def test_create_table_accepts_the_public_schema() -> None:
    assert parse("CREATE TABLE public.t (a INT) ORDER BY (a)") == CreateTable(
        "t", (("a", "int"),), ("a",), schema="public"
    )


def test_functions() -> None:
    sql = "SELECT version(), pg_catalog.current_database(), CURRENT_USER, current_schema"
    assert parse(sql) == SelectFunctions(
        tuple(map(Function, ("version", "current_database", "current_user", "current_schema")))
    )
    assert parse("SELECT a FROM t WHERE a = current_schema()").where == Comparison(
        "=", Column("a"), Function("current_schema")
    )


def test_function_names_can_still_name_columns() -> None:
    assert parse('SELECT version, "current_user" FROM t') == Select(
        "t", ("version", "current_user")
    )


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
        ("EXPLAIN INSERT INTO t (a) VALUES (1)", 8),
        ("EXPLAIN CREATE TABLE t (a INT) ORDER BY (a)", 8),
        ("EXPLAIN ANALYZE INSERT INTO t (a) VALUES (1)", 16),
        ("EXPLAIN ANALYZE CREATE TABLE t (a INT) ORDER BY (a)", 16),
        ("EXPLAIN DELETE FROM t", 8),
        ("EXPLAIN WITH x AS (SELECT a FROM t) SELECT a FROM x", 8),
        ("EXPLAIN VERBOSE SELECT * FROM t", 8),
        ("EXPLAIN (ANALYZE) SELECT * FROM t", 8),
        ("EXPLAIN SELECT * FROM t JOIN u ON a = b", 24),
        ("EXPLAIN SELECT version()", 8),
        ("CREATE INDEX i ON t (a)", 7),
        ("INSERT INTO t (a) SELECT a FROM u", 18),
        ("INSERT INTO t (a) VALUES (NULL)", 26),
        ("ANALYZE t", 0),
        ("ALTER TABLE t ADD COLUMN b INT", 0),
        ("TRUNCATE t", 0),
        ("WITH x AS (SELECT a FROM t) SELECT a FROM x", 0),
        ("START TRANSACTION", 0),
        ("END", 0),
        ("ABORT", 0),
        ("COPY t FROM STDIN", 0),
        ("SAVEPOINT PGJDBC_AUTOSAVE", 0),
        ("VALUES (1)", 0),
        ("ROLLBACK TO SAVEPOINT s", 9),
        ("COMMIT AND CHAIN", 7),
        ("SET ROLE admin", 4),
        ("SET TRANSACTION SNAPSHOT 'x'", 16),
        ("SELECT * FROM t WHERE t.a = 1", 23),
        ("SELECT * FROM t WHERE a IS NULL", 24),
        ("SELECT * FROM t WHERE a = NULL", 26),
        ("SELECT * FROM t WHERE a IN (1)", 24),
        ("SELECT * FROM t WHERE a NOT IN (1)", 24),
        ("SELECT * FROM t WHERE a LIKE 'x'", 24),
        ("SELECT * FROM t WHERE a BETWEEN 1 AND 2", 24),
        ("SELECT * FROM t WHERE lower(a) = 'x'", 27),
        ("SELECT * FROM t WHERE a + 1 = 2", 24),
        ("SELECT a::text FROM t", 8),
        ("SELECT * FROM t WHERE a / 2 = 1", 24),
        ("SELECT * FROM t WHERE a || 'x' = 'y'", 24),
        ("CREATE TABLE t (a INT[])", 21),
        ("SELECT * FROM t WHERE a = (SELECT 1)", 26),
        ("SELECT * FROM t ORDER BY lower(a)", 30),
        ("SELECT * FROM t ORDER BY a NULLS LAST", 27),
        ("SELECT * FROM t ORDER BY a DESC NULLS LAST", 32),
        ("SELECT * FROM t ORDER BY -a", 25),
        ("SELECT * FROM (SELECT a FROM t)", 14),
        ("CREATE TABLE IF NOT EXISTS t (a INT) ORDER BY (a)", 13),
        ("CREATE TABLE t (a INT NOT NULL) ORDER BY (a)", 22),
        ("CREATE TABLE t (a INT DEFAULT 1) ORDER BY (a)", 22),
        ("CREATE TABLE t (a INT, PRIMARY KEY (a)) ORDER BY (a)", 23),
        ("CREATE TABLE t AS SELECT * FROM u", 15),
        ("CREATE TABLE t (a INT) PARTITION BY (a) ORDER BY (a)", 23),
        ("INSERT INTO t (a) VALUES (1) RETURNING a", 29),
        ("INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING", 29),
        ("INSERT INTO t (a) VALUES (DEFAULT)", 26),
        ("INSERT INTO t DEFAULT VALUES", 14),
        ("INSERT INTO t SELECT * FROM u", 14),
        ("INSERT INTO t (SELECT * FROM u)", 15),
        ("INSERT INTO t VALUES (1)", 14),
        ("INSERT INTO t (a) VALUES (1 = 1)", 28),
        ("INSERT INTO t (a) VALUES (1 + 1)", 28),
        ("INSERT INTO t (a) VALUES (now())", 29),
        ("SELECT * FROM t CROSS JOIN u", 16),
        ("SELECT * FROM t FULL JOIN u ON a = b", 16),
        ("SELECT * FROM t NATURAL JOIN u", 16),
        ("SELECT a FROM t WHERE a = 1 EXCEPT SELECT a FROM u", 28),
        ("SELECT a FROM t INTERSECT SELECT a FROM u", 16),
        ("SELECT a FROM t FETCH FIRST 1 ROWS ONLY", 16),
        ("SELECT a FROM t LIMIT 1 FOR UPDATE", 24),
        ("SELECT -1", 7),
        ("SELECT $1", 7),
        ("SELECT ?", 7),
        ("SELECT NULL", 7),
        ("SELECT (a) FROM t", 7),
        ("SELECT a + 1 FROM t", 9),
        ("SELECT a = 1 FROM t", 9),
        ("SELECT *, a FROM t", 8),
        ("SELECT * FROM a.b.c", 17),
        ("SELECT version() FROM t", 17),
        ("SELECT version() LIMIT 1", 17),
        ("SELECT version() AS v", 17),
        ("SELECT version() = 'x'", 17),
        ("SELECT version(), a", 18),
        ("SELECT a, version() FROM t", 10),
        ("SELECT * FROM t ORDER BY current_user", 25),
        ("INSERT INTO t (a) VALUES (current_user)", 26),
        ("INSERT INTO a.b.c (a) VALUES (1)", 15),
        ("CREATE TABLE s.t (a INT) ORDER BY (a)", 13),
        ("CREATE TABLE pg_catalog.pg_type (a INT) ORDER BY (a)", 13),
    ],
)
def test_unsupported_syntax(sql: str, position: int) -> None:
    with pytest.raises(SqlUnsupportedError) as caught:
        parse(sql)
    assert caught.value.code == "SQL_UNSUPPORTED"
    assert caught.value.position == position


def test_unsupported_join_is_named_in_the_message() -> None:
    with pytest.raises(SqlUnsupportedError, match="CROSS is not supported"):
        parse("SELECT * FROM t CROSS JOIN u")
