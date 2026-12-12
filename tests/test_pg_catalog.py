import re

import pytest

import pipedb
from pipedb.core.types import ColumnType
from pipedb.errors import (
    LockedError,
    SchemaError,
    SqlUnsupportedError,
    TableNotFoundError,
    ValidationError,
)
from pipedb.pg.catalog import VIRTUAL_TABLES, Session, Settings, _UserTable
from pipedb.pg.messages import BOOL_OID, FLOAT8_OID, INT8_OID, TEXT_OID
from pipedb.sql.ast import BARE_FUNCTIONS, CALLED_FUNCTIONS

TABLE_NAMES = [f"{schema}.{name}" for schema, name in VIRTUAL_TABLES]


@pytest.fixture
def db(data_dir):
    with pipedb.open(data_dir) as db:
        db.execute(
            "CREATE TABLE events (ts BIGINT, name TEXT, score FLOAT, ok BOOLEAN) ORDER BY (ts)"
        )
        db.execute("CREATE TABLE users (id BIGINT) ORDER BY (id)")
        yield db


def _rows(db, sql: str, params=()) -> list[tuple]:
    return list(db.execute(sql, params))


# -- virtual tables --------------------------------------------------------------------


def test_the_planned_tables_exist() -> None:
    assert TABLE_NAMES == [
        "pg_catalog.pg_namespace",
        "pg_catalog.pg_database",
        "pg_catalog.pg_class",
        "pg_catalog.pg_attribute",
        "pg_catalog.pg_type",
        "information_schema.tables",
        "information_schema.columns",
    ]


@pytest.mark.parametrize("table", TABLE_NAMES)
def test_rows_match_the_declared_columns(db, table) -> None:
    result = db.execute(f"SELECT * FROM {table}")
    rows = list(result)
    assert rows
    assert result.tag == f"SELECT {len(rows)}"
    for row in rows:
        for (name, column_type), value in zip(result.columns, row, strict=True):
            assert value is None or type(value).__name__ == column_type, name


def test_no_row_has_a_column_the_table_does_not_declare() -> None:
    tables = [_UserTable({"table": "t", "op_id": 1, "columns": [["a", "int"], ["b", "str"]]})]
    for table in VIRTUAL_TABLES.values():
        declared = {name for name, _ in table.columns}
        for row in table._build(tables, Session()):
            assert row.keys() <= declared


def test_information_schema_tables_lists_the_user_tables(db) -> None:
    sql = "SELECT table_name FROM information_schema.tables"
    assert _rows(db, sql) == [("events",), ("users",)]
    result = db.execute(sql)
    db.execute("CREATE TABLE later (a INT) ORDER BY (a)")
    assert list(result) == [("events",), ("users",)]
    assert _rows(db, sql) == [("events",), ("users",), ("later",)]


def test_pg_attribute_matches_each_table(db) -> None:
    oids = dict(_rows(db, "SELECT relname, oid FROM pg_class"))
    assert len(set(oids.values())) == 2
    sql = "SELECT attnum, attname, atttypid, attlen FROM pg_attribute WHERE attrelid = ?"
    assert _rows(db, sql, [oids["events"]]) == [
        (1, "ts", INT8_OID, 8),
        (2, "name", TEXT_OID, -1),
        (3, "score", FLOAT8_OID, 8),
        (4, "ok", BOOL_OID, 1),
    ]
    assert _rows(db, sql, [oids["users"]]) == [(1, "id", INT8_OID, 8)]


def test_table_oids_survive_a_restart(db, data_dir) -> None:
    sql = "SELECT relname, oid FROM pg_class"
    before = _rows(db, sql)
    db.close()
    with pipedb.open(data_dir) as reopened:
        assert _rows(reopened, sql) == before


def test_oids_refer_to_rows_of_other_tables(db) -> None:
    namespaces = set(_rows(db, "SELECT oid FROM pg_namespace"))
    types = set(_rows(db, "SELECT oid FROM pg_type"))
    assert set(_rows(db, "SELECT relnamespace FROM pg_class")) <= namespaces
    assert set(_rows(db, "SELECT typnamespace FROM pg_type")) <= namespaces
    assert set(_rows(db, "SELECT atttypid FROM pg_attribute")) <= types


def test_information_schema_columns(db) -> None:
    sql = (
        "SELECT column_name, ordinal_position, data_type, numeric_precision "
        "FROM information_schema.columns "
        "WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position"
    )
    assert _rows(db, sql, ["events"]) == [
        ("ts", 1, "bigint", 64),
        ("name", 2, "text", None),
        ("score", 3, "double precision", 53),
        ("ok", 4, "boolean", None),
    ]


def test_database_and_namespaces(db) -> None:
    assert _rows(db, "SELECT datname FROM pg_database WHERE datname = current_database()") == [
        ("pipedb",)
    ]
    assert _rows(db, "SELECT nspname FROM pg_catalog.pg_namespace ORDER BY nspname") == [
        ("information_schema",),
        ("pg_catalog",),
        ("public",),
    ]


def test_empty_database(data_dir) -> None:
    with pipedb.open(data_dir) as db:
        for table in ("pg_class", "pg_attribute", "information_schema.tables"):
            assert _rows(db, f"SELECT * FROM {table}") == []


# -- names -----------------------------------------------------------------------------


def test_public_schema_means_the_user_tables(db) -> None:
    assert db.execute("INSERT INTO public.users (id) VALUES (7)").tag == "INSERT 0 1"
    assert _rows(db, "SELECT id FROM public.users") == [(7,)]


def test_a_user_table_can_share_a_virtual_table_name(db) -> None:
    db.execute("CREATE TABLE tables (a INT) ORDER BY (a)")
    db.execute("INSERT INTO tables (a) VALUES (1)")
    assert _rows(db, "SELECT * FROM tables") == [(1,)]

    # As in Postgres, pg_catalog comes before public for an unqualified name.
    db.execute("CREATE TABLE public.pg_class (a INT) ORDER BY (a)")
    db.execute("INSERT INTO public.pg_class (a) VALUES (2)")
    assert _rows(db, "SELECT * FROM public.pg_class") == [(2,)]
    assert ("pg_class",) in _rows(db, "SELECT relname FROM pg_class")


@pytest.mark.parametrize(
    "sql",
    ["CREATE TABLE pg_type (id INT) ORDER BY (id)", "INSERT INTO pg_type (id) VALUES (1)"],
)
def test_writing_to_a_shadowed_name_suggests_the_schema(db, sql) -> None:
    with pytest.raises(SqlUnsupportedError, match=r"as in public\.pg_type"):
        db.execute(sql)
    assert ("pg_type",) not in _rows(db, "SELECT relname FROM pg_class")


def test_a_column_named_like_a_function_must_be_quoted(db) -> None:
    db.execute('CREATE TABLE t (id INT, "current_user" TEXT) ORDER BY (id)')
    db.execute("INSERT INTO t (id, \"current_user\") VALUES (1, 'ann')")
    assert _rows(db, "SELECT id FROM t WHERE \"current_user\" = 'ann'") == [(1,)]
    assert _rows(db, "SELECT id FROM t WHERE current_user = 'ann'") == []


@pytest.mark.parametrize(
    "table", ["information_schema.users", "pg_catalog.users", "nope.users", "public.pg_class"]
)
def test_unknown_names(db, table) -> None:
    with pytest.raises(TableNotFoundError):
        db.execute(f"SELECT * FROM {table}")
    with pytest.raises(TableNotFoundError):
        db.execute(f"INSERT INTO {table} (id) VALUES (1)")


def test_virtual_queries_are_checked_like_others(db) -> None:
    with pytest.raises(SchemaError):
        db.execute("SELECT nope FROM pg_class")
    with pytest.raises(ValidationError):
        db.execute("SELECT oid FROM pg_class WHERE oid = 'x'")
    with pytest.raises(ValidationError):
        db.execute("SELECT oid FROM pg_class WHERE oid = version()")


@pytest.mark.parametrize("table", [*TABLE_NAMES, "pg_class"])
def test_virtual_tables_reject_insert(db, table) -> None:
    with pytest.raises(SqlUnsupportedError) as caught:
        db.execute(f"INSERT INTO {table} (oid) VALUES (1)")
    assert caught.value.code == "SQL_UNSUPPORTED"


# -- NULL ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("where", "names"),
    [
        ("numeric_precision = 64", ["ts"]),
        ("numeric_precision <> 64", ["score"]),
        ("numeric_precision > 0", ["ts", "score"]),
        ("NOT numeric_precision = 64", ["score"]),
        ("numeric_precision = numeric_precision", ["ts", "score"]),
        ("numeric_precision = 64 OR TRUE", ["ts", "name", "score", "ok"]),
        ("NOT (numeric_precision = 64 AND FALSE)", ["ts", "name", "score", "ok"]),
        ("NOT (numeric_precision = 64 AND TRUE)", ["score"]),
        ("NOT (numeric_precision = 64 OR FALSE)", ["score"]),
    ],
)
def test_null_conditions_follow_three_valued_logic(db, where, names) -> None:
    sql = (
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_name = 'events' AND ({where})"
    )
    assert [name for (name,) in db.execute(sql)] == names


@pytest.mark.parametrize(
    ("order_by", "names"),
    [
        ("numeric_precision", ["score", "ts", "name", "ok"]),
        ("numeric_precision DESC", ["name", "ok", "ts", "score"]),
        ("numeric_precision, column_name DESC", ["score", "ts", "ok", "name"]),
    ],
)
def test_null_sorts_as_the_greatest_value(db, order_by, names) -> None:
    sql = (
        "SELECT column_name FROM information_schema.columns "
        f"WHERE table_name = 'events' ORDER BY {order_by}"
    )
    assert [name for (name,) in db.execute(sql)] == names


def test_rows_are_not_read_after_close(db) -> None:
    queries = ["SELECT oid FROM pg_class", "SELECT version()", "SHOW server_version"]
    results = [db.execute(sql) for sql in queries]
    db.close()
    for result in results:
        with pytest.raises(LockedError):
            next(result)


def test_unsupported_statements_carry_their_position(db) -> None:
    for sql in ("  SHOW nope", "  INSERT INTO pg_class (oid) VALUES (1)"):
        with pytest.raises(SqlUnsupportedError) as caught:
            db.execute(sql)
        assert caught.value.position == 2


# -- functions and settings ------------------------------------------------------------


def test_version_looks_like_postgres(db) -> None:
    result = db.execute("SELECT version()")
    assert result.columns == (("version", ColumnType.STR),)
    ((version,),) = result
    assert re.match(r"PostgreSQL \d+\.\d+ ", version)
    assert result.tag == "SELECT 1"


def test_functions(db) -> None:
    result = db.execute("SELECT current_schema(), current_database(), current_user")
    assert [name for name, _ in result.columns] == [
        "current_schema",
        "current_database",
        "current_user",
    ]
    assert list(result) == [("public", "pipedb", "pipedb")]


def test_every_function_the_parser_accepts_has_a_value() -> None:
    for name in (*CALLED_FUNCTIONS, *BARE_FUNCTIONS):
        assert Session().call(name)


def test_session_names_appear_everywhere(db) -> None:
    session = Session(database="mydb", user="ann")

    def rows(sql):
        return list(db.execute(sql, session=session))

    sql = "SELECT current_database(), current_catalog, current_user, session_user"
    assert rows(sql) == [("mydb", "mydb", "ann", "ann")]
    assert rows("SHOW session_authorization") == [("ann",)]
    assert rows("SELECT datname FROM pg_database") == [("mydb",)]
    for table in ("tables", "columns"):
        assert rows(
            f"SELECT table_name FROM information_schema.{table} WHERE table_name = 'users' "
            "AND table_catalog = current_database() AND table_catalog = 'mydb'"
        ) == [("users",)]
    assert set(rows("SELECT udt_catalog FROM information_schema.columns")) == {("mydb",)}


@pytest.mark.parametrize(
    ("sql", "name"),
    [
        ("SHOW server_version", "server_version"),
        ("SHOW datestyle", "DateStyle"),
        ('SHOW "DATESTYLE"', "DateStyle"),
        ("SHOW TIME ZONE", "TimeZone"),
        ("SHOW TRANSACTION ISOLATION LEVEL", "transaction_isolation"),
    ],
)
def test_show(db, sql, name) -> None:
    result = db.execute(sql)
    assert result.columns == ((name, ColumnType.STR),)
    assert list(result) == [(Settings.VALUES[name],)]
    assert result.tag == "SHOW"


def test_server_version_agrees_with_version(db) -> None:
    ((version,),) = db.execute("SELECT version()")
    ((setting,),) = db.execute("SHOW server_version")
    ((number,),) = db.execute("SHOW server_version_num")
    major, minor = map(int, setting.split()[0].split("."))
    assert version == f"PostgreSQL {setting}"
    assert int(number) == major * 10_000 + minor
