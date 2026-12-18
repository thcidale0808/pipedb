"""The queries here are the exact text DBeaver 25.2.0 sends with pgjdbc 42.7.2.

Those marked "connect" were logged from DBeaver as it connected. It sends the others as one browses,
and their text comes from its source code for that version. Those of psql are in ``psql_queries``.
"""

import logging

import pytest

import pipedb
from pipedb.core.types import ColumnType
from pipedb.errors import (
    PipeDBError,
    SqlSyntaxError,
    SqlUnsupportedError,
    TableNotFoundError,
    ValidationError,
)
from pipedb.pg import compat
from pipedb.pg.catalog import Session

from . import psql_queries as psql

PUBLIC = 2200
PG_CATALOG = 11

NAMESPACES = (
    "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n\n"
    "LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0"
    " AND d.classoid='pg_namespace'::regclass\n"
)
TYPES = (
    "SELECT t.oid,t.*,c.relkind,format_type(nullif(t.typbasetype, 0), t.typtypmod)"
    " as base_type_name, d.description\n"
    "FROM pg_catalog.pg_type t\n"
    "LEFT OUTER JOIN pg_catalog.pg_type et ON et.oid=t.typelem \n"
    "LEFT OUTER JOIN pg_catalog.pg_class c ON c.oid=t.typrelid\n"
    "LEFT OUTER JOIN pg_catalog.pg_description d ON t.oid=d.objoid\n"
    "WHERE t.typname IS NOT NULL\n"
    "AND (c.relkind IS NULL OR c.relkind = 'c')"
    " AND (et.typcategory IS NULL OR et.typcategory <> 'C')"
)
TYPE_JOINS = (
    " FROM pg_catalog.pg_type t\n"
    "LEFT OUTER JOIN pg_class c ON c.oid=t.typrelid\n"
    "LEFT OUTER JOIN pg_catalog.pg_description d ON t.oid=d.objoid\n"
)
TABLES = (
    "SELECT c.oid,c.*,d.description,pg_catalog.pg_get_expr(c.relpartbound, c.oid) as"
    " partition_expr,  pg_catalog.pg_get_partkeydef(c.oid) as partition_key \n"
    "FROM pg_catalog.pg_class c\n"
    "LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=c.oid AND d.objsubid=0"
    " AND d.classoid='pg_class'::regclass\n"
    "WHERE c.relnamespace=$1 AND c.relkind not in ('i','I','c')"
)
COLUMNS = (
    "SELECT c.relname,a.*,pg_catalog.pg_get_expr(ad.adbin, ad.adrelid, true) as def_value,"
    "dsc.description,dep.objid\n"
    "FROM pg_catalog.pg_attribute a\n"
    "INNER JOIN pg_catalog.pg_class c ON (a.attrelid=c.oid)\n"
    "LEFT OUTER JOIN pg_catalog.pg_attrdef ad ON (a.attrelid=ad.adrelid AND a.attnum = ad.adnum)\n"
    "LEFT OUTER JOIN pg_catalog.pg_description dsc"
    " ON (c.oid=dsc.objoid AND a.attnum = dsc.objsubid)\n"
    "LEFT OUTER JOIN pg_depend dep on dep.refobjid = a.attrelid AND dep.deptype = 'i'"
    " and dep.refobjsubid = a.attnum and dep.classid = dep.refclassid\n"
    "WHERE NOT a.attisdropped AND c.relkind not in ('i','I','c')"
)

# Each Rule's name, a query it answers, the parameters, the columns to check and their rows.
CASES = [
    (  # connect
        "database",
        "SELECT db.oid,db.* FROM pg_catalog.pg_database db WHERE datname=$1",
        ("pipedb",),
        ("oid", "datname", "datallowconn"),
        [(5, "pipedb", True)],
    ),
    (  # with "Show all databases" on
        "databases",
        "SELECT db.oid,db.* FROM pg_catalog.pg_database db WHERE 1 = 1 AND datallowconn"
        " AND NOT datistemplate OR db.datname =$1\nORDER BY db.datname",
        ("postgres",),
        ("datname",),
        [("pipedb",)],
    ),
    (
        "schema",
        NAMESPACES + " WHERE nspname=$1 ORDER BY nspname",
        ("public",),
        ("oid", "nspname", "description"),
        [(PUBLIC, "public", None)],
    ),
    (  # connect
        "schemas",
        NAMESPACES + " ORDER BY nspname",
        (),
        ("nspname",),
        [("information_schema",), ("pg_catalog",), ("public",)],
    ),
    (  # connect
        "setting",
        "select * from pg_catalog.pg_settings where name=$1",
        ("standard_conforming_strings",),
        ("name", "setting"),
        [("standard_conforming_strings", "on")],
    ),
    (
        "settings",
        "select * from pg_catalog.pg_settings",
        (),
        ("name", "setting"),
        [(name, value) for name, value in compat.Settings.VALUES.items()],
    ),
    (  # connect; the driver's list has some 400 more words
        "keywords",
        "select string_agg(word, ',') from pg_catalog.pg_get_keywords()"
        " where word <> ALL ('{a,abs,absolute,year,zone}'::text[])",
        (),
        ("string_agg",),
        [("",)],
    ),
    (
        "roles",
        "SELECT a.oid,a.*,pd.description FROM pg_catalog.pg_roles a \n"
        "left join pg_catalog.pg_shdescription pd on a.oid = pd.objoid\nORDER BY a.rolname",
        (),
        ("oid", "rolname", "rolsuper", "rolvaliduntil"),
        [(10, "pipedb", True, None)],
    ),
    (  # connect
        "types",
        TYPES,
        (),
        ("oid", "typname", "typnamespace", "relkind"),
        [
            (16, "bool", PG_CATALOG, None),
            (20, "int8", PG_CATALOG, None),
            (25, "text", PG_CATALOG, None),
            (701, "float8", PG_CATALOG, None),
        ],
    ),
    (
        "types of a schema",
        TYPES + "\nAND t.typnamespace=$1 ",
        (PUBLIC,),
        ("oid",),
        [],
    ),
    (
        "type by oid",
        "SELECT t.oid,t.*,c.relkind,format_type(nullif(t.typbasetype, 0), t.typtypmod)"
        f" as base_type_name{TYPE_JOINS}WHERE t.oid=$1 ",
        (20,),
        ("typname",),
        [("int8",)],
    ),
    (
        "type by name",
        "SELECT t.oid,t.*,format_type(nullif(t.typbasetype, 0), t.typtypmod)"
        f" as base_type_name{TYPE_JOINS}WHERE t.typname=$1 ",
        ("text",),
        ("oid",),
        [(25,)],
    ),
    (
        "tables",
        TABLES,
        (PUBLIC,),
        ("relname", "relkind", "relnatts", "description", "partition_key"),
        [("events", "r", 2, None, None), ("users", "r", 1, None, None)],
    ),
    (
        "table",
        TABLES + " AND relname=$2",
        (PUBLIC, "users"),
        ("relname",),
        [("users",)],
    ),
    (
        "columns of a schema",
        COLUMNS + " AND c.relnamespace=$1\nORDER BY a.attnum",
        (PUBLIC,),
        ("relname", "attname", "attnum", "atttypid", "def_value"),
        [
            ("events", "ts", 1, 20, None),
            ("users", "email", 1, 25, None),
            ("events", "score", 2, 701, None),
        ],
    ),
    (
        r"psql \l",
        psql.DATABASES.format(filters=""),
        (),
        ("Name", "Owner", "Encoding", "Locale Provider", "Collate", "Ctype", "Locale"),
        [("pipedb", "pipedb", "UTF8", "libc", "C", "C", None)],
    ),
    (
        r"psql \l+",
        psql.DATABASES_VERBOSE.format(filters=""),
        (),
        ("Name", "Owner", "Size", "Tablespace", "Description"),
        [("pipedb", "pipedb", None, None, None)],
    ),
    (
        r"psql \dn",
        psql.SCHEMAS.format(filters=psql.NO_SCHEMA_PATTERN),
        (),
        ("Name", "Owner"),
        [("public", "pipedb")],
    ),
    (
        r"psql \dn+",
        psql.SCHEMAS_VERBOSE.format(filters=psql.NO_SCHEMA_PATTERN),
        (),
        ("Name", "Owner", "Access privileges", "Description"),
        [("public", "pipedb", None, None)],
    ),
    (
        r"psql \du",
        psql.ROLES.format(filters=psql.NO_ROLE_PATTERN),
        (),
        ("rolname", "rolsuper", "rolconnlimit", "rolvaliduntil", "rolbypassrls"),
        [("pipedb", True, -1, None, True)],
    ),
    (
        r"psql \du+",
        psql.ROLES_VERBOSE.format(filters=psql.NO_ROLE_PATTERN),
        (),
        ("rolname", "description", "rolreplication"),
        [("pipedb", None, False)],
    ),
    (
        r"psql \dt",
        psql.RELATIONS.format(kinds="'r','p',''", filters=psql.NO_PATTERN),
        (),
        ("Schema", "Name", "Type", "Owner"),
        [("public", "events", "table", "pipedb"), ("public", "users", "table", "pipedb")],
    ),
    (
        r"psql \dt+",
        psql.RELATIONS_VERBOSE.format(kinds="'r','p',''", filters=psql.NO_PATTERN),
        (),
        ("Name", "Persistence", "Access method", "Size", "Description"),
        [("events", "permanent", None, None, None), ("users", "permanent", None, None, None)],
    ),
    (
        r"psql \d: find",
        psql.FIND.format(filters=psql.named("'^(events)$'")),
        (),
        ("oid", "nspname", "relname"),
        [(16385, "public", "events")],
    ),
    (
        r"psql \d: table",
        psql.TABLE,
        (),
        ("relchecks", "relkind", "relhasindex", "relpersistence", "relreplident", "amname"),
        [(0, "r", False, "p", "d", None)],
    ),
    (
        r"psql \d: columns",
        psql.COLUMNS,
        (),
        ("attname", "format_type", "pg_get_expr", "attnotnull", "attcollation", "attidentity"),
        [
            ("ts", "bigint", None, True, None, ""),
            ("score", "double precision", None, True, None, ""),
        ],
    ),
    (
        r"psql \d+: columns",
        psql.COLUMNS_VERBOSE,
        (),
        ("attname", "attstorage", "attcompression", "attstattarget", "col_description"),
        [("ts", "p", "", None, None), ("score", "p", "", None, None)],
    ),
]


@pytest.fixture
def db(data_dir):
    with pipedb.open(data_dir) as db:
        db.create_table("events", [("ts", "int"), ("score", "float")], ["ts"])
        db.create_table("users", [("email", "str")], ["email"])
        db.insert_from_statement("events", ["ts", "score"], [(n, n / 2) for n in range(5)])
        yield db


def select(result, names):
    """Return the values of some columns; as in JDBC, the first one with a name counts."""
    positions = [[name for name, _ in result.columns].index(name) for name in names]
    return [tuple(row[position] for position in positions) for row in result]


@pytest.mark.parametrize(
    ("rule", "sql", "params", "names", "rows"), CASES, ids=[case[0] for case in CASES]
)
def test_rule(db, rule, sql, params, names, rows):
    assert compat.find_rule(sql).name == rule

    description = compat.describe(db, sql)
    result = compat.execute(db, sql, params)

    assert description.columns == result.columns
    assert len(description.param_types) == len(params)
    assert select(result, names) == rows
    assert result.tag == f"SELECT {len(rows)}"


def test_columns_of_a_table(db):
    sql = COLUMNS + " AND c.oid=$1\nORDER BY a.attnum"
    [(oid,)] = db.execute("SELECT oid FROM pg_class WHERE relname = 'events'")

    assert compat.find_rule(sql).name == "columns of a table"
    assert compat.describe(db, sql).param_types == (ColumnType.INT,)
    assert select(compat.execute(db, sql, (oid,)), ("relname", "attname")) == [
        ("events", "ts"),
        ("events", "score"),
    ]


def test_every_rule_is_tested():
    assert {rule.name for rule in compat.RULES} == {case[0] for case in CASES} | {
        "columns of a table"
    }


def relation_names(db, sql):
    return [name for (name,) in select(compat.execute(db, sql), ("Name",))]


@pytest.mark.parametrize(
    ("literal", "names"),
    [
        ("'^(ev.*)$'", ["events"]),  # \dt ev*
        ("'^(events)$'", ["events"]),
        ("'^(Events)$'", ["Events"]),  # \dt "Events"
        ("'^(events|users)$'", ["events", "users"]),
        ("'^(event)$'", []),
        ("E'^(ev\\\\.*)$'", []),  # \dt "ev."*
        ("E'^(\\\\w+s)$'", ["Events", "events", "users"]),
        ("'^(it''s  where)$'", []),
    ],
)
def test_psql_pattern(db, literal, names):
    db.create_table("Events", [("ts", "int")], ["ts"])
    sql = psql.RELATIONS.format(
        kinds="'r','p','t','s',''", filters=psql.named(literal).replace("WHERE", "  AND", 1)
    )
    assert relation_names(db, sql) == names


@pytest.mark.parametrize(("schema", "found"), [("public", True), ("pub.*", True), ("nope", False)])
def test_psql_pattern_with_a_schema(db, schema, found):
    sql = psql.FIND.format(filters=psql.in_schema("'^(users)$'", f"'^({schema})$'"))
    assert len(list(compat.execute(db, sql))) == found


@pytest.mark.parametrize(
    "filters",
    [
        "",  # \d *.*
        "WHERE pg_catalog.pg_table_is_visible(c.oid)\n",  # \d *
        "WHERE n.nspname OPERATOR(pg_catalog.~) '^(public)$' COLLATE pg_catalog.default\n",
    ],
)
def test_psql_pattern_for_every_table(db, filters):
    sql = psql.FIND.format(filters=filters)
    assert select(compat.execute(db, sql), ("relname",)) == [("events",), ("users",)]


def test_psql_pattern_for_databases(db):
    where = "WHERE d.datname OPERATOR(pg_catalog.~) '^({})$' COLLATE pg_catalog.default\n"
    for name, names in (("pipe.*", ["pipedb"]), ("nope", [])):
        assert relation_names(db, psql.DATABASES.format(filters=where.format(name))) == names


@pytest.mark.parametrize(
    ("filters", "schemas"),
    [
        (psql.matching("n.nspname", "'^(pub.*)$'"), ["public"]),
        (psql.matching("n.nspname", "'^(information_schema)$'"), ["information_schema"]),
        (psql.matching("n.nspname", "'^(nope)$'"), []),
        ("", ["information_schema", "pg_catalog", "public"]),  # \dnS
    ],
)
def test_psql_pattern_for_schemas(db, filters, schemas):
    sql = psql.SCHEMAS.format(filters=filters)
    assert select(compat.execute(db, sql), ("Name",)) == [(name,) for name in schemas]


@pytest.mark.parametrize(
    ("filters", "roles"),
    [
        (psql.matching("r.rolname", "'^(a.*)$'"), ["ada"]),
        (psql.matching("r.rolname", "'^(nope)$'"), []),
        ("", ["ada"]),  # \duS
    ],
)
def test_psql_roles_are_the_connected_user(db, filters, roles):
    sql = psql.ROLES.format(filters=filters)
    result = compat.execute(db, sql, session=Session(user="ada"))
    assert select(result, ("rolname",)) == [(name,) for name in roles]


def test_psql_publications_of_a_schema_have_no_rows(db):
    assert list(compat.execute(db, psql.PUBLICATIONS_OF_SCHEMA)) == []


@pytest.mark.parametrize("regex", ["a(", "[[:alpha:]].*", "a{99999999999}"])
def test_psql_pattern_that_python_cannot_match(db, regex):
    with pytest.raises(ValidationError, match="Pattern"):
        compat.execute(db, psql.FIND.format(filters=psql.named(f"'^({regex})$'")))


def test_psql_list_without_tables(db):
    sql = psql.RELATIONS.format(kinds="'v','m',''", filters=psql.NO_PATTERN)
    assert relation_names(db, sql) == []


def test_psql_describes_text_columns_and_verbose_tables(db):
    sql = psql.COLUMNS_VERBOSE.replace("16385", "16386")
    names = ("attname", "format_type", "attstorage")
    assert select(compat.execute(db, sql), names) == [("email", "text", "x")]
    assert list(compat.execute(db, psql.TABLE_VERBOSE)) == list(compat.execute(db, psql.TABLE))
    assert list(compat.execute(db, psql.TABLE.replace("16385", "99999"))) == []


@pytest.mark.parametrize("sql", psql.DETAILS.values(), ids=psql.DETAILS)
def test_psql_details_have_no_rows(db, sql):
    assert list(compat.execute(db, sql)) == []


def test_rule_checks_the_number_of_parameters(db):
    with pytest.raises(ValueError, match="takes 1 parameters, got 0"):
        compat.execute(db, "select * from pg_catalog.pg_settings where name=$1")


def test_rule_checks_the_types_of_parameters(db):
    with pytest.raises(ValidationError):
        compat.execute(db, "select * from pg_catalog.pg_settings where name=$1", (1,))


@pytest.mark.parametrize(
    "sql",
    [
        TYPES + " AND t.oid = $1",
        TYPES + " AND t.typname = 'int8'",
        TYPES.replace("WHERE ", "WHERE t.typname = 'int8' AND "),
        TABLES.replace("('i','I','c')", "('i') AND c.relname not in ('users')"),
        TABLES.replace("WHERE ", "JOIN pg_index i ON true WHERE i.indisvalid AND "),
        COLUMNS + " AND a.attnum > 0 AND c.oid=$1 ORDER BY a.attnum",
        psql.FIND.format(filters="WHERE c.relkind = 'v'\n"),
        psql.COLUMNS.replace("a.attnum > 0", "a.attnum > 1"),
    ],
)
def test_query_with_other_conditions_has_no_rule(db, sql):
    assert compat.find_rule(sql) is None
    assert list(compat.execute(db, sql)) == []


def test_unknown_setting_has_no_row(db):
    sql = "select * from pg_catalog.pg_settings where name=$1"
    assert list(compat.execute(db, sql, ("nope",))) == []


@pytest.mark.parametrize(
    ("sql", "params"),
    [
        ("SELECT * FROM pg_catalog.pg_enum WHERE 1<>1 LIMIT 1", ()),  # connect
        ("SELECT * FROM pg_catalog.pg_enum", ()),  # connect
        ("SELECT DISTINCT connamespace FROM pg_catalog.pg_constraint WHERE confrelid=$1", (1,)),
        (
            "SELECT i.*,c.relnamespace FROM pg_catalog.pg_inherits i,pg_catalog.pg_class c "
            "WHERE i.inhrelid=$1 AND c.oid=i.inhparent ORDER BY i.inhseqno",
            (1,),
        ),
        (
            "select pg_catalog.pg_total_relation_size($1) as total_rel_size,"
            "pg_catalog.pg_relation_size($2) as rel_size",
            (1, 1),
        ),
        ("SELECT * FROM pg_default_acl WHERE defaclnamespace = $1", (PUBLIC,)),
        (
            "SELECT r.oid,r.*, pg_get_ruledef(r.oid) AS definition\nFROM pg_rewrite r\n"
            "WHERE r.ev_class=16385 AND r.rulename <> '_RETURN'::name",
            (),
        ),
        ("SELECT nope FROM pg_class", ()),
        ("SELECT pg_backend_pid()", ()),
        ('SELECT "$9" FROM ONLY "pg_catalog"."pg_class" AS c, pg_index WHERE x = $2', (1, 1)),
        ("SELECT x.oid FROM (SELECT oid, events FROM pg_index) x", ()),
        ("WITH x AS (SELECT * FROM pg_index) SELECT * FROM x", ()),
        ("SELECT 'it''s' /* from /* nested */ events */ FROM pg_index -- from events", ()),
    ],
)
def test_unknown_catalog_query_returns_no_rows_and_is_logged(db, caplog, sql, params):
    description = compat.describe(db, sql)
    assert len(description.param_types) == len(params)
    assert caplog.records == []

    with caplog.at_level(logging.WARNING):
        result = compat.execute(db, sql, params)

    assert list(result) == []
    assert result.columns == description.columns != ()
    [record] = caplog.records
    assert sql in record.getMessage()


@pytest.mark.parametrize(
    ("sql", "error"),
    [
        ("SELECT * FROM nope", TableNotFoundError),
        ("SELECT * FROM events JOIN users ON ts = email", SqlUnsupportedError),
        ("SELECT * FROM events WHERE ts ~ 'pg_catalog.pg_class'", SqlUnsupportedError),
        ("SELECT * FROM events WHERE -- from pg_class", SqlSyntaxError),
        ("INSERT INTO pg_catalog.pg_class (oid) VALUES (1)", PipeDBError),
        ("DROP TABLE pg_catalog.pg_class", SqlUnsupportedError),
        ("SELECT * FROM events WHERE ts = pg_backend_pid()", PipeDBError),
        ("SELECT * FROM nope WHERE ts = pg_backend_pid()", PipeDBError),
        ("SELECT * FROM pg_class c JOIN events e ON true", PipeDBError),
        ("SELECT * FROM pg_class c, public.events", PipeDBError),
        ("SELECT * FROM pg_class c CROSS JOIN (events)", PipeDBError),
        ('SELECT nope FROM "events", pg_class', PipeDBError),
        ("SELECT a FROM pg_enum WHERE x = $65536", SqlSyntaxError),
        ("SELECT a FROM pg_enum WHERE x = $5000000000", SqlSyntaxError),
        (f"SELECT a FROM pg_enum WHERE x = ${'9' * 5000}", SqlSyntaxError),
        ("SELECT a FROM pg_enum WHERE x = $0", SqlSyntaxError),
    ],
)
def test_other_failures_are_still_errors(db, sql, error):
    with pytest.raises(error):
        compat.execute(db, sql)
    if not sql.startswith("INSERT"):  # describe() does not check an INSERT's Table
        with pytest.raises(error):
            compat.describe(db, sql)


def test_user_table_with_a_catalog_like_name_keeps_its_errors(db):
    db.create_table("pg_mine", [("ts", "int")], ["ts"])
    db.create_table("pg_index", [("ts", "int")], ["ts"])
    for sql in (
        "SELECT nope FROM pg_mine",
        "SELECT * FROM PG_MINE WHERE ts IN (1)",
        "SELECT nope FROM public.pg_index",
        "SELECT m.* FROM pg_mine m WHERE m.nope = 1",
    ):
        with pytest.raises(PipeDBError):
            compat.execute(db, sql)
        with pytest.raises(PipeDBError):
            compat.describe(db, sql)


@pytest.mark.parametrize(
    ("sql", "rows"),
    [
        ("SELECT e.* FROM events e limit 2 offset 2", [(2, 1.0), (3, 1.5)]),
        ("SELECT e.* FROM events e LIMIT 2 OFFSET 2 ; ", [(2, 1.0), (3, 1.5)]),
        ("SELECT e.* FROM events e LIMIT 2 /* page */ OFFSET 2 -- e.", [(2, 1.0), (3, 1.5)]),
        ("SELECT e.* FROM events e -- LIMIT 2 OFFSET 2", [(n, n / 2) for n in range(5)]),
        ("SELECT e.* FROM events e /* LIMIT 2 OFFSET 2 */", [(n, n / 2) for n in range(5)]),
        ("SELECT e.* FROM events e -- don't\nWHERE e.ts = 1 -- isn't", [(1, 0.5)]),
        ("SELECT e.* FROM events e LIMIT 1 OFFSET 9223372036854775808", []),
        ("SELECT e.* FROM events e LIMIT 9223372036854775807 OFFSET 9223372036854775807", []),
        ("SELECT e.* FROM public.events e\nLIMIT 2", [(0, 0.0), (1, 0.5)]),
        ("SELECT e.* FROM public.events e\nLIMIT 2 OFFSET 2", [(2, 1.0), (3, 1.5)]),
        ("SELECT e.* FROM public.events e\nLIMIT 2 OFFSET 4", [(4, 2.0)]),
        (
            "SELECT e.* FROM public.events e\nWHERE e.ts > 2\nORDER BY e.score DESC\nLIMIT 200",
            [(4, 2.0), (3, 1.5)],
        ),
        ('SELECT e.* FROM public."events" e', [(n, n / 2) for n in range(5)]),
    ],
)
def test_data_grid_query(db, sql, rows):
    result = compat.execute(db, sql)

    assert result.columns == compat.describe(db, sql).columns
    assert list(result) == rows
    assert result.tag == f"SELECT {len(rows)}"


def test_data_grid_query_leaves_text_alone(db):
    db.insert_from_statement("users", ["email"], [("u.x",), ("  x",)])
    sql = "SELECT u.* FROM public.users u WHERE u.email = 'u.x'"
    assert list(compat.execute(db, sql)) == [("u.x",)]


def test_data_grid_error_position_is_in_the_original_query(db):
    sql = "SELECT e.* FROM public.events e WHERE e.ts ~ 1"
    with pytest.raises(SqlUnsupportedError) as caught:
        compat.execute(db, sql)
    assert caught.value.position == sql.index("~")
