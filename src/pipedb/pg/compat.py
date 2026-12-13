"""Answers for the queries DBeaver sends that the SQL engine cannot run.

DBeaver joins Postgres catalog tables to fill its navigator. pipedb has no joins, so each of those
queries that matters has a ``Rule``: a pattern that recognises its text, and the rows to answer
with, built from the virtual tables. The queries come from DBeaver 25.2.0 and its stock driver,
pgjdbc 42.7.2.

A catalog query that has no Rule, and that the engine cannot run, returns no rows. DBeaver then
shows that kind of object as empty, where an error would stop it from loading the Table at all.
"""

from __future__ import annotations

import logging
import re
import sys
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from itertools import islice

from pipedb.core.interface import Database
from pipedb.core.types import ColumnType, validate
from pipedb.errors import (
    ParameterCountError,
    SchemaError,
    SqlSyntaxError,
    SqlUnsupportedError,
    TableNotFoundError,
)
from pipedb.pg.catalog import (
    DEFAULT_SESSION,
    INFORMATION_SCHEMA,
    OWNER_OID,
    PG_CATALOG,
    USER_SCHEMA,
    VIRTUAL_TABLES,
    Session,
    Settings,
    VirtualTable,
)
from pipedb.sql.executor import Description, Result
from pipedb.sql.lexer import read_param, skip_block_comment

_INT, _STR, _BOOL = ColumnType.INT, ColumnType.STR, ColumnType.BOOL

_Columns = tuple[tuple[str, ColumnType], ...]

_log = logging.getLogger(__name__)


def execute(
    db: Database, sql: str, params: Sequence[object] = (), session: Session = DEFAULT_SESSION
) -> Result:
    """Run ``sql`` like ``Database.execute``, but also answer the queries described above."""
    rule = find_rule(sql)
    if rule is not None:
        if len(params) != len(rule.params):
            raise ParameterCountError(
                f"Statement takes {len(rule.params)} parameters, got {len(params)}"
            )
        values = map(validate, params, rule.params)
        names = [name for name, _ in rule.columns]
        rows = [tuple(map(row.get, names)) for row in rule.rows(_Catalog(db, session), *values)]
        return Result(None, rule.columns, rows)
    grid_sql, offset = _rewrite_grid_query(sql)
    try:
        result = db.execute(grid_sql, params=params, session=session)
    except _UNANSWERED as error:
        unknown = _UnknownQuery(db, sql)
        if not unknown.reads_catalog():
            raise
        columns = unknown.describe().columns
        _log.warning("No answer for a catalog query, returning no rows (%s): %s", error, sql)
        return Result(None, columns)
    if offset:
        # islice rejects a start above sys.maxsize, which no row count can reach.
        return Result(None, result.columns, islice(result, min(offset, sys.maxsize), None))
    return result


def describe(db: Database, sql: str) -> Description:
    """Describe ``sql`` like ``Database.describe``, for the same statements as ``execute``."""
    rule = find_rule(sql)
    if rule is not None:
        return Description(rule.params, rule.columns)
    try:
        return db.describe(_rewrite_grid_query(sql)[0])
    except _UNANSWERED:
        unknown = _UnknownQuery(db, sql)
        if not unknown.reads_catalog():
            raise
        return unknown.describe()


# How the engine rejects a catalog query: its syntax, its table or its columns.
_UNANSWERED = (SqlSyntaxError, SqlUnsupportedError, TableNotFoundError, SchemaError)


class _UnknownQuery:
    """SQL that the engine rejected, which may be a catalog query to answer with no rows."""

    COLUMNS: _Columns = (("?column?", _STR),)

    _NAME = r'(?:[a-z_][\w$]*|"(?:[^"]|"")+")'
    _ITEM = rf"(?:only\s+)?(?:({_NAME})\s*\.\s*)?({_NAME})(?:\s+(?:as\s+)?{_NAME})?"
    _FROM_ITEM = re.compile(_ITEM, re.IGNORECASE)
    # What follows FROM or JOIN: tables separated by commas, unless it is a subquery. The
    # lookahead lets the next match start at a JOIN inside this one.
    _FROM = re.compile(
        rf"\b(?:from|join)\b(?=[\s(]*(?!select\b)({_ITEM}(?:\s*,\s*{_ITEM})*))", re.IGNORECASE
    )
    _SELECT = re.compile(r"\s*(?:select|with)\b", re.IGNORECASE)
    _CATALOG_NAME = re.compile(
        r'\b(?:(?:pg_catalog|information_schema)"?\s*\.|pg_\w+\s*\()', re.IGNORECASE
    )
    _PARAM = re.compile(r"""(?P<quoted>"(?:[^"]|"")*")|(?<![\w$])\$(?=[0-9])""")

    def __init__(self, db: Database, sql: str) -> None:
        self._db = db
        self._text = _blank_literals(sql)

    def reads_catalog(self) -> bool:
        """True for a SELECT on catalog tables or functions that reads no user Table."""
        if not self._SELECT.match(self._text):
            return False
        tables = list(self._tables())
        if not tables:
            return self._CATALOG_NAME.search(self._text) is not None
        user_tables = {name for (name,) in self._db.execute("SELECT relname FROM pg_class")}
        catalog = False
        for schema, name in tables:
            if schema in (PG_CATALOG, INFORMATION_SCHEMA):
                catalog = True
            elif schema is None and (PG_CATALOG, name) in VIRTUAL_TABLES:
                catalog = True
            elif schema in (None, USER_SCHEMA) and name in user_tables:
                return False
            elif schema is None and name.startswith("pg_"):
                catalog = True
        return catalog

    def describe(self) -> Description:
        """Raise ``SqlSyntaxError`` for a parameter number that the engine would refuse too."""
        numbers = [
            read_param(self._text, match.start())[0]
            for match in self._PARAM.finditer(self._text)
            if match["quoted"] is None
        ]
        return Description((_STR,) * max(numbers, default=0), self.COLUMNS)

    def _tables(self) -> Iterator[tuple[str | None, str]]:
        """Yield the schema and name of each table after a FROM or JOIN."""
        for names in self._FROM.finditer(self._text):
            for schema, name in self._FROM_ITEM.findall(names[1]):
                yield self._fold(schema) or None, self._fold(name)

    @staticmethod
    def _fold(name: str) -> str:
        return name[1:-1].replace('""', '"') if name.startswith('"') else name.lower()


_QUOTED_OR_COMMENT = re.compile(r"""'(?:[^']|'')*+'|"(?:[^"]|"")*+"|--[^\r\n]*|/\*""")


def _blank_literals(sql: str) -> str:
    """Replace the text of strings and comments by spaces, keeping every other position."""
    parts = []
    end = 0
    while (match := _QUOTED_OR_COMMENT.search(sql, end)) is not None:
        start = match.start()
        parts.append(sql[end:start])
        end = match.end()
        if match[0] == "/*":
            end = skip_block_comment(sql, start)
        if match[0][0] == '"':
            parts.append(match[0])
        elif match[0][0] == "'":
            parts.append(f"'{' ' * (end - start - 2)}'")
        else:
            parts.append(" " * (end - start))
    return "".join(parts) + sql[end:]


# The data grid reads a Table as "SELECT e.* FROM public.events e", and pages with OFFSET.
_GRID_QUERY = re.compile(
    r"(?P<select>\s*SELECT\s+)(?P<alias>[a-z_]\w*)\.\*"
    r'(?P<table>\s+FROM\s+(?:(?:\w+|"(?:[^"]|"")+")\.)?(?:\w+|"(?:[^"]|"")+")\s+)'
    r"(?P=alias)(?P<rest>(?:\s.*)?)",
    re.DOTALL | re.IGNORECASE,
)
# Longer numbers are left for the engine to refuse.
_GRID_PAGE = re.compile(r"\bLIMIT\s+([0-9]{1,19})\s+OFFSET\s+([0-9]{1,19})\s*;?\s*$", re.IGNORECASE)


def _rewrite_grid_query(sql: str) -> tuple[str, int]:
    """Return a grid query in the engine's own SQL, and how many of its first rows to skip.

    Every removed character becomes a space, so that error positions stay right.
    """
    match = _GRID_QUERY.fullmatch(sql)
    if match is None:
        return sql, 0
    alias = match["alias"]
    blank = " " * len(alias)
    rest = _blank_literals(sql)[match.start("rest") :]
    offset = 0
    page = _GRID_PAGE.search(rest)
    end = len(rest) if page is None else page.start()
    # Quoted names come first in the pattern, so an alias inside one is left alone.
    reference = re.compile(rf"""("(?:[^"]|"")*")|(?<![\w.]){alias}\.""", re.IGNORECASE)
    kept = list(match["rest"][:end])
    for found in reference.finditer(rest, 0, end):
        if found[1] is None:
            kept[found.start() : found.end()] = blank + " "
    if page is not None:
        offset = int(page[2])
        kept.append(f"LIMIT {int(page[1]) + offset}")
    return f"{match['select']}{blank} *{match['table']}{blank}{''.join(kept)}", offset


@dataclass(frozen=True, slots=True)
class Rule:
    """The answer to one query, recognised by its normalised text.

    ``query`` is that text as ``_normalise`` returns it, with ``...`` for any text that has no
    WHERE. The conditions are spelled out, so that a query with others is not given wrong rows.
    ``rows`` gets the catalog and the parameters' values, and returns each row as a dict. A column
    that a row leaves out is NULL.
    """

    name: str
    query: str
    params: tuple[ColumnType, ...]
    columns: _Columns
    rows: Callable[..., Iterable[dict]]


def _normalise(sql: str) -> str:
    return " ".join(sql.split()).rstrip("; ").lower()


def find_rule(sql: str) -> Rule | None:
    """Return the Rule that answers ``sql``, if there is one."""
    text = _normalise(sql)
    return next((rule for pattern, rule in _PATTERNS if pattern.fullmatch(text)), None)


@dataclass(frozen=True, slots=True)
class _Catalog:
    """The virtual tables and settings as one client connection sees them."""

    db: Database
    session: Session

    def read(self, sql: str, *params: object) -> list[dict]:
        """Return the rows of one query that the engine can run."""
        result = self.db.execute(sql, params, self.session)
        names = [name for name, _ in result.columns]
        return [dict(zip(names, row, strict=True)) for row in result]

    def settings(self, name: str | None = None) -> Iterator[dict]:
        """Return the setting called ``name``, or all of them."""
        for known in Settings.VALUES if name is None else [name]:
            setting = Settings.find(known, self.session)
            if setting is not None:
                yield {"name": setting[0], "setting": setting[1]}

    def roles(self) -> Iterator[dict]:
        yield {
            "oid": OWNER_OID,
            "rolname": self.session.user,
            "rolsuper": True,
            "rolinherit": True,
            "rolcreaterole": True,
            "rolcreatedb": True,
            "rolcanlogin": True,
            "rolreplication": False,
            "rolbypassrls": True,
            "rolconnlimit": -1,
        }


def _query(sql: str) -> Callable[..., list[dict]]:
    """Return a Rule's ``rows`` that come from one query the engine can run."""
    return lambda catalog, *params: catalog.read(sql, *params)


def _catalog_columns(name: str) -> _Columns:
    return VirtualTable.find(PG_CATALOG, name).columns


def _columns_of(tables_where: str) -> Callable[..., Iterator[dict]]:
    """Return the columns of the Tables that match a condition, with the name of their Table."""

    def rows(catalog: _Catalog, *params: object) -> Iterator[dict]:
        tables = catalog.read(f"SELECT oid, relname FROM pg_class WHERE {tables_where}", *params)
        names = {table["oid"]: table["relname"] for table in tables}
        for column in catalog.read("SELECT * FROM pg_attribute ORDER BY attnum"):
            if column["attrelid"] in names:
                yield {"relname": names[column["attrelid"]], **column}

    return rows


_OID = ("oid", _INT)
_DESCRIPTION = ("description", _STR)

_DATABASE_COLUMNS = (_OID, *_catalog_columns("pg_database"))
_SETTING_COLUMNS = (("name", _STR), ("setting", _STR), ("unit", _STR), ("short_desc", _STR))
_TYPE_COLUMNS = (
    _OID,
    *_catalog_columns("pg_type"),
    ("relkind", _STR),
    ("base_type_name", _STR),
    _DESCRIPTION,
)
_TABLE_COLUMNS = (
    _OID,
    *_catalog_columns("pg_class"),
    _DESCRIPTION,
    ("partition_expr", _STR),
    ("partition_key", _STR),
)
_COLUMN_COLUMNS = (
    ("relname", _STR),
    *_catalog_columns("pg_attribute"),
    ("def_value", _STR),
    _DESCRIPTION,
    ("objid", _INT),
)

_TYPES_QUERY = "select t.oid,t.*,c.relkind,format_type(...) as base_type_name, d.description from "
_TYPES_QUERY += "pg_catalog.pg_type t left outer join ... where t.typname is not null and "
_TYPES_QUERY += "(c.relkind is null or c.relkind = 'c') and "
_TYPES_QUERY += "(et.typcategory is null or et.typcategory <> 'c')"
_TABLES_QUERY = "select c.oid,c.*,d.description... from pg_catalog.pg_class c left outer join ... "
_TABLES_QUERY += "where c.relnamespace=$1 and c.relkind not in ('i','i','c')"
_COLUMNS_QUERY = "select c.relname,a.*,... from pg_catalog.pg_attribute a inner join ... "
_COLUMNS_QUERY += "where not a.attisdropped and c.relkind not in ('i','i','c')"
_SCHEMAS_QUERY = "select n.oid,n.*,d.description from pg_catalog.pg_namespace n left outer join ..."

# The first Rule that matches wins, so a query with an extra condition comes before the shorter one.
RULES = (
    Rule(
        "database",
        "select db.oid,db.* from pg_catalog.pg_database db where datname=$1",
        (_STR,),
        _DATABASE_COLUMNS,
        _query("SELECT * FROM pg_database WHERE datname = $1"),
    ),
    Rule(
        "databases",
        "select db.oid,db.* from pg_catalog.pg_database db where 1 = 1 and datallowconn"
        " and not datistemplate or db.datname =$1 order by db.datname",
        (_STR,),
        _DATABASE_COLUMNS,
        lambda catalog, name: catalog.read("SELECT * FROM pg_database"),
    ),
    Rule(
        "schema",
        f"{_SCHEMAS_QUERY} where nspname=$1 order by nspname",
        (_STR,),
        (_OID, *_catalog_columns("pg_namespace"), _DESCRIPTION),
        _query("SELECT * FROM pg_namespace WHERE nspname = $1"),
    ),
    Rule(
        "schemas",
        f"{_SCHEMAS_QUERY}::regclass order by nspname",
        (),
        (_OID, *_catalog_columns("pg_namespace"), _DESCRIPTION),
        _query("SELECT * FROM pg_namespace ORDER BY nspname"),
    ),
    Rule(
        "setting",
        "select * from pg_catalog.pg_settings where name=$1",
        (_STR,),
        _SETTING_COLUMNS,
        _Catalog.settings,
    ),
    Rule(
        "settings",
        "select * from pg_catalog.pg_settings",
        (),
        _SETTING_COLUMNS,
        _Catalog.settings,
    ),
    Rule(
        # The driver fails unless it gets a row. DBeaver adds these to the keywords it knows.
        "keywords",
        "select string_agg(word, ',') from pg_catalog.pg_get_keywords()"
        " where word <> all ('{...}'::text[])",
        (),
        (("string_agg", _STR),),
        lambda catalog: [{"string_agg": ""}],
    ),
    Rule(
        "roles",
        "select a.oid,a.*,pd.description from pg_catalog.pg_roles a left join"
        " pg_catalog.pg_shdescription pd on a.oid = pd.objoid order by a.rolname",
        (),
        (
            _OID,
            _OID,
            ("rolname", _STR),
            ("rolsuper", _BOOL),
            ("rolinherit", _BOOL),
            ("rolcreaterole", _BOOL),
            ("rolcreatedb", _BOOL),
            ("rolcanlogin", _BOOL),
            ("rolreplication", _BOOL),
            ("rolbypassrls", _BOOL),
            ("rolconnlimit", _INT),
            ("rolpassword", _STR),
            ("rolvaliduntil", _STR),
            _DESCRIPTION,
        ),
        _Catalog.roles,
    ),
    Rule(
        "types of a schema",
        f"{_TYPES_QUERY} and t.typnamespace=$1",
        (_INT,),
        _TYPE_COLUMNS,
        _query("SELECT * FROM pg_type WHERE typnamespace = $1"),
    ),
    Rule("types", _TYPES_QUERY, (), _TYPE_COLUMNS, _query("SELECT * FROM pg_type")),
    Rule(
        "type by oid",
        "select t.oid,t.*,c.relkind,format_type(...) as base_type_name from pg_catalog.pg_type t"
        " left outer join ... where t.oid=$1",
        (_INT,),
        _TYPE_COLUMNS,
        _query("SELECT * FROM pg_type WHERE oid = $1"),
    ),
    Rule(
        "type by name",
        "select t.oid,t.*,format_type(...) as base_type_name from pg_catalog.pg_type t"
        " left outer join ... where t.typname=$1",
        (_STR,),
        _TYPE_COLUMNS,
        _query("SELECT * FROM pg_type WHERE typname = $1"),
    ),
    Rule(
        "table",
        f"{_TABLES_QUERY} and relname=$2",
        (_INT, _STR),
        _TABLE_COLUMNS,
        _query("SELECT * FROM pg_class WHERE relnamespace = $1 AND relname = $2"),
    ),
    Rule(
        "tables",
        _TABLES_QUERY,
        (_INT,),
        _TABLE_COLUMNS,
        _query("SELECT * FROM pg_class WHERE relnamespace = $1"),
    ),
    Rule(
        "columns of a table",
        f"{_COLUMNS_QUERY} and c.oid=$1 order by a.attnum",
        (_INT,),
        _COLUMN_COLUMNS,
        _columns_of("oid = $1"),
    ),
    Rule(
        "columns of a schema",
        f"{_COLUMNS_QUERY} and c.relnamespace=$1 order by a.attnum",
        (_INT,),
        _COLUMN_COLUMNS,
        _columns_of("relnamespace = $1"),
    ),
)


_PATTERNS = [
    (re.compile("(?:(?! where ).)*".join(map(re.escape, rule.query.split("...")))), rule)
    for rule in RULES
]
