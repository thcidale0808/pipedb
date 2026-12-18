"""Answers for the queries DBeaver and psql send that the SQL engine cannot run.

DBeaver joins Postgres catalog tables to fill its navigator, and psql does so for commands such as
``\\d``. pipedb has no joins, so each of those queries that matters has a ``Rule``: a pattern that
recognises its text, and the rows to answer with, built from the virtual tables. The queries come
from DBeaver 25.2.0 and its stock driver, pgjdbc 42.7.2, and from psql 18.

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
    ValidationError,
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
    found = _match_rule(sql)
    if found is not None:
        rule, captures = found
        if len(params) != len(rule.params):
            raise ParameterCountError(
                f"Statement takes {len(rule.params)} parameters, got {len(params)}"
            )
        values = map(validate, params, rule.params)
        names = [name for name, _ in rule.columns]
        dicts = rule.rows(_Catalog(db, session), *values, **captures)
        rows = [tuple(map(row.get, names)) for row in dicts]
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
    psql writes values into the SQL instead of using parameters, so ``query`` can also have the
    placeholders in ``_PLACEHOLDERS``.

    ``rows`` gets the catalog, the parameters' values, and what the placeholders matched as keyword
    arguments. It returns each row as a dict. A column that a row leaves out is NULL.
    """

    name: str
    query: str
    params: tuple[ColumnType, ...]
    columns: _Columns
    rows: Callable[..., Iterable[dict]]


_SELECT = re.compile(r"\s*select\b", re.IGNORECASE)
_STRING_OR_SPACE = re.compile(r"""('(?:[^']|'')*+')|\s+|[^\s']+""")


def _normalise(sql: str) -> str:
    """Return ``sql`` in lowercase and on one line, except for the text of its strings."""

    def replace(match: re.Match) -> str:
        return match[1] or (" " if match[0].isspace() else match[0].lower())

    return _STRING_OR_SPACE.sub(replace, sql).strip().rstrip("; ")


def find_rule(sql: str) -> Rule | None:
    """Return the Rule that answers ``sql``, if there is one."""
    found = _match_rule(sql)
    return None if found is None else found[0]


def _match_rule(sql: str) -> tuple[Rule, dict[str, str | None]] | None:
    """Return the Rule that answers ``sql`` and what its placeholders matched."""
    if _SELECT.match(sql) is None:  # a long INSERT would take a while to normalise
        return None
    text = _normalise(sql)
    for pattern, rule in _PATTERNS:
        match = pattern.fullmatch(text)
        if match is not None:
            return rule, match.groupdict()
    return None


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


class _Psql:
    """The rows of the Rules for psql, whose commands take a pattern such as ``ev*``.

    psql turns a pattern into a regular expression, always written as ``^(...)$``.
    """

    @classmethod
    def databases(cls, catalog: _Catalog, name: str | None, schema: None) -> Iterator[dict]:
        for database in catalog.read("SELECT * FROM pg_database"):
            if cls._matches(name, database["datname"]):
                yield {
                    "Name": database["datname"],
                    "Owner": catalog.session.user,
                    "Encoding": "UTF8",
                    "Locale Provider": "libc",
                    "Collate": database["datcollate"],
                    "Ctype": database["datctype"],
                }

    @classmethod
    def schemas(cls, catalog: _Catalog, user_only: str | None, name: str | None) -> Iterator[dict]:
        for schema in catalog.read("SELECT nspname FROM pg_namespace ORDER BY nspname"):
            found = schema["nspname"]
            if (user_only is None or found == USER_SCHEMA) and cls._matches(name, found):
                yield {"Name": found, "Owner": catalog.session.user}

    @classmethod
    def roles(cls, catalog: _Catalog, name: str | None) -> Iterator[dict]:
        for role in catalog.roles():
            if cls._matches(name, role["rolname"]):
                yield role

    @classmethod
    def relations(
        cls, catalog: _Catalog, kinds: str, name: str | None, schema: str | None
    ) -> Iterator[dict]:
        """Yield the Tables for a list of relations, if ``kinds`` includes ordinary tables."""
        if "'r'" not in kinds:
            return
        for table in cls.find(catalog, name, schema):
            yield {
                "Schema": table["nspname"],
                "Name": table["relname"],
                "Type": "table",
                "Owner": catalog.session.user,
                "Persistence": "permanent",
            }

    @classmethod
    def find(cls, catalog: _Catalog, name: str | None, schema: str | None) -> Iterator[dict]:
        if cls._matches(schema, USER_SCHEMA):
            for table in catalog.read("SELECT oid, relname FROM pg_class ORDER BY relname"):
                if cls._matches(name, table["relname"]):
                    yield {"nspname": USER_SCHEMA, **table}

    @staticmethod
    def table(catalog: _Catalog, oid: str) -> Iterator[dict]:
        for table in catalog.read("SELECT * FROM pg_class WHERE oid = $1", int(oid)):
            yield {
                "relforcerowsecurity": False,
                "relhasoids": False,
                "?column?": "",
                "reloftype": "",
                "relreplident": "d",
                **table,
            }

    @staticmethod
    def columns(catalog: _Catalog, oid: str) -> Iterator[dict]:
        sql = "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = $1"
        for table in catalog.read("SELECT relname FROM pg_class WHERE oid = $1", int(oid)):
            types = {
                column["column_name"]: column["data_type"]
                for column in catalog.read(sql, table["relname"])
            }
            for column in catalog.read(
                "SELECT * FROM pg_attribute WHERE attrelid = $1 ORDER BY attnum", int(oid)
            ):
                yield {
                    **column,
                    "format_type": types[column["attname"]],
                    "attcollation": None,
                    # As in Postgres: plain for a type of fixed size, and extended for text.
                    "attstorage": "p" if column["attlen"] > 0 else "x",
                    "attcompression": "",
                }

    @staticmethod
    def _matches(literal: str | None, value: str) -> bool:
        """Match ``value`` against the SQL string that holds a pattern, if there is one."""
        if literal is None:
            return True
        regex = literal[literal.index("'") + 1 : -1].replace("''", "'")
        if literal.startswith("e"):
            regex = regex.replace("\\\\", "\\")
        regex = regex.removeprefix("^(").removesuffix(")$")
        # Python reads a bracket expression such as [[:alpha:]] as something else.
        if re.search(r"\[[:.=]", regex):
            raise ValidationError(f"Pattern {regex!r} has a character class that is not supported")
        try:
            return re.fullmatch(regex, value) is not None
        except (re.error, OverflowError) as error:
            raise ValidationError(f"Pattern {regex!r} is not valid: {error}") from error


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
_TYPES_QUERY += "(et.typcategory is null or et.typcategory <> 'C')"
_TABLES_QUERY = "select c.oid,c.*,d.description... from pg_catalog.pg_class c left outer join ... "
_TABLES_QUERY += "where c.relnamespace=$1 and c.relkind not in ('i','I','c')"
_COLUMNS_QUERY = "select c.relname,a.*,... from pg_catalog.pg_attribute a inner join ... "
_COLUMNS_QUERY += "where not a.attisdropped and c.relkind not in ('i','I','c')"
_SCHEMAS_QUERY = "select n.oid,n.*,d.description from pg_catalog.pg_namespace n left outer join ..."

_PSQL_DATABASE_COLUMNS = tuple(
    (name, _STR)
    for name in (
        "Name",
        "Owner",
        "Encoding",
        "Locale Provider",
        "Collate",
        "Ctype",
        "Locale",
        "ICU Rules",
        "Access privileges",
    )
)
_PSQL_RELATION_COLUMNS = tuple((name, _STR) for name in ("Schema", "Name", "Type", "Owner"))
# psql reads the next two by position, so they have every column it asks for, in its order.
_PSQL_TABLE_COLUMNS = (
    ("relchecks", _INT),
    ("relkind", _STR),
    ("relhasindex", _BOOL),
    ("relhasrules", _BOOL),
    ("relhastriggers", _BOOL),
    ("relrowsecurity", _BOOL),
    ("relforcerowsecurity", _BOOL),
    ("relhasoids", _BOOL),
    ("relispartition", _BOOL),
    ("?column?", _STR),
    ("reltablespace", _INT),
    ("reloftype", _STR),
    ("relpersistence", _STR),
    ("relreplident", _STR),
    ("amname", _STR),
)
_PSQL_COLUMN_COLUMNS = (
    ("attname", _STR),
    ("format_type", _STR),
    ("pg_get_expr", _STR),
    ("attnotnull", _BOOL),
    ("attcollation", _STR),
    ("attidentity", _STR),
    ("attgenerated", _STR),
)

_PSQL_SCHEMA_COLUMNS = (("Name", _STR), ("Owner", _STR))
# psql reads a role's by position.
_PSQL_ROLE_COLUMNS = (
    ("rolname", _STR),
    ("rolsuper", _BOOL),
    ("rolinherit", _BOOL),
    ("rolcreaterole", _BOOL),
    ("rolcreatedb", _BOOL),
    ("rolcanlogin", _BOOL),
    ("rolconnlimit", _INT),
    ("rolvaliduntil", _STR),
)
_PSQL_ROLE_RIGHTS = (("rolreplication", _BOOL), ("rolbypassrls", _BOOL))

_PSQL_SCHEMAS_QUERY = (
    'select n.nspname as "name", pg_catalog.pg_get_userbyid(n.nspowner) as "owner"'
)
_PSQL_SCHEMAS_FROM = " from pg_catalog.pg_namespace n{schemas} order by 1"
_PSQL_ROLES_QUERY = (
    "select r.rolname, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, r.rolcanlogin,"
    " r.rolconnlimit, r.rolvaliduntil"
)
_PSQL_ROLES_FROM = (
    " , r.rolreplication , r.rolbypassrls from pg_catalog.pg_roles r{roles} order by 1"
)
_PSQL_RELATIONS_QUERY = (
    'select n.nspname as "schema", c.relname as "name", ... as "type",'
    ' pg_catalog.pg_get_userbyid(c.relowner) as "owner"'
)
_PSQL_RELATIONS_FROM = (
    "... from pg_catalog.pg_class c left join ... where c.relkind in ({kinds}){filters}"
    " order by 1,2"
)
_PSQL_COLUMNS_QUERY = (
    "select a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),"
    " (select pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) from pg_catalog.pg_attrdef d"
    " where d.adrelid = a.attrelid and d.adnum = a.attnum and a.atthasdef), a.attnotnull,"
    " (select c.collname from pg_catalog.pg_collation c, pg_catalog.pg_type t"
    " where c.oid = a.attcollation and t.oid = a.atttypid and a.attcollation <> t.typcollation)"
    " as attcollation, a.attidentity, a.attgenerated"
)
_PSQL_COLUMNS_FROM = (
    " from pg_catalog.pg_attribute a where a.attrelid = {oid} and a.attnum > 0"
    " and not a.attisdropped order by a.attnum"
)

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
    Rule(
        "psql \\l+",
        'select d.datname as "name", ... as "access privileges", ... as "size",'
        ' t.spcname as "tablespace", ... as "description" from pg_catalog.pg_database d'
        " join pg_catalog.pg_tablespace t on d.dattablespace = t.oid{filters} order by 1",
        (),
        (*_PSQL_DATABASE_COLUMNS, ("Size", _STR), ("Tablespace", _STR), ("Description", _STR)),
        _Psql.databases,
    ),
    Rule(
        "psql \\l",
        'select d.datname as "name", ... as "access privileges"'
        " from pg_catalog.pg_database d{filters} order by 1",
        (),
        _PSQL_DATABASE_COLUMNS,
        _Psql.databases,
    ),
    Rule(
        "psql \\dn+",
        f'{_PSQL_SCHEMAS_QUERY}, ... as "access privileges", ... as "description"'
        f"{_PSQL_SCHEMAS_FROM}",
        (),
        (*_PSQL_SCHEMA_COLUMNS, ("Access privileges", _STR), ("Description", _STR)),
        _Psql.schemas,
    ),
    Rule(
        "psql \\dn",
        f"{_PSQL_SCHEMAS_QUERY}{_PSQL_SCHEMAS_FROM}",
        (),
        _PSQL_SCHEMA_COLUMNS,
        _Psql.schemas,
    ),
    Rule(
        "psql \\du+",
        f"{_PSQL_ROLES_QUERY} , pg_catalog.shobj_description(r.oid, 'pg_authid') as description"
        f"{_PSQL_ROLES_FROM}",
        (),
        (*_PSQL_ROLE_COLUMNS, _DESCRIPTION, *_PSQL_ROLE_RIGHTS),
        _Psql.roles,
    ),
    Rule(
        "psql \\du",
        f"{_PSQL_ROLES_QUERY}{_PSQL_ROLES_FROM}",
        (),
        (*_PSQL_ROLE_COLUMNS, *_PSQL_ROLE_RIGHTS),
        _Psql.roles,
    ),
    Rule(  # also \d+ without a name
        "psql \\dt+",
        f'{_PSQL_RELATIONS_QUERY}, ... as "persistence"{_PSQL_RELATIONS_FROM}',
        (),
        (
            *_PSQL_RELATION_COLUMNS,
            ("Persistence", _STR),
            ("Access method", _STR),
            ("Size", _STR),
            ("Description", _STR),
        ),
        _Psql.relations,
    ),
    Rule(  # also \d without a name
        "psql \\dt",
        f"{_PSQL_RELATIONS_QUERY}{_PSQL_RELATIONS_FROM}",
        (),
        _PSQL_RELATION_COLUMNS,
        _Psql.relations,
    ),
    # \d with a name sends the next three: it finds the Tables, then describes each by its OID.
    Rule(
        "psql \\d: find",
        "select c.oid, n.nspname, c.relname from pg_catalog.pg_class c left join"
        " pg_catalog.pg_namespace n on n.oid = c.relnamespace{filters} order by 2, 3",
        (),
        (_OID, ("nspname", _STR), ("relname", _STR)),
        _Psql.find,
    ),
    Rule(
        "psql \\d: table",
        "select c.relchecks, c.relkind, c.relhasindex, c.relhasrules, c.relhastriggers,"
        " c.relrowsecurity, c.relforcerowsecurity, false as relhasoids, c.relispartition, ...,"
        " c.reltablespace, case when c.reloftype = 0 then '' else"
        " c.reloftype::pg_catalog.regtype::pg_catalog.text end, c.relpersistence,"
        " c.relreplident, am.amname from pg_catalog.pg_class c left join ... where c.oid = {oid}",
        (),
        _PSQL_TABLE_COLUMNS,
        _Psql.table,
    ),
    Rule(
        "psql \\d: columns",
        f"{_PSQL_COLUMNS_QUERY}{_PSQL_COLUMNS_FROM}",
        (),
        _PSQL_COLUMN_COLUMNS,
        _Psql.columns,
    ),
    Rule(
        "psql \\d+: columns",
        f"{_PSQL_COLUMNS_QUERY}, a.attstorage, a.attcompression as attcompression, case when"
        " a.attstattarget=-1 then null else a.attstattarget end as attstattarget,"
        f" pg_catalog.col_description(a.attrelid, a.attnum){_PSQL_COLUMNS_FROM}",
        (),
        (
            *_PSQL_COLUMN_COLUMNS,
            ("attstorage", _STR),
            ("attcompression", _STR),
            ("attstattarget", _INT),
            ("col_description", _STR),
        ),
        _Psql.columns,
    ),
)


_STRING = r"e?'(?:[^']|'')*+'"
_MATCHES = r"operator\(pg_catalog\.~\)"
_COLLATE = r"collate pg_catalog\.default"
_PLACEHOLDERS = {
    "...": "(?:(?! where ).)*",
    "{oid}": "'(?P<oid>[0-9]{1,10})'",
    "{kinds}": "(?P<kinds>'[a-zA-Z]?'(?:,'[a-zA-Z]?')*)",
    # The conditions psql adds for a pattern, or for none. Those that only exclude the Postgres
    # catalog or hidden tables are always true of the user Tables.
    "{filters}": (
        r"(?: (?:where|and) n\.nspname <> 'pg_catalog' and n\.nspname !~ '\^pg_toast'"
        r" and n\.nspname <> 'information_schema')?"
        rf"(?: (?:where|and) (?:c\.relname|d\.datname) {_MATCHES} (?P<name>{_STRING}) {_COLLATE})?"
        r"(?: (?:where|and) (?:pg_catalog\.pg_table_is_visible\(c\.oid\)"
        rf"|n\.nspname {_MATCHES} (?P<schema>{_STRING}) {_COLLATE}))?"
    ),
    # Without a pattern, \dn leaves out the system schemas, and \du the pg_ roles, which the
    # user never is.
    "{schemas}": (
        r"(?: where (?:(?P<user_only>n\.nspname !~ '\^pg_'"
        r" and n\.nspname <> 'information_schema')"
        rf"|n\.nspname {_MATCHES} (?P<name>{_STRING}) {_COLLATE}))?"
    ),
    "{roles}": (
        r"(?: where (?:r\.rolname !~ '\^pg_'"
        rf"|r\.rolname {_MATCHES} (?P<name>{_STRING}) {_COLLATE}))?"
    ),
}
_PLACEHOLDER = re.compile(f"({'|'.join(map(re.escape, _PLACEHOLDERS))})")


def _compile(query: str) -> re.Pattern:
    parts = _PLACEHOLDER.split(query)
    return re.compile("".join(_PLACEHOLDERS.get(part, re.escape(part)) for part in parts))


_PATTERNS = [(_compile(rule.query), rule) for rule in RULES]
