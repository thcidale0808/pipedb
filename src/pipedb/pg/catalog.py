"""Virtual tables, functions and settings that stand in for the Postgres system catalog.

Postgres clients read these to find out what they are connected to. The virtual tables are built
from the pipedb Catalog each time a Query reads them, and nothing is stored. They describe the
user Tables only, not themselves, and have the Postgres columns that make sense for pipedb. A
value that pipedb has no answer for is NULL, or the Postgres default.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass

from pipedb.core.types import ColumnType
from pipedb.errors import TableNotFoundError
from pipedb.pg.messages import BOOL_OID, FLOAT8_OID, INT8_OID, TEXT_OID, TYPE_OIDS, TYPE_SIZES

_INT, _FLOAT, _STR, _BOOL = ColumnType.INT, ColumnType.FLOAT, ColumnType.STR, ColumnType.BOOL

# The Postgres version whose catalog the virtual tables follow.
SERVER_VERSION = "16.0"
DATABASE_NAME = "pipedb"
USER_NAME = "pipedb"

PG_CATALOG = "pg_catalog"
INFORMATION_SCHEMA = "information_schema"
USER_SCHEMA = "public"

# The first three are the OIDs Postgres itself uses. Postgres gives user objects OIDs from 16384.
_PG_CATALOG_OID = 11
_USER_SCHEMA_OID = 2200
_DATABASE_OID = 5
_INFORMATION_SCHEMA_OID = 13000
_OWNER_OID = 10
_FIRST_USER_OID = 16384

# The value of each function the parser accepts; see ``ast.Function``.
FUNCTIONS = {
    "version": f"PostgreSQL {SERVER_VERSION} (pipedb)",
    "current_schema": USER_SCHEMA,
    "current_database": DATABASE_NAME,
    "current_catalog": DATABASE_NAME,
    "current_user": USER_NAME,
    "session_user": USER_NAME,
}

# Settings for SHOW, spelled as Postgres spells them. SET changes none of them.
SETTINGS = {
    "application_name": "",
    "client_encoding": "UTF8",
    "DateStyle": "ISO, MDY",
    "default_transaction_isolation": "read committed",
    "default_transaction_read_only": "off",
    "extra_float_digits": "1",
    "integer_datetimes": "on",
    "IntervalStyle": "postgres",
    "is_superuser": "on",
    "max_identifier_length": "63",
    "search_path": USER_SCHEMA,
    "server_encoding": "UTF8",
    "server_version": SERVER_VERSION,
    "server_version_num": "160000",
    "session_authorization": USER_NAME,
    "standard_conforming_strings": "on",
    "statement_timeout": "0",
    "TimeZone": "UTC",
    "transaction_isolation": "read committed",
    "transaction_read_only": "off",
}
_SETTING_NAMES = {name.lower(): name for name in SETTINGS}


def find_setting(name: str) -> tuple[str, str] | None:
    """Return a setting's Postgres spelling and value; ``name`` is case-insensitive."""
    spelling = _SETTING_NAMES.get(name.lower())
    return None if spelling is None else (spelling, SETTINGS[spelling])


@dataclass(frozen=True, slots=True)
class VirtualTable:
    """A read-only table computed from the Catalog records of the user Tables.

    ``build`` yields each row as a dict. A column that it leaves out is NULL.
    """

    schema: str
    name: str
    columns: tuple[tuple[str, ColumnType], ...]
    build: Callable[[list[dict]], Iterator[dict]]

    def rows(self, tables: list[dict], columns: tuple[str, ...]) -> tuple[tuple, ...]:
        """Return the values of ``columns`` in each row."""
        return tuple(tuple(map(row.get, columns)) for row in self.build(tables))


def find_table(schema: str | None, name: str) -> VirtualTable | None:
    """Return the virtual table that a name in SQL refers to, or None for a user Table.

    As in Postgres, an unqualified name means the ``pg_catalog`` table if there is one, so a
    user Table with the same name needs its ``public`` schema.
    """
    table = _TABLES.get((PG_CATALOG if schema is None else schema, name))
    if table is None and schema not in (None, USER_SCHEMA):
        raise TableNotFoundError(f"Table '{schema}.{name}' does not exist")
    return table


@dataclass(frozen=True, slots=True)
class _PgType:
    """How Postgres describes a column type."""

    name: str
    sql_name: str
    category: str
    preferred: bool = False
    by_value: bool = True
    precision: int | None = None
    scale: int | None = None
    octet_length: int | None = None


_PG_TYPES = {
    BOOL_OID: _PgType("bool", "boolean", "B", preferred=True),
    INT8_OID: _PgType("int8", "bigint", "N", precision=64, scale=0),
    TEXT_OID: _PgType("text", "text", "S", preferred=True, by_value=False, octet_length=2**30),
    FLOAT8_OID: _PgType("float8", "double precision", "N", preferred=True, precision=53),
}


def _table_oid(table: dict) -> int:
    # The Operation that created the Table identifies it, also after a restart.
    return _FIRST_USER_OID + table["op_id"]


def _columns(table: dict) -> Iterator[tuple[int, str, int]]:
    """Yield the position from 1, name and type OID of each column."""
    for position, (name, type_name) in enumerate(table["columns"], 1):
        yield position, name, TYPE_OIDS[ColumnType(type_name)]


def _pg_namespace(tables: list[dict]) -> Iterator[dict]:
    for oid, name in (
        (_PG_CATALOG_OID, PG_CATALOG),
        (_USER_SCHEMA_OID, USER_SCHEMA),
        (_INFORMATION_SCHEMA_OID, INFORMATION_SCHEMA),
    ):
        yield {"oid": oid, "nspname": name, "nspowner": _OWNER_OID}


def _pg_database(tables: list[dict]) -> Iterator[dict]:
    yield {
        "oid": _DATABASE_OID,
        "datname": DATABASE_NAME,
        "datdba": _OWNER_OID,
        "encoding": 6,  # UTF8
        "datcollate": "C",
        "datctype": "C",
        "datistemplate": False,
        "datallowconn": True,
        "datconnlimit": -1,
    }


def _pg_class(tables: list[dict]) -> Iterator[dict]:
    for table in tables:
        yield {
            "oid": _table_oid(table),
            "relname": table["table"],
            "relnamespace": _USER_SCHEMA_OID,
            "reltype": 0,
            "relowner": _OWNER_OID,
            "relam": 0,
            "reltablespace": 0,
            "relpages": 0,
            "reltuples": -1.0,  # not known, as for a Postgres table that was never analyzed
            "relhasindex": False,
            "relisshared": False,
            "relpersistence": "p",
            "relkind": "r",
            "relnatts": len(table["columns"]),
            "relchecks": 0,
            "relhasrules": False,
            "relhastriggers": False,
            "relhassubclass": False,
            "relrowsecurity": False,
            "relispartition": False,
        }


def _pg_attribute(tables: list[dict]) -> Iterator[dict]:
    for table in tables:
        for position, name, type_oid in _columns(table):
            yield {
                "attrelid": _table_oid(table),
                "attname": name,
                "atttypid": type_oid,
                "attlen": TYPE_SIZES[type_oid],
                "attnum": position,
                "attndims": 0,
                "atttypmod": -1,
                "attnotnull": True,
                "atthasdef": False,
                "attidentity": "",
                "attgenerated": "",
                "attisdropped": False,
                "attislocal": True,
                "attinhcount": 0,
                "attcollation": 0,
            }


def _pg_type(tables: list[dict]) -> Iterator[dict]:
    for oid, pg_type in _PG_TYPES.items():
        yield {
            "oid": oid,
            "typname": pg_type.name,
            "typnamespace": _PG_CATALOG_OID,
            "typowner": _OWNER_OID,
            "typlen": TYPE_SIZES[oid],
            "typbyval": pg_type.by_value,
            "typtype": "b",
            "typcategory": pg_type.category,
            "typispreferred": pg_type.preferred,
            "typisdefined": True,
            "typdelim": ",",
            "typrelid": 0,
            "typelem": 0,
            "typarray": 0,
            "typnotnull": False,
            "typbasetype": 0,
            "typtypmod": -1,
            "typndims": 0,
            "typcollation": 0,
        }


def _information_schema_tables(tables: list[dict]) -> Iterator[dict]:
    for table in tables:
        yield {
            "table_catalog": DATABASE_NAME,
            "table_schema": USER_SCHEMA,
            "table_name": table["table"],
            "table_type": "BASE TABLE",
            "is_insertable_into": "YES",
            "is_typed": "NO",
        }


def _information_schema_columns(tables: list[dict]) -> Iterator[dict]:
    for table in tables:
        for position, name, type_oid in _columns(table):
            pg_type = _PG_TYPES[type_oid]
            yield {
                "table_catalog": DATABASE_NAME,
                "table_schema": USER_SCHEMA,
                "table_name": table["table"],
                "column_name": name,
                "ordinal_position": position,
                "is_nullable": "NO",
                "data_type": pg_type.sql_name,
                "character_octet_length": pg_type.octet_length,
                "numeric_precision": pg_type.precision,
                "numeric_precision_radix": None if pg_type.precision is None else 2,
                "numeric_scale": pg_type.scale,
                "udt_catalog": DATABASE_NAME,
                "udt_schema": PG_CATALOG,
                "udt_name": pg_type.name,
                "is_identity": "NO",
                "is_generated": "NEVER",
                "is_updatable": "YES",
            }


_TABLES = {
    (table.schema, table.name): table
    for table in (
        VirtualTable(
            PG_CATALOG,
            "pg_namespace",
            (("oid", _INT), ("nspname", _STR), ("nspowner", _INT), ("nspacl", _STR)),
            _pg_namespace,
        ),
        VirtualTable(
            PG_CATALOG,
            "pg_database",
            (
                ("oid", _INT),
                ("datname", _STR),
                ("datdba", _INT),
                ("encoding", _INT),
                ("datcollate", _STR),
                ("datctype", _STR),
                ("datistemplate", _BOOL),
                ("datallowconn", _BOOL),
                ("datconnlimit", _INT),
                ("datacl", _STR),
            ),
            _pg_database,
        ),
        VirtualTable(
            PG_CATALOG,
            "pg_class",
            (
                ("oid", _INT),
                ("relname", _STR),
                ("relnamespace", _INT),
                ("reltype", _INT),
                ("relowner", _INT),
                ("relam", _INT),
                ("reltablespace", _INT),
                ("relpages", _INT),
                ("reltuples", _FLOAT),
                ("relhasindex", _BOOL),
                ("relisshared", _BOOL),
                ("relpersistence", _STR),
                ("relkind", _STR),
                ("relnatts", _INT),
                ("relchecks", _INT),
                ("relhasrules", _BOOL),
                ("relhastriggers", _BOOL),
                ("relhassubclass", _BOOL),
                ("relrowsecurity", _BOOL),
                ("relispartition", _BOOL),
                ("relacl", _STR),
                ("reloptions", _STR),
            ),
            _pg_class,
        ),
        VirtualTable(
            PG_CATALOG,
            "pg_attribute",
            (
                ("attrelid", _INT),
                ("attname", _STR),
                ("atttypid", _INT),
                ("attlen", _INT),
                ("attnum", _INT),
                ("attndims", _INT),
                ("atttypmod", _INT),
                ("attnotnull", _BOOL),
                ("atthasdef", _BOOL),
                ("attidentity", _STR),
                ("attgenerated", _STR),
                ("attisdropped", _BOOL),
                ("attislocal", _BOOL),
                ("attinhcount", _INT),
                ("attcollation", _INT),
                ("attacl", _STR),
            ),
            _pg_attribute,
        ),
        VirtualTable(
            PG_CATALOG,
            "pg_type",
            (
                ("oid", _INT),
                ("typname", _STR),
                ("typnamespace", _INT),
                ("typowner", _INT),
                ("typlen", _INT),
                ("typbyval", _BOOL),
                ("typtype", _STR),
                ("typcategory", _STR),
                ("typispreferred", _BOOL),
                ("typisdefined", _BOOL),
                ("typdelim", _STR),
                ("typrelid", _INT),
                ("typelem", _INT),
                ("typarray", _INT),
                ("typnotnull", _BOOL),
                ("typbasetype", _INT),
                ("typtypmod", _INT),
                ("typndims", _INT),
                ("typcollation", _INT),
                ("typdefault", _STR),
                ("typacl", _STR),
            ),
            _pg_type,
        ),
        VirtualTable(
            INFORMATION_SCHEMA,
            "tables",
            (
                ("table_catalog", _STR),
                ("table_schema", _STR),
                ("table_name", _STR),
                ("table_type", _STR),
                ("self_referencing_column_name", _STR),
                ("reference_generation", _STR),
                ("user_defined_type_catalog", _STR),
                ("user_defined_type_schema", _STR),
                ("user_defined_type_name", _STR),
                ("is_insertable_into", _STR),
                ("is_typed", _STR),
                ("commit_action", _STR),
            ),
            _information_schema_tables,
        ),
        VirtualTable(
            INFORMATION_SCHEMA,
            "columns",
            (
                ("table_catalog", _STR),
                ("table_schema", _STR),
                ("table_name", _STR),
                ("column_name", _STR),
                ("ordinal_position", _INT),
                ("column_default", _STR),
                ("is_nullable", _STR),
                ("data_type", _STR),
                ("character_maximum_length", _INT),
                ("character_octet_length", _INT),
                ("numeric_precision", _INT),
                ("numeric_precision_radix", _INT),
                ("numeric_scale", _INT),
                ("datetime_precision", _INT),
                ("udt_catalog", _STR),
                ("udt_schema", _STR),
                ("udt_name", _STR),
                ("is_identity", _STR),
                ("is_generated", _STR),
                ("is_updatable", _STR),
            ),
            _information_schema_columns,
        ),
    )
}
