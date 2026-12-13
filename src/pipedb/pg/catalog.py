"""Virtual tables, functions and settings that stand in for the Postgres system catalog.

Postgres clients read these to find out what they are connected to. The virtual tables are built
from the pipedb Catalog each time a Query reads them, and nothing is stored. They describe the
user Tables only, not themselves, and have the Postgres columns that make sense for pipedb. A
value that pipedb has no answer for is NULL, or the Postgres default.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterator
from dataclasses import dataclass
from typing import ClassVar

from pipedb.core.types import ColumnType
from pipedb.errors import SqlUnsupportedError, TableNotFoundError
from pipedb.pg.messages import BOOL_OID, FLOAT8_OID, INT8_OID, TEXT_OID, TYPE_OIDS, TYPE_SIZES

_INT, _FLOAT, _STR, _BOOL = ColumnType.INT, ColumnType.FLOAT, ColumnType.STR, ColumnType.BOOL

# Clients read the leading number to decide which Postgres features they can use, and the virtual
# tables follow that version's catalog.
SERVER_VERSION = "16.0 (pipedb)"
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


@dataclass(frozen=True, slots=True)
class Session:
    """The names a client connected with, which the catalog must repeat back to it.

    A data directory holds one Database and has no users, so any names are right. They matter
    because clients filter the catalog by them.
    """

    database: str = DATABASE_NAME
    user: str = USER_NAME

    def call(self, function: str) -> str:
        """Return the value of a function the parser accepts; see ``ast.Function``."""
        match function:
            case "version":
                return f"PostgreSQL {SERVER_VERSION}"
            case "current_schema":
                return USER_SCHEMA
            case "current_database" | "current_catalog":
                return self.database
            case "current_user" | "session_user":
                return self.user
        raise ValueError(f"Unknown function {function!r}")


DEFAULT_SESSION = Session()


class Settings:
    """The settings that SHOW knows, spelled as Postgres spells them. SET changes none of them."""

    VALUES = {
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
    _SPELLINGS = {name.lower(): name for name in VALUES}

    @classmethod
    def find(cls, name: str, session: Session) -> tuple[str, str] | None:
        """Return a setting's Postgres spelling and value; ``name`` is case-insensitive."""
        spelling = cls._SPELLINGS.get(name.lower())
        if spelling is None:
            return None
        if spelling == "session_authorization":
            return spelling, session.user
        return spelling, cls.VALUES[spelling]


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


class _UserTable:
    """A user Table as Postgres describes it, from its Catalog record."""

    def __init__(self, record: dict) -> None:
        self.name: str = record["table"]
        # The Operation that created the Table identifies it, also after a restart.
        self.oid: int = _FIRST_USER_OID + record["op_id"]
        # The position from 1, name and type OID of each column.
        self.columns = [
            (position, name, TYPE_OIDS[ColumnType(type_name)])
            for position, (name, type_name) in enumerate(record["columns"], 1)
        ]


class VirtualTable(ABC):
    """A read-only table computed from the Catalog records of the user Tables."""

    schema: ClassVar[str]
    name: ClassVar[str]
    columns: ClassVar[tuple[tuple[str, ColumnType], ...]]

    @staticmethod
    def find(schema: str | None, name: str) -> VirtualTable | None:
        """Return the virtual table that a name in SQL refers to, or None for a user Table.

        As in Postgres, an unqualified name means the ``pg_catalog`` table if there is one, so a
        user Table with the same name needs its ``public`` schema.
        """
        table = VIRTUAL_TABLES.get((PG_CATALOG if schema is None else schema, name))
        if table is None and schema not in (None, USER_SCHEMA):
            raise TableNotFoundError(f"Table '{schema}.{name}' does not exist")
        return table

    @classmethod
    def reject_write(cls, statement: str, schema: str | None, name: str, position: int) -> None:
        """Raise if ``statement``, at ``position`` in the SQL, names a virtual table.

        This includes creating a user Table under an unqualified name that would then mean the
        virtual table everywhere else.
        """
        if cls.find(schema, name) is None:
            return
        message = f"{statement} is not supported for the virtual table {name!r}"
        if schema is None:
            message += f"; a Table with that name needs its schema, as in {USER_SCHEMA}.{name}"
        raise SqlUnsupportedError(message, position=position)

    def rows(
        self, records: list[dict], columns: tuple[str, ...], session: Session
    ) -> tuple[tuple, ...]:
        """Return the values of ``columns`` in each row, given the user Tables' records."""
        tables = [_UserTable(record) for record in records]
        return tuple(tuple(map(row.get, columns)) for row in self._build(tables, session))

    @abstractmethod
    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        """Yield each row as a dict. A column that it leaves out is NULL."""


class PgNamespace(VirtualTable):
    schema = PG_CATALOG
    name = "pg_namespace"
    columns = (
        ("oid", _INT),
        ("nspname", _STR),
        ("nspowner", _INT),
        ("nspacl", _STR),
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        for oid, name in (
            (_PG_CATALOG_OID, PG_CATALOG),
            (_USER_SCHEMA_OID, USER_SCHEMA),
            (_INFORMATION_SCHEMA_OID, INFORMATION_SCHEMA),
        ):
            yield {"oid": oid, "nspname": name, "nspowner": _OWNER_OID}


class PgDatabase(VirtualTable):
    schema = PG_CATALOG
    name = "pg_database"
    columns = (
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
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        yield {
            "oid": _DATABASE_OID,
            "datname": session.database,
            "datdba": _OWNER_OID,
            "encoding": 6,  # UTF8
            "datcollate": "C",
            "datctype": "C",
            "datistemplate": False,
            "datallowconn": True,
            "datconnlimit": -1,
        }


class PgClass(VirtualTable):
    schema = PG_CATALOG
    name = "pg_class"
    columns = (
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
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        for table in tables:
            yield {
                "oid": table.oid,
                "relname": table.name,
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
                "relnatts": len(table.columns),
                "relchecks": 0,
                "relhasrules": False,
                "relhastriggers": False,
                "relhassubclass": False,
                "relrowsecurity": False,
                "relispartition": False,
            }


class PgAttribute(VirtualTable):
    schema = PG_CATALOG
    name = "pg_attribute"
    columns = (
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
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        for table in tables:
            for position, name, type_oid in table.columns:
                yield {
                    "attrelid": table.oid,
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


class PgType(VirtualTable):
    schema = PG_CATALOG
    name = "pg_type"
    columns = (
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
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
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


class InformationSchemaTables(VirtualTable):
    schema = INFORMATION_SCHEMA
    name = "tables"
    columns = (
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
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        for table in tables:
            yield {
                "table_catalog": session.database,
                "table_schema": USER_SCHEMA,
                "table_name": table.name,
                "table_type": "BASE TABLE",
                "is_insertable_into": "YES",
                "is_typed": "NO",
            }


class InformationSchemaColumns(VirtualTable):
    schema = INFORMATION_SCHEMA
    name = "columns"
    columns = (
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
    )

    def _build(self, tables: list[_UserTable], session: Session) -> Iterator[dict]:
        for table in tables:
            for position, name, type_oid in table.columns:
                pg_type = _PG_TYPES[type_oid]
                yield {
                    "table_catalog": session.database,
                    "table_schema": USER_SCHEMA,
                    "table_name": table.name,
                    "column_name": name,
                    "ordinal_position": position,
                    "is_nullable": "NO",
                    "data_type": pg_type.sql_name,
                    "character_octet_length": pg_type.octet_length,
                    "numeric_precision": pg_type.precision,
                    "numeric_precision_radix": None if pg_type.precision is None else 2,
                    "numeric_scale": pg_type.scale,
                    "udt_catalog": session.database,
                    "udt_schema": PG_CATALOG,
                    "udt_name": pg_type.name,
                    "is_identity": "NO",
                    "is_generated": "NEVER",
                    "is_updatable": "YES",
                }


VIRTUAL_TABLES: dict[tuple[str, str], VirtualTable] = {
    (table.schema, table.name): table
    for table in (
        PgNamespace(),
        PgDatabase(),
        PgClass(),
        PgAttribute(),
        PgType(),
        InformationSchemaTables(),
        InformationSchemaColumns(),
    )
}
