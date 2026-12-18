//! Virtual tables, functions and settings that stand in for the Postgres system catalog,
//! mirroring `pipedb/pg/catalog.py`. The wire server also uses `Session` and `Settings`.

use crate::core::database::TableDef;
use crate::error::{Code, Error, Result};
use crate::pg::oids::{BOOL_OID, FLOAT8_OID, INT8_OID, TEXT_OID, type_oid, type_size};
use crate::sql::lexer::unsupported_error;
use crate::sql::pytext;
use crate::types::{ColumnType, Row, Value};

pub const SERVER_VERSION: &str = "16.0 (pipedb)";
pub const DATABASE_NAME: &str = "pipedb";
pub const USER_NAME: &str = "pipedb";

const PG_CATALOG: &str = "pg_catalog";
const INFORMATION_SCHEMA: &str = "information_schema";
const USER_SCHEMA: &str = "public";

// The first three are the OIDs Postgres itself uses. Postgres gives user objects OIDs from 16384.
const PG_CATALOG_OID: i64 = 11;
const USER_SCHEMA_OID: i64 = 2200;
const DATABASE_OID: i64 = 5;
const INFORMATION_SCHEMA_OID: i64 = 13000;
const OWNER_OID: i64 = 10;
const FIRST_USER_OID: i64 = 16384;

/// The names a client connected with, which the catalog must repeat back to it.
#[derive(Debug, Clone)]
pub struct Session {
    pub database: String,
    pub user: String,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            database: DATABASE_NAME.into(),
            user: USER_NAME.into(),
        }
    }
}

impl Session {
    /// The value of a function that the parser accepts.
    pub(crate) fn call(&self, function: &str) -> String {
        match function {
            "version" => format!("PostgreSQL {SERVER_VERSION}"),
            "current_schema" => USER_SCHEMA.into(),
            "current_database" | "current_catalog" => self.database.clone(),
            "current_user" | "session_user" => self.user.clone(),
            other => unreachable!("the parser accepts no function {other}"),
        }
    }
}

/// The settings that SHOW knows, spelled as Postgres spells them. SET changes none of them.
pub struct Settings;

impl Settings {
    const VALUES: &[(&str, &str)] = &[
        ("application_name", ""),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("default_transaction_isolation", "read committed"),
        ("default_transaction_read_only", "off"),
        ("extra_float_digits", "1"),
        ("integer_datetimes", "on"),
        ("IntervalStyle", "postgres"),
        ("is_superuser", "on"),
        ("max_identifier_length", "63"),
        ("search_path", USER_SCHEMA),
        ("server_encoding", "UTF8"),
        ("server_version", SERVER_VERSION),
        ("server_version_num", "160000"),
        ("session_authorization", USER_NAME),
        ("standard_conforming_strings", "on"),
        ("statement_timeout", "0"),
        ("TimeZone", "UTC"),
        ("transaction_isolation", "read committed"),
        ("transaction_read_only", "off"),
    ];

    /// Postgres spelling and value of a setting; `name` is case-insensitive.
    pub fn find(name: &str, session: &Session) -> Option<(&'static str, String)> {
        let name = name.to_lowercase();
        let (spelling, value) = Self::VALUES
            .iter()
            .find(|(spelling, _)| spelling.to_lowercase() == name)?;
        let value = match *spelling {
            "session_authorization" => session.user.clone(),
            _ => (*value).into(),
        };
        Some((spelling, value))
    }
}

/// How Postgres describes a column type.
struct PgType {
    oid: u32,
    column_type: ColumnType,
    name: &'static str,
    sql_name: &'static str,
    category: &'static str,
    preferred: bool,
    by_value: bool,
    precision: Option<i64>,
    scale: Option<i64>,
    octet_length: Option<i64>,
}

const PG_TYPES: [PgType; 4] = [
    PgType {
        oid: BOOL_OID,
        column_type: ColumnType::Bool,
        name: "bool",
        sql_name: "boolean",
        category: "B",
        preferred: true,
        by_value: true,
        precision: None,
        scale: None,
        octet_length: None,
    },
    PgType {
        oid: INT8_OID,
        column_type: ColumnType::Int,
        name: "int8",
        sql_name: "bigint",
        category: "N",
        preferred: false,
        by_value: true,
        precision: Some(64),
        scale: Some(0),
        octet_length: None,
    },
    PgType {
        oid: TEXT_OID,
        column_type: ColumnType::Str,
        name: "text",
        sql_name: "text",
        category: "S",
        preferred: true,
        by_value: false,
        precision: None,
        scale: None,
        octet_length: Some(1 << 30),
    },
    PgType {
        oid: FLOAT8_OID,
        column_type: ColumnType::Float,
        name: "float8",
        sql_name: "double precision",
        category: "N",
        preferred: true,
        by_value: true,
        precision: Some(53),
        scale: None,
        octet_length: None,
    },
];

/// One row, naming the columns it has a value for. A column that it leaves out is NULL.
type Fields = Vec<(&'static str, Value)>;

fn int(value: i64) -> Value {
    Value::Int(value)
}

fn text(value: &str) -> Value {
    Value::Str(value.into())
}

fn optional(value: Option<i64>) -> Value {
    value.map_or(Value::Null, Value::Int)
}

use Value::Bool as boolean;

/// The position of a user Table's OID. The Operation that created the Table identifies it, also
/// after a restart.
fn table_oid(table: &TableDef) -> i64 {
    FIRST_USER_OID + table.op_id as i64
}

/// A read-only table computed from the Catalog records of the user Tables.
pub(crate) struct VirtualTable {
    pub schema: &'static str,
    pub name: &'static str,
    pub columns: &'static [(&'static str, ColumnType)],
    build: fn(&[TableDef], &Session) -> Vec<Fields>,
}

use ColumnType::{Bool, Float, Int, Str};

static VIRTUAL_TABLES: [VirtualTable; 7] = [
    VirtualTable {
        schema: PG_CATALOG,
        name: "pg_namespace",
        columns: &[
            ("oid", Int),
            ("nspname", Str),
            ("nspowner", Int),
            ("nspacl", Str),
        ],
        build: pg_namespace,
    },
    VirtualTable {
        schema: PG_CATALOG,
        name: "pg_database",
        columns: &[
            ("oid", Int),
            ("datname", Str),
            ("datdba", Int),
            ("encoding", Int),
            ("datcollate", Str),
            ("datctype", Str),
            ("datistemplate", Bool),
            ("datallowconn", Bool),
            ("datconnlimit", Int),
            ("datacl", Str),
        ],
        build: pg_database,
    },
    VirtualTable {
        schema: PG_CATALOG,
        name: "pg_class",
        columns: &[
            ("oid", Int),
            ("relname", Str),
            ("relnamespace", Int),
            ("reltype", Int),
            ("relowner", Int),
            ("relam", Int),
            ("reltablespace", Int),
            ("relpages", Int),
            ("reltuples", Float),
            ("relhasindex", Bool),
            ("relisshared", Bool),
            ("relpersistence", Str),
            ("relkind", Str),
            ("relnatts", Int),
            ("relchecks", Int),
            ("relhasrules", Bool),
            ("relhastriggers", Bool),
            ("relhassubclass", Bool),
            ("relrowsecurity", Bool),
            ("relispartition", Bool),
            ("relacl", Str),
            ("reloptions", Str),
        ],
        build: pg_class,
    },
    VirtualTable {
        schema: PG_CATALOG,
        name: "pg_attribute",
        columns: &[
            ("attrelid", Int),
            ("attname", Str),
            ("atttypid", Int),
            ("attlen", Int),
            ("attnum", Int),
            ("attndims", Int),
            ("atttypmod", Int),
            ("attnotnull", Bool),
            ("atthasdef", Bool),
            ("attidentity", Str),
            ("attgenerated", Str),
            ("attisdropped", Bool),
            ("attislocal", Bool),
            ("attinhcount", Int),
            ("attcollation", Int),
            ("attacl", Str),
        ],
        build: pg_attribute,
    },
    VirtualTable {
        schema: PG_CATALOG,
        name: "pg_type",
        columns: &[
            ("oid", Int),
            ("typname", Str),
            ("typnamespace", Int),
            ("typowner", Int),
            ("typlen", Int),
            ("typbyval", Bool),
            ("typtype", Str),
            ("typcategory", Str),
            ("typispreferred", Bool),
            ("typisdefined", Bool),
            ("typdelim", Str),
            ("typrelid", Int),
            ("typelem", Int),
            ("typarray", Int),
            ("typnotnull", Bool),
            ("typbasetype", Int),
            ("typtypmod", Int),
            ("typndims", Int),
            ("typcollation", Int),
            ("typdefault", Str),
            ("typacl", Str),
        ],
        build: pg_type,
    },
    VirtualTable {
        schema: INFORMATION_SCHEMA,
        name: "tables",
        columns: &[
            ("table_catalog", Str),
            ("table_schema", Str),
            ("table_name", Str),
            ("table_type", Str),
            ("self_referencing_column_name", Str),
            ("reference_generation", Str),
            ("user_defined_type_catalog", Str),
            ("user_defined_type_schema", Str),
            ("user_defined_type_name", Str),
            ("is_insertable_into", Str),
            ("is_typed", Str),
            ("commit_action", Str),
        ],
        build: information_schema_tables,
    },
    VirtualTable {
        schema: INFORMATION_SCHEMA,
        name: "columns",
        columns: &[
            ("table_catalog", Str),
            ("table_schema", Str),
            ("table_name", Str),
            ("column_name", Str),
            ("ordinal_position", Int),
            ("column_default", Str),
            ("is_nullable", Str),
            ("data_type", Str),
            ("character_maximum_length", Int),
            ("character_octet_length", Int),
            ("numeric_precision", Int),
            ("numeric_precision_radix", Int),
            ("numeric_scale", Int),
            ("datetime_precision", Int),
            ("udt_catalog", Str),
            ("udt_schema", Str),
            ("udt_name", Str),
            ("is_identity", Str),
            ("is_generated", Str),
            ("is_updatable", Str),
        ],
        build: information_schema_columns,
    },
];

impl VirtualTable {
    /// The virtual table that a name in SQL refers to, or `None` for a user Table.
    ///
    /// As in Postgres, an unqualified name means the `pg_catalog` table if there is one, so a
    /// user Table with the same name needs its `public` schema.
    pub(crate) fn find(schema: Option<&str>, name: &str) -> Result<Option<&'static Self>> {
        let wanted = schema.unwrap_or(PG_CATALOG);
        let table = VIRTUAL_TABLES
            .iter()
            .find(|t| t.schema == wanted && t.name == name);
        match schema {
            Some(schema) if table.is_none() && schema != USER_SCHEMA => {
                let message = format!("Table '{schema}.{name}' does not exist");
                Err(Error::new(Code::TableNotFound, message))
            }
            _ => Ok(table),
        }
    }

    /// Fail if `statement`, at `position` in the SQL, names a virtual table. This includes
    /// creating a user Table under an unqualified name that would then mean the virtual table.
    pub(crate) fn reject_write(
        statement: &str,
        schema: Option<&str>,
        name: &str,
        position: usize,
    ) -> Result<()> {
        if Self::find(schema, name)?.is_none() {
            return Ok(());
        }
        let quoted = pytext::repr_str(name);
        let mut message = format!("{statement} is not supported for the virtual table {quoted}");
        if schema.is_none() {
            let hint =
                format!("; a Table with that name needs its schema, as in {USER_SCHEMA}.{name}");
            message.push_str(&hint);
        }
        Err(unsupported_error(message, position))
    }

    /// The values of `columns` in each row, given the user Tables.
    pub(crate) fn rows(
        &self,
        tables: &[TableDef],
        columns: &[String],
        session: &Session,
    ) -> Vec<Row> {
        let value = |fields: &Fields, column: &String| {
            let field = fields.iter().find(|(name, _)| name == column);
            field.map_or(Value::Null, |(_, value)| value.clone())
        };
        (self.build)(tables, session)
            .iter()
            .map(|fields| columns.iter().map(|column| value(fields, column)).collect())
            .collect()
    }
}

fn pg_namespace(_: &[TableDef], _: &Session) -> Vec<Fields> {
    [
        (PG_CATALOG_OID, PG_CATALOG),
        (USER_SCHEMA_OID, USER_SCHEMA),
        (INFORMATION_SCHEMA_OID, INFORMATION_SCHEMA),
    ]
    .into_iter()
    .map(|(oid, name)| {
        vec![
            ("oid", int(oid)),
            ("nspname", text(name)),
            ("nspowner", int(OWNER_OID)),
        ]
    })
    .collect()
}

fn pg_database(_: &[TableDef], session: &Session) -> Vec<Fields> {
    vec![vec![
        ("oid", int(DATABASE_OID)),
        ("datname", text(&session.database)),
        ("datdba", int(OWNER_OID)),
        ("encoding", int(6)), // UTF8
        ("datcollate", text("C")),
        ("datctype", text("C")),
        ("datistemplate", boolean(false)),
        ("datallowconn", boolean(true)),
        ("datconnlimit", int(-1)),
    ]]
}

fn pg_class(tables: &[TableDef], _: &Session) -> Vec<Fields> {
    let row = |table: &TableDef| {
        vec![
            ("oid", int(table_oid(table))),
            ("relname", text(&table.name)),
            ("relnamespace", int(USER_SCHEMA_OID)),
            ("reltype", int(0)),
            ("relowner", int(OWNER_OID)),
            ("relam", int(0)),
            ("reltablespace", int(0)),
            ("relpages", int(0)),
            // Not known, as for a Postgres table that was never analyzed.
            ("reltuples", Value::Float(-1.0)),
            ("relhasindex", boolean(false)),
            ("relisshared", boolean(false)),
            ("relpersistence", text("p")),
            ("relkind", text("r")),
            ("relnatts", int(table.columns.len() as i64)),
            ("relchecks", int(0)),
            ("relhasrules", boolean(false)),
            ("relhastriggers", boolean(false)),
            ("relhassubclass", boolean(false)),
            ("relrowsecurity", boolean(false)),
            ("relispartition", boolean(false)),
        ]
    };
    tables.iter().map(row).collect()
}

fn pg_attribute(tables: &[TableDef], _: &Session) -> Vec<Fields> {
    let mut rows = Vec::new();
    for table in tables {
        for (position, (name, column_type)) in (1..).zip(&table.columns) {
            rows.push(vec![
                ("attrelid", int(table_oid(table))),
                ("attname", text(name)),
                ("atttypid", int(type_oid(*column_type).into())),
                ("attlen", int(type_size(*column_type).into())),
                ("attnum", int(position)),
                ("attndims", int(0)),
                ("atttypmod", int(-1)),
                ("attnotnull", boolean(true)),
                ("atthasdef", boolean(false)),
                ("attidentity", text("")),
                ("attgenerated", text("")),
                ("attisdropped", boolean(false)),
                ("attislocal", boolean(true)),
                ("attinhcount", int(0)),
                ("attcollation", int(0)),
            ]);
        }
    }
    rows
}

fn pg_type(_: &[TableDef], _: &Session) -> Vec<Fields> {
    let row = |pg_type: &PgType| {
        vec![
            ("oid", int(pg_type.oid.into())),
            ("typname", text(pg_type.name)),
            ("typnamespace", int(PG_CATALOG_OID)),
            ("typowner", int(OWNER_OID)),
            ("typlen", int(type_size(pg_type.column_type).into())),
            ("typbyval", boolean(pg_type.by_value)),
            ("typtype", text("b")),
            ("typcategory", text(pg_type.category)),
            ("typispreferred", boolean(pg_type.preferred)),
            ("typisdefined", boolean(true)),
            ("typdelim", text(",")),
            ("typrelid", int(0)),
            ("typelem", int(0)),
            ("typarray", int(0)),
            ("typnotnull", boolean(false)),
            ("typbasetype", int(0)),
            ("typtypmod", int(-1)),
            ("typndims", int(0)),
            ("typcollation", int(0)),
        ]
    };
    PG_TYPES.iter().map(row).collect()
}

fn information_schema_tables(tables: &[TableDef], session: &Session) -> Vec<Fields> {
    let row = |table: &TableDef| {
        vec![
            ("table_catalog", text(&session.database)),
            ("table_schema", text(USER_SCHEMA)),
            ("table_name", text(&table.name)),
            ("table_type", text("BASE TABLE")),
            ("is_insertable_into", text("YES")),
            ("is_typed", text("NO")),
        ]
    };
    tables.iter().map(row).collect()
}

fn information_schema_columns(tables: &[TableDef], session: &Session) -> Vec<Fields> {
    let mut rows = Vec::new();
    for table in tables {
        for (position, (name, column_type)) in (1..).zip(&table.columns) {
            let pg_type = PG_TYPES
                .iter()
                .find(|pg_type| pg_type.column_type == *column_type)
                .expect("every column type has a Postgres type");
            rows.push(vec![
                ("table_catalog", text(&session.database)),
                ("table_schema", text(USER_SCHEMA)),
                ("table_name", text(&table.name)),
                ("column_name", text(name)),
                ("ordinal_position", int(position)),
                ("is_nullable", text("NO")),
                ("data_type", text(pg_type.sql_name)),
                ("character_octet_length", optional(pg_type.octet_length)),
                ("numeric_precision", optional(pg_type.precision)),
                (
                    "numeric_precision_radix",
                    optional(pg_type.precision.map(|_| 2)),
                ),
                ("numeric_scale", optional(pg_type.scale)),
                ("udt_catalog", text(&session.database)),
                ("udt_schema", text(PG_CATALOG)),
                ("udt_name", text(pg_type.name)),
                ("is_identity", text("NO")),
                ("is_generated", text("NEVER")),
                ("is_updatable", text("YES")),
            ]);
        }
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ast::{BARE_FUNCTIONS, CALLED_FUNCTIONS};

    fn tables() -> Vec<TableDef> {
        vec![TableDef {
            name: "t".into(),
            columns: vec![("a".into(), Int), ("b".into(), Str)],
            sort_key: vec!["a".into()],
            op_id: 1,
        }]
    }

    #[test]
    fn rows_have_only_declared_columns_of_their_types() {
        for table in &VIRTUAL_TABLES {
            for fields in (table.build)(&tables(), &Session::default()) {
                for (name, value) in fields {
                    let declared = table.columns.iter().find(|column| column.0 == name);
                    let (_, column_type) = declared.unwrap_or_else(|| panic!("{name}"));
                    let matches = matches!(
                        (column_type, &value),
                        (_, Value::Null)
                            | (Int, Value::Int(_))
                            | (Float, Value::Float(_))
                            | (Str, Value::Str(_))
                            | (Bool, Value::Bool(_))
                    );
                    assert!(matches, "{}.{name}", table.name);
                }
            }
        }
    }

    #[test]
    fn names_resolve_as_in_postgres() {
        let name = |schema, name| VirtualTable::find(schema, name).map(|t| t.map(|t| t.schema));
        assert_eq!(name(None, "pg_class").unwrap(), Some("pg_catalog"));
        assert_eq!(name(None, "tables").unwrap(), None);
        assert_eq!(
            name(Some("information_schema"), "tables").unwrap(),
            Some("information_schema")
        );
        assert_eq!(name(Some("public"), "pg_class").unwrap(), None);
        for schema in ["information_schema", "pg_catalog", "nope"] {
            let error = name(Some(schema), "users").unwrap_err();
            assert_eq!(
                error.message,
                format!("Table '{schema}.users' does not exist")
            );
        }
    }

    #[test]
    fn writes_to_a_shadowed_name_suggest_the_schema() {
        let error = VirtualTable::reject_write("INSERT", None, "pg_type", 2).unwrap_err();
        assert_eq!(
            error.message,
            "INSERT is not supported for the virtual table 'pg_type'; a Table with that name \
             needs its schema, as in public.pg_type at position 2"
        );
        assert_eq!(
            (error.code, error.position),
            (Code::SqlUnsupported, Some(2))
        );
        VirtualTable::reject_write("INSERT", Some("public"), "pg_type", 0).unwrap();
    }

    #[test]
    fn settings_and_functions() {
        let session = Session {
            database: "mydb".into(),
            user: "ann".into(),
        };
        assert_eq!(
            Settings::find("DATESTYLE", &session),
            Some(("DateStyle", "ISO, MDY".into()))
        );
        assert_eq!(
            Settings::find("session_authorization", &session),
            Some(("session_authorization", "ann".into()))
        );
        assert_eq!(Settings::find("nope", &session), None);
        for function in CALLED_FUNCTIONS.iter().chain(BARE_FUNCTIONS) {
            assert!(!session.call(function).is_empty());
        }
    }
}
