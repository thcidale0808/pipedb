//! A Rule recognises one query that DBeaver or psql sends, by its normalised text.

use std::sync::LazyLock;

use fancy_regex::{Regex, RegexBuilder, escape};

use crate::core::database::Database;
use crate::error::Result;
use crate::pg::compat::answers::{Answer, Captures};
use crate::pg::compat::text::{is_space, is_word, quoted_end};
use crate::sql::engine::Columns;
use crate::types::ColumnType::{self, Bool, Int, Str};

/// Part of a Rule's columns.
enum Column {
    One(&'static str, ColumnType),
    /// All the columns of a virtual table in `pg_catalog`.
    AllOf(&'static str),
}

use Column::{AllOf, One};

/// The answer to one query.
///
/// `query` is the text as `normalise` returns it, with `...` for any text that has no WHERE. The
/// conditions are spelled out, so that a query with others is not given wrong rows. psql writes
/// values into the SQL instead of using parameters, so `query` can also have the placeholders in
/// `PLACEHOLDERS`.
pub struct Rule {
    pub name: &'static str,
    pub params: &'static [ColumnType],
    columns: Vec<Column>,
    pub answer: Answer,
    /// The text before the first placeholder, which rules out most Rules cheaply.
    prefix: String,
    pattern: Regex,
}

const STRING: &str = r"e?'(?>[^']*(?:''[^']*)*)'";
const MATCHES: &str = r"operator\(pg_catalog\.~\)";
const COLLATE: &str = r"collate pg_catalog\.default";

/// Each placeholder of a query and the regex it stands for.
static PLACEHOLDERS: LazyLock<[(&str, String); 6]> = LazyLock::new(|| {
    let fill = |pattern: &str| {
        pattern
            .replace("STRING", STRING)
            .replace("MATCHES", MATCHES)
            .replace("COLLATE", COLLATE)
    };
    [
        ("...", "(?:(?! where ).)*".into()),
        ("{oid}", "'(?P<oid>[0-9]{1,10})'".into()),
        ("{kinds}", "(?P<kinds>'[a-zA-Z]?'(?:,'[a-zA-Z]?')*)".into()),
        // The conditions psql adds for a pattern, or for none. Those that only exclude the
        // Postgres catalog or hidden tables are always true of the user Tables.
        (
            "{filters}",
            fill(concat!(
                r"(?: (?:where|and) n\.nspname <> 'pg_catalog' and n\.nspname !~ '\^pg_toast'",
                r" and n\.nspname <> 'information_schema')?",
                r"(?: (?:where|and) (?:c\.relname|d\.datname) MATCHES (?P<name>STRING) COLLATE)?",
                r"(?: (?:where|and) (?:pg_catalog\.pg_table_is_visible\(c\.oid\)",
                r"|n\.nspname MATCHES (?P<schema>STRING) COLLATE))?",
            )),
        ),
        // Without a pattern, \dn leaves out the system schemas, and \du the pg_ roles, which the
        // user never is.
        (
            "{schemas}",
            fill(concat!(
                r"(?: where (?:(?P<user_only>n\.nspname !~ '\^pg_'",
                r" and n\.nspname <> 'information_schema')",
                r"|n\.nspname MATCHES (?P<name>STRING) COLLATE))?",
            )),
        ),
        (
            "{roles}",
            fill(concat!(
                r"(?: where (?:r\.rolname !~ '\^pg_'",
                r"|r\.rolname MATCHES (?P<name>STRING) COLLATE))?",
            )),
        ),
    ]
});

const CAPTURES: [&str; 5] = ["oid", "kinds", "name", "schema", "user_only"];

/// Return `sql` in lowercase and on one line, except for the text of its strings.
fn normalise(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while let Some(c) = sql[i..].chars().next() {
        if c == '\'' {
            let end = quoted_end(sql, i);
            out.push_str(&sql[i..end.unwrap_or(i + 1)]);
            i = end.unwrap_or(i + 1);
        } else if is_space(c) {
            out.push(' ');
            i = sql[i..].find(|c| !is_space(c)).map_or(sql.len(), |n| i + n);
        } else {
            let end = sql[i..]
                .find(|c| c == '\'' || is_space(c))
                .map_or(sql.len(), |n| i + n);
            out.push_str(&sql[i..end].to_lowercase());
            i = end;
        }
    }
    out.trim_matches(is_space)
        .trim_end_matches([';', ' '])
        .into()
}

impl Rule {
    fn new(
        name: &'static str,
        query: impl AsRef<str>,
        params: &'static [ColumnType],
        columns: Vec<Column>,
        answer: Answer,
    ) -> Self {
        let mut rest = query.as_ref();
        let mut pattern = String::from(r"\A(?:");
        let mut prefix = None;
        loop {
            let next = PLACEHOLDERS
                .iter()
                .filter_map(|(mark, regex)| Some((rest.find(mark)?, *mark, regex)))
                .min_by_key(|(start, ..)| *start);
            let literal = &rest[..next.map_or(rest.len(), |(start, ..)| start)];
            prefix.get_or_insert_with(|| literal.to_string());
            pattern.push_str(&escape(literal));
            let Some((start, mark, regex)) = next else {
                break;
            };
            pattern.push_str(regex);
            rest = &rest[start + mark.len()..];
        }
        pattern.push_str(r")\z");
        let pattern = RegexBuilder::new(&pattern)
            .backtrack_limit(usize::MAX)
            .build()
            .expect("valid");
        Self {
            name,
            params,
            columns,
            answer,
            prefix: prefix.unwrap_or_default(),
            pattern,
        }
    }

    /// Return the Rule that answers `sql` and what its placeholders matched.
    pub fn find(sql: &str) -> Option<(&'static Rule, Captures)> {
        // A long INSERT would take a while to normalise.
        let start = sql.trim_start_matches(is_space);
        let keyword = start.get(..6)?;
        if !keyword.eq_ignore_ascii_case("select") || start[6..].chars().next().is_some_and(is_word)
        {
            return None;
        }
        let text = normalise(sql);
        RULES.iter().find_map(|rule| {
            if !text.starts_with(&rule.prefix) {
                return None;
            }
            let found = rule.pattern.captures(&text).ok().flatten()?;
            let captures = CAPTURES
                .into_iter()
                .filter_map(|name| Some((name, found.name(name)?.as_str().into())))
                .collect();
            Some((rule, captures))
        })
    }

    pub fn columns(&self, db: &Database) -> Result<Columns> {
        let mut columns = Columns::new();
        for column in &self.columns {
            match column {
                One(name, column_type) => columns.push(((*name).into(), *column_type)),
                AllOf(table) => {
                    let sql = format!("SELECT * FROM pg_catalog.{table}");
                    columns.extend(db.describe(&sql)?.columns);
                }
            }
        }
        Ok(columns)
    }
}

const OID: Column = One("oid", Int);
const DESCRIPTION: Column = One("description", Str);

fn of(columns: &[(&'static str, ColumnType)]) -> Vec<Column> {
    columns
        .iter()
        .map(|(name, column_type)| One(name, *column_type))
        .collect()
}

fn database_columns() -> Vec<Column> {
    vec![OID, AllOf("pg_database")]
}

fn namespace_columns() -> Vec<Column> {
    vec![OID, AllOf("pg_namespace"), DESCRIPTION]
}

fn setting_columns() -> Vec<Column> {
    of(&[
        ("name", Str),
        ("setting", Str),
        ("unit", Str),
        ("short_desc", Str),
    ])
}

fn type_columns() -> Vec<Column> {
    vec![
        OID,
        AllOf("pg_type"),
        One("relkind", Str),
        One("base_type_name", Str),
        DESCRIPTION,
    ]
}

fn table_columns() -> Vec<Column> {
    vec![
        OID,
        AllOf("pg_class"),
        DESCRIPTION,
        One("partition_expr", Str),
        One("partition_key", Str),
    ]
}

fn column_columns() -> Vec<Column> {
    vec![
        One("relname", Str),
        AllOf("pg_attribute"),
        One("def_value", Str),
        DESCRIPTION,
        One("objid", Int),
    ]
}

const PSQL_DATABASE_COLUMNS: [(&str, ColumnType); 9] = [
    ("Name", Str),
    ("Owner", Str),
    ("Encoding", Str),
    ("Locale Provider", Str),
    ("Collate", Str),
    ("Ctype", Str),
    ("Locale", Str),
    ("ICU Rules", Str),
    ("Access privileges", Str),
];
const PSQL_RELATION_COLUMNS: [(&str, ColumnType); 4] = [
    ("Schema", Str),
    ("Name", Str),
    ("Type", Str),
    ("Owner", Str),
];
// psql reads the next two by position, so they have every column it asks for, in its order.
const PSQL_TABLE_COLUMNS: [(&str, ColumnType); 15] = [
    ("relchecks", Int),
    ("relkind", Str),
    ("relhasindex", Bool),
    ("relhasrules", Bool),
    ("relhastriggers", Bool),
    ("relrowsecurity", Bool),
    ("relforcerowsecurity", Bool),
    ("relhasoids", Bool),
    ("relispartition", Bool),
    ("?column?", Str),
    ("reltablespace", Int),
    ("reloftype", Str),
    ("relpersistence", Str),
    ("relreplident", Str),
    ("amname", Str),
];
const PSQL_COLUMN_COLUMNS: [(&str, ColumnType); 7] = [
    ("attname", Str),
    ("format_type", Str),
    ("pg_get_expr", Str),
    ("attnotnull", Bool),
    ("attcollation", Str),
    ("attidentity", Str),
    ("attgenerated", Str),
];
const PSQL_SCHEMA_COLUMNS: [(&str, ColumnType); 2] = [("Name", Str), ("Owner", Str)];
// psql reads a role's by position.
const PSQL_ROLE_COLUMNS: [(&str, ColumnType); 8] = [
    ("rolname", Str),
    ("rolsuper", Bool),
    ("rolinherit", Bool),
    ("rolcreaterole", Bool),
    ("rolcreatedb", Bool),
    ("rolcanlogin", Bool),
    ("rolconnlimit", Int),
    ("rolvaliduntil", Str),
];
const PSQL_ROLE_RIGHTS: [(&str, ColumnType); 2] =
    [("rolreplication", Bool), ("rolbypassrls", Bool)];

const TYPES_QUERY: &str = concat!(
    "select t.oid,t.*,c.relkind,format_type(...) as base_type_name, d.description from ",
    "pg_catalog.pg_type t left outer join ... where t.typname is not null and ",
    "(c.relkind is null or c.relkind = 'c') and ",
    "(et.typcategory is null or et.typcategory <> 'C')",
);
const TABLES_QUERY: &str = concat!(
    "select c.oid,c.*,d.description... from pg_catalog.pg_class c left outer join ... ",
    "where c.relnamespace=$1 and c.relkind not in ('i','I','c')",
);
const COLUMNS_QUERY: &str = concat!(
    "select c.relname,a.*,... from pg_catalog.pg_attribute a inner join ... ",
    "where not a.attisdropped and c.relkind not in ('i','I','c')",
);
const SCHEMAS_QUERY: &str =
    "select n.oid,n.*,d.description from pg_catalog.pg_namespace n left outer join ...";

const PSQL_SCHEMAS_QUERY: &str =
    r#"select n.nspname as "name", pg_catalog.pg_get_userbyid(n.nspowner) as "owner""#;
const PSQL_SCHEMAS_FROM: &str = " from pg_catalog.pg_namespace n{schemas} order by 1";
const PSQL_ROLES_QUERY: &str = concat!(
    "select r.rolname, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, r.rolcanlogin,",
    " r.rolconnlimit, r.rolvaliduntil",
);
const PSQL_ROLES_FROM: &str =
    " , r.rolreplication , r.rolbypassrls from pg_catalog.pg_roles r{roles} order by 1";
const PSQL_RELATIONS_QUERY: &str = concat!(
    r#"select n.nspname as "schema", c.relname as "name", ... as "type","#,
    r#" pg_catalog.pg_get_userbyid(c.relowner) as "owner""#,
);
const PSQL_RELATIONS_FROM: &str = concat!(
    "... from pg_catalog.pg_class c left join ... where c.relkind in ({kinds}){filters}",
    " order by 1,2",
);
const PSQL_COLUMNS_QUERY: &str = concat!(
    "select a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),",
    " (select pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) from pg_catalog.pg_attrdef d",
    " where d.adrelid = a.attrelid and d.adnum = a.attnum and a.atthasdef), a.attnotnull,",
    " (select c.collname from pg_catalog.pg_collation c, pg_catalog.pg_type t",
    " where c.oid = a.attcollation and t.oid = a.atttypid and a.attcollation <> t.typcollation)",
    " as attcollation, a.attidentity, a.attgenerated",
);
const PSQL_COLUMNS_FROM: &str = concat!(
    " from pg_catalog.pg_attribute a where a.attrelid = {oid} and a.attnum > 0",
    " and not a.attisdropped order by a.attnum",
);

/// The first Rule that matches wins, so a query with an extra condition comes before the
/// shorter one.
pub static RULES: LazyLock<Vec<Rule>> = LazyLock::new(|| {
    vec![
        Rule::new(
            "database",
            "select db.oid,db.* from pg_catalog.pg_database db where datname=$1",
            &[Str],
            database_columns(),
            Answer::Query("SELECT * FROM pg_database WHERE datname = $1"),
        ),
        Rule::new(
            "databases",
            concat!(
                "select db.oid,db.* from pg_catalog.pg_database db where 1 = 1 and datallowconn",
                " and not datistemplate or db.datname =$1 order by db.datname",
            ),
            &[Str],
            database_columns(),
            Answer::Databases,
        ),
        Rule::new(
            "schema",
            format!("{SCHEMAS_QUERY} where nspname=$1 order by nspname"),
            &[Str],
            namespace_columns(),
            Answer::Query("SELECT * FROM pg_namespace WHERE nspname = $1"),
        ),
        Rule::new(
            "schemas",
            format!("{SCHEMAS_QUERY}::regclass order by nspname"),
            &[],
            namespace_columns(),
            Answer::Query("SELECT * FROM pg_namespace ORDER BY nspname"),
        ),
        Rule::new(
            "setting",
            "select * from pg_catalog.pg_settings where name=$1",
            &[Str],
            setting_columns(),
            Answer::Settings,
        ),
        Rule::new(
            "settings",
            "select * from pg_catalog.pg_settings",
            &[],
            setting_columns(),
            Answer::Settings,
        ),
        // The driver fails unless it gets a row. DBeaver adds these to the keywords it knows.
        Rule::new(
            "keywords",
            concat!(
                "select string_agg(word, ',') from pg_catalog.pg_get_keywords()",
                " where word <> all ('{...}'::text[])",
            ),
            &[],
            of(&[("string_agg", Str)]),
            Answer::Keywords,
        ),
        Rule::new(
            "roles",
            concat!(
                "select a.oid,a.*,pd.description from pg_catalog.pg_roles a left join",
                " pg_catalog.pg_shdescription pd on a.oid = pd.objoid order by a.rolname",
            ),
            &[],
            of(&[
                ("oid", Int),
                ("oid", Int),
                ("rolname", Str),
                ("rolsuper", Bool),
                ("rolinherit", Bool),
                ("rolcreaterole", Bool),
                ("rolcreatedb", Bool),
                ("rolcanlogin", Bool),
                ("rolreplication", Bool),
                ("rolbypassrls", Bool),
                ("rolconnlimit", Int),
                ("rolpassword", Str),
                ("rolvaliduntil", Str),
                ("description", Str),
            ]),
            Answer::Roles,
        ),
        Rule::new(
            "types of a schema",
            format!("{TYPES_QUERY} and t.typnamespace=$1"),
            &[Int],
            type_columns(),
            Answer::Query("SELECT * FROM pg_type WHERE typnamespace = $1"),
        ),
        Rule::new(
            "types",
            TYPES_QUERY,
            &[],
            type_columns(),
            Answer::Query("SELECT * FROM pg_type"),
        ),
        Rule::new(
            "type by oid",
            concat!(
                "select t.oid,t.*,c.relkind,format_type(...) as base_type_name from",
                " pg_catalog.pg_type t left outer join ... where t.oid=$1",
            ),
            &[Int],
            type_columns(),
            Answer::Query("SELECT * FROM pg_type WHERE oid = $1"),
        ),
        Rule::new(
            "type by name",
            concat!(
                "select t.oid,t.*,format_type(...) as base_type_name from pg_catalog.pg_type t",
                " left outer join ... where t.typname=$1",
            ),
            &[Str],
            type_columns(),
            Answer::Query("SELECT * FROM pg_type WHERE typname = $1"),
        ),
        Rule::new(
            "table",
            format!("{TABLES_QUERY} and relname=$2"),
            &[Int, Str],
            table_columns(),
            Answer::Query("SELECT * FROM pg_class WHERE relnamespace = $1 AND relname = $2"),
        ),
        Rule::new(
            "tables",
            TABLES_QUERY,
            &[Int],
            table_columns(),
            Answer::Query("SELECT * FROM pg_class WHERE relnamespace = $1"),
        ),
        Rule::new(
            "columns of a table",
            format!("{COLUMNS_QUERY} and c.oid=$1 order by a.attnum"),
            &[Int],
            column_columns(),
            Answer::ColumnsOf("oid = $1"),
        ),
        Rule::new(
            "columns of a schema",
            format!("{COLUMNS_QUERY} and c.relnamespace=$1 order by a.attnum"),
            &[Int],
            column_columns(),
            Answer::ColumnsOf("relnamespace = $1"),
        ),
        Rule::new(
            r"psql \l+",
            concat!(
                r#"select d.datname as "name", ... as "access privileges", ... as "size","#,
                r#" t.spcname as "tablespace", ... as "description" from pg_catalog.pg_database d"#,
                " join pg_catalog.pg_tablespace t on d.dattablespace = t.oid{filters} order by 1",
            ),
            &[],
            {
                let mut columns = of(&PSQL_DATABASE_COLUMNS);
                columns.extend(of(&[
                    ("Size", Str),
                    ("Tablespace", Str),
                    ("Description", Str),
                ]));
                columns
            },
            Answer::PsqlDatabases,
        ),
        Rule::new(
            r"psql \l",
            concat!(
                r#"select d.datname as "name", ... as "access privileges""#,
                " from pg_catalog.pg_database d{filters} order by 1",
            ),
            &[],
            of(&PSQL_DATABASE_COLUMNS),
            Answer::PsqlDatabases,
        ),
        Rule::new(
            r"psql \dn+",
            format!(
                r#"{PSQL_SCHEMAS_QUERY}, ... as "access privileges", ... as "description"{PSQL_SCHEMAS_FROM}"#
            ),
            &[],
            {
                let mut columns = of(&PSQL_SCHEMA_COLUMNS);
                columns.extend(of(&[("Access privileges", Str), ("Description", Str)]));
                columns
            },
            Answer::PsqlSchemas,
        ),
        Rule::new(
            r"psql \dn",
            format!("{PSQL_SCHEMAS_QUERY}{PSQL_SCHEMAS_FROM}"),
            &[],
            of(&PSQL_SCHEMA_COLUMNS),
            Answer::PsqlSchemas,
        ),
        Rule::new(
            r"psql \du+",
            format!(
                "{PSQL_ROLES_QUERY} , pg_catalog.shobj_description(r.oid, 'pg_authid') \
                 as description{PSQL_ROLES_FROM}"
            ),
            &[],
            {
                let mut columns = of(&PSQL_ROLE_COLUMNS);
                columns.push(DESCRIPTION);
                columns.extend(of(&PSQL_ROLE_RIGHTS));
                columns
            },
            Answer::PsqlRoles,
        ),
        Rule::new(
            r"psql \du",
            format!("{PSQL_ROLES_QUERY}{PSQL_ROLES_FROM}"),
            &[],
            {
                let mut columns = of(&PSQL_ROLE_COLUMNS);
                columns.extend(of(&PSQL_ROLE_RIGHTS));
                columns
            },
            Answer::PsqlRoles,
        ),
        // Also \d+ without a name.
        Rule::new(
            r"psql \dt+",
            format!(r#"{PSQL_RELATIONS_QUERY}, ... as "persistence"{PSQL_RELATIONS_FROM}"#),
            &[],
            {
                let mut columns = of(&PSQL_RELATION_COLUMNS);
                columns.extend(of(&[
                    ("Persistence", Str),
                    ("Access method", Str),
                    ("Size", Str),
                    ("Description", Str),
                ]));
                columns
            },
            Answer::PsqlRelations,
        ),
        // Also \d without a name.
        Rule::new(
            r"psql \dt",
            format!("{PSQL_RELATIONS_QUERY}{PSQL_RELATIONS_FROM}"),
            &[],
            of(&PSQL_RELATION_COLUMNS),
            Answer::PsqlRelations,
        ),
        // \d with a name sends the next three: it finds the Tables, then describes each by its OID.
        Rule::new(
            r"psql \d: find",
            concat!(
                "select c.oid, n.nspname, c.relname from pg_catalog.pg_class c left join",
                " pg_catalog.pg_namespace n on n.oid = c.relnamespace{filters} order by 2, 3",
            ),
            &[],
            of(&[("oid", Int), ("nspname", Str), ("relname", Str)]),
            Answer::PsqlFind,
        ),
        Rule::new(
            r"psql \d: table",
            concat!(
                "select c.relchecks, c.relkind, c.relhasindex, c.relhasrules, c.relhastriggers,",
                " c.relrowsecurity, c.relforcerowsecurity, false as relhasoids, c.relispartition,",
                " ..., c.reltablespace, case when c.reloftype = 0 then '' else",
                " c.reloftype::pg_catalog.regtype::pg_catalog.text end, c.relpersistence,",
                " c.relreplident, am.amname from pg_catalog.pg_class c left join ...",
                " where c.oid = {oid}",
            ),
            &[],
            of(&PSQL_TABLE_COLUMNS),
            Answer::PsqlTable,
        ),
        Rule::new(
            r"psql \d: columns",
            format!("{PSQL_COLUMNS_QUERY}{PSQL_COLUMNS_FROM}"),
            &[],
            of(&PSQL_COLUMN_COLUMNS),
            Answer::PsqlColumns,
        ),
        Rule::new(
            r"psql \d+: columns",
            format!(
                "{PSQL_COLUMNS_QUERY}, a.attstorage, a.attcompression as attcompression, case when \
                 a.attstattarget=-1 then null else a.attstattarget end as attstattarget, \
                 pg_catalog.col_description(a.attrelid, a.attnum){PSQL_COLUMNS_FROM}"
            ),
            &[],
            {
                let mut columns = of(&PSQL_COLUMN_COLUMNS);
                columns.extend(of(&[
                    ("attstorage", Str),
                    ("attcompression", Str),
                    ("attstattarget", Int),
                    ("col_description", Str),
                ]));
                columns
            },
            Answer::PsqlColumns,
        ),
    ]
});
