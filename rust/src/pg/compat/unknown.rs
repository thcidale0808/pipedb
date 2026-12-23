//! SQL that the engine rejected, which may be a catalog query to answer with no rows.

use std::collections::HashSet;
use std::sync::LazyLock;

use fancy_regex::Regex;

use crate::core::database::Database;
use crate::error::Result;
use crate::pg::catalog::Session;
use crate::pg::compat::text::{
    SPACE, WORD, blank_literals, is_space, is_word, quoted_end_backtracking, syntax_error,
};
use crate::sql::engine::Description;
use crate::types::{ColumnType, Value};

const PG_CATALOG: &str = "pg_catalog";
const INFORMATION_SCHEMA: &str = "information_schema";
const USER_SCHEMA: &str = "public";
/// The virtual tables in `pg_catalog`.
const CATALOG_TABLES: [&str; 5] = [
    "pg_namespace",
    "pg_database",
    "pg_class",
    "pg_attribute",
    "pg_type",
];
const MAX_PARAM: u32 = 65535;

/// `{s}` is a space, `{w}` a word character, `{name}` a name and `{item}` a table with its alias.
fn compile(pattern: &str) -> Regex {
    let name = r#"(?:[a-z_\x{130}\x{131}][\p{L}\p{N}_$]*|"(?:[^"]|"")+")"#;
    let item = r"(?:only{s}+)?(?:({name}){s}*\.{s}*)?({name})(?:{s}+(?:as{s}+)?{name})?";
    let pattern = pattern
        .replace("{item}", item)
        .replace("{name}", name)
        .replace("{s}", SPACE)
        .replace("{w}", WORD);
    Regex::new(&format!("(?i){pattern}")).expect("valid")
}

pub struct UnknownQuery<'a> {
    db: &'a Database,
    /// The SQL with its strings and comments blanked.
    text: String,
}

impl<'a> UnknownQuery<'a> {
    pub fn new(db: &'a Database, sql: &str) -> Result<Self> {
        Ok(Self {
            db,
            text: blank_literals(sql)?,
        })
    }

    /// True for a SELECT on catalog tables or functions that reads no user Table.
    pub fn reads_catalog(&self) -> Result<bool> {
        static SELECT: LazyLock<Regex> =
            LazyLock::new(|| compile(r"\A{s}*(?:select|w[i\x{130}\x{131}]th)(?!{w})"));
        if !SELECT.is_match(&self.text).unwrap_or(false) {
            return Ok(false);
        }
        let tables = self.tables();
        if tables.is_empty() {
            return Ok(self.names_catalog());
        }
        let sql = "SELECT relname FROM pg_class";
        let mut user_tables = HashSet::new();
        for row in self.db.execute(sql, &[], &Session::default())? {
            if let Some(Value::Str(name)) = row?.into_iter().next() {
                user_tables.insert(name);
            }
        }
        let mut catalog = false;
        for (schema, name) in tables {
            let schema = schema.as_deref();
            if matches!(schema, Some(PG_CATALOG | INFORMATION_SCHEMA))
                || (schema.is_none() && CATALOG_TABLES.contains(&name.as_str()))
            {
                catalog = true;
            } else if matches!(schema, None | Some(USER_SCHEMA)) && user_tables.contains(&name) {
                return Ok(false);
            } else if schema.is_none() && name.starts_with("pg_") {
                catalog = true;
            }
        }
        Ok(catalog)
    }

    /// Fails for a parameter number that the engine would refuse too.
    pub fn describe(&self) -> Result<Description> {
        let text = &self.text;
        let mut count = 0;
        let (mut i, mut position, mut previous) = (0, 0, None);
        while let Some(c) = text[i..].chars().next() {
            let mut end = i + c.len_utf8();
            if c == '"'
                && let Some(quoted) = quoted_end_backtracking(text, i)
            {
                end = quoted;
            } else if c == '$' && !previous.is_some_and(|p| p == '$' || is_word(p)) {
                let digits = text[end..].bytes().take_while(u8::is_ascii_digit).count();
                if digits > 0 {
                    count = count.max(Self::number(&text[end..end + digits], position)?);
                }
            }
            position += text[i..end].chars().count();
            previous = text[i..end].chars().next_back();
            i = end;
        }
        Ok(Description {
            param_types: vec![ColumnType::Str; count as usize],
            columns: vec![("?column?".into(), ColumnType::Str)],
        })
    }

    /// The number of the `$n` parameter at `position`.
    fn number(digits: &str, position: usize) -> Result<u32> {
        // Python's int() refuses more digits than this.
        if digits.len() > 4300 {
            return Err(syntax_error("parameter number is too large", position));
        }
        let digits = digits.trim_start_matches('0');
        if digits.is_empty() {
            return Err(syntax_error("parameters are numbered from $1", position));
        }
        match digits.parse() {
            Ok(number) if number <= MAX_PARAM => Ok(number),
            _ => Err(syntax_error("parameter number is too large", position)),
        }
    }

    fn names_catalog(&self) -> bool {
        static NAME: LazyLock<Regex> = LazyLock::new(|| {
            compile(concat!(
                r#"(?:(?:pg_catalog|[i\x{130}\x{131}]nformat[i\x{130}\x{131}]on_schema)"?{s}*\."#,
                r"|pg_{w}+{s}*\()",
            ))
        });
        NAME.find_iter(&self.text)
            .map_while(std::result::Result::ok)
            .any(|found| self.starts_word(found.start()))
    }

    fn starts_word(&self, start: usize) -> bool {
        !self.text[..start].chars().next_back().is_some_and(is_word)
    }

    /// The schema and name of each table after a FROM or JOIN.
    fn tables(&self) -> Vec<(Option<String>, String)> {
        static KEYWORD: LazyLock<Regex> = LazyLock::new(|| compile(r"from|jo[i\x{130}\x{131}]n"));
        // What follows the keyword: tables separated by commas, unless it is a subquery.
        static LIST: LazyLock<Regex> =
            LazyLock::new(|| compile(r"\A(?:{item}(?:{s}*,{s}*{item})*)"));
        static ITEM: LazyLock<Regex> = LazyLock::new(|| compile("{item}"));
        static SUBQUERY: LazyLock<Regex> = LazyLock::new(|| compile(r"\Aselect(?!{w})"));

        let mut tables = Vec::new();
        for keyword in KEYWORD
            .find_iter(&self.text)
            .map_while(std::result::Result::ok)
        {
            let after = &self.text[keyword.end()..];
            if !self.starts_word(keyword.start()) || after.chars().next().is_some_and(is_word) {
                continue;
            }
            let after = after.trim_start_matches(|c| is_space(c) || c == '(');
            if SUBQUERY.is_match(after).unwrap_or(false) {
                continue;
            }
            let Ok(Some(list)) = LIST.find(after) else {
                continue;
            };
            for item in ITEM
                .captures_iter(list.as_str())
                .map_while(std::result::Result::ok)
            {
                let fold = |group| item.get(group).map(|name| fold(name.as_str()));
                let schema = fold(1).filter(|schema| !schema.is_empty());
                tables.push((schema, fold(2).unwrap_or_default()));
            }
        }
        tables
    }
}

fn fold(name: &str) -> String {
    match name
        .strip_prefix('"')
        .and_then(|name| name.strip_suffix('"'))
    {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_lowercase(),
    }
}
