//! The data grid reads a Table as `SELECT e.* FROM public.events e`, and pages with OFFSET.

use std::sync::LazyLock;

use fancy_regex::{Regex, escape};

use crate::error::Result;
use crate::pg::compat::text::{
    SPACE, WORD, blank_literals, equals_ignoring_case, is_word, quoted_end_backtracking,
};

/// A grid query in the engine's own SQL, and how many of its first rows to skip.
pub struct GridQuery {
    pub sql: String,
    pub offset: u128,
}

impl GridQuery {
    /// Rewrite `sql`, or return it unchanged if it is not a grid query.
    ///
    /// Every removed character becomes a space, so that error positions stay right.
    pub fn rewrite(sql: &str) -> Result<Self> {
        static QUERY: LazyLock<Regex> = LazyLock::new(|| {
            let name = r#"(?:[\p{L}\p{N}_]+|"(?:[^"]|"")+")"#;
            let pattern = concat!(
                r"(?is)\A(?P<select>{s}*SELECT{s}+)(?P<alias>[a-z_\x{130}\x{131}]{w}*)\.\*",
                r"(?P<table>{s}+FROM{s}+(?:{name}\.)?{name}{s}+)",
                r"(?P<again>{w}+)(?P<rest>(?:{s}.*)?)\z",
            );
            let pattern = pattern
                .replace("{s}", SPACE)
                .replace("{w}", WORD)
                .replace("{name}", name);
            Regex::new(&pattern).expect("valid")
        });
        let unchanged = || Self {
            sql: sql.into(),
            offset: 0,
        };
        let Ok(Some(found)) = QUERY.captures(sql) else {
            return Ok(unchanged());
        };
        let group = |name| found.name(name).map_or("", |m| m.as_str());
        let (alias, original) = (group("alias"), group("rest"));
        if !equals_ignoring_case(alias, group("again")) {
            return Ok(unchanged());
        }
        // Blanking keeps the number of characters, but not of bytes.
        let before = sql.chars().count() - original.chars().count();
        let rest: String = blank_literals(sql)?.chars().skip(before).collect();
        let page = Page::find(&rest);
        let end = page.as_ref().map_or(rest.len(), |page| page.start);

        let mut kept: Vec<char> = original.chars().take(rest[..end].chars().count()).collect();
        let width = alias.chars().count();
        for start in Self::references(&rest[..end], alias) {
            kept[start..start + width + 1].fill(' ');
        }
        let mut tail: String = kept.into_iter().collect();
        let offset = page.map_or(0, |page| {
            tail.push_str(&format!("LIMIT {}", page.limit + page.offset));
            page.offset
        });
        let blank = " ".repeat(width);
        let sql = format!(
            "{}{blank} *{}{blank}{tail}",
            group("select"),
            group("table")
        );
        Ok(Self { sql, offset })
    }

    /// The character offset of each `alias.` in `sql` that is not inside a quoted name.
    fn references(sql: &str, alias: &str) -> Vec<usize> {
        // With IGNORECASE Python also takes the dotted and dotless i for one another, which
        // simple case folding does not.
        let letters: String = alias
            .chars()
            .map(|c| match c {
                'i' | 'I' | '\u{130}' | '\u{131}' => r"[i\x{130}\x{131}]".into(),
                _ => escape(c.encode_utf8(&mut [0; 4])).into_owned(),
            })
            .collect();
        let reference = Regex::new(&format!(r"(?i)\A{letters}\.")).expect("valid");
        let mut found = Vec::new();
        let (mut i, mut position, mut previous) = (0, 0, None);
        while let Some(c) = sql[i..].chars().next() {
            let quoted = (c == '"').then(|| quoted_end_backtracking(sql, i));
            let mut end = i + c.len_utf8();
            if let Some(Some(quoted)) = quoted {
                end = quoted;
            } else if !previous.is_some_and(|p| p == '.' || is_word(p))
                && let Ok(Some(name)) = reference.find(&sql[i..])
            {
                found.push(position);
                end = i + name.end();
            }
            position += sql[i..end].chars().count();
            previous = sql[i..end].chars().next_back();
            i = end;
        }
        found
    }
}

/// A trailing `LIMIT n OFFSET m`.
struct Page {
    start: usize,
    limit: u128,
    offset: u128,
}

impl Page {
    fn find(sql: &str) -> Option<Self> {
        // Longer numbers are left for the engine to refuse.
        static PAGE: LazyLock<Regex> = LazyLock::new(|| {
            let pattern = concat!(
                r"(?i)L[I\x{130}\x{131}]M[I\x{130}\x{131}]T{s}+([0-9]{1,19}){s}+",
                r"OFFSET{s}+([0-9]{1,19}){s}*;?{s}*\z",
            );
            Regex::new(&pattern.replace("{s}", SPACE)).expect("valid")
        });
        let found = PAGE.captures(sql).ok().flatten()?;
        let start = found.get(0)?.start();
        if sql[..start].chars().next_back().is_some_and(is_word) {
            return None;
        }
        Some(Self {
            start,
            limit: found.get(1)?.as_str().parse().ok()?,
            offset: found.get(2)?.as_str().parse().ok()?,
        })
    }
}
