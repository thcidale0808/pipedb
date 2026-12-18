//! Text handling that has to behave as Python's `str` and `re` do.

use std::sync::LazyLock;

use fancy_regex::Regex;

use crate::error::{Code, Error, Result};

/// The class that Python's `\w` stands for.
pub const WORD: &str = r"[\p{L}\p{N}_]";
/// The class that Python's `\s` stands for.
pub const SPACE: &str = r"[\s\x{1c}-\x{1f}]";

/// The same test as `str.isspace`, which also accepts U+001C to U+001F.
pub fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

pub fn is_word(c: char) -> bool {
    static PATTERN: LazyLock<Regex> = LazyLock::new(|| Regex::new(WORD).expect("valid"));
    PATTERN
        .is_match(c.encode_utf8(&mut [0; 4]))
        .unwrap_or(false)
}

/// Compare as a case-insensitive backreference in Python does: by each simple lowercase.
pub fn equals_ignoring_case(left: &str, right: &str) -> bool {
    let lower = |c: char| c.to_lowercase().next();
    left.chars().map(lower).eq(right.chars().map(lower))
}

/// `value` as Python's `repr` writes a string.
pub fn repr(value: &str) -> String {
    static UNPRINTABLE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[\p{C}\p{Z}]").expect("valid"));
    let quote = if value.contains('\'') && !value.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for c in value.chars() {
        match c {
            '\\' => out.push_str(r"\\"),
            '\n' => out.push_str(r"\n"),
            '\r' => out.push_str(r"\r"),
            '\t' => out.push_str(r"\t"),
            _ if c == quote => out.extend(['\\', c]),
            _ if c != ' '
                && UNPRINTABLE
                    .is_match(c.encode_utf8(&mut [0; 4]))
                    .unwrap_or(false) =>
            {
                let code = u32::from(c);
                out.push_str(&match code {
                    0..=0xff => format!("\\x{code:02x}"),
                    0x100..=0xffff => format!("\\u{code:04x}"),
                    _ => format!("\\U{code:08x}"),
                });
            }
            _ => out.push(c),
        }
    }
    out.push(quote);
    out
}

/// Return the byte offset after the quoted text at `start`, or None if it is not closed.
///
/// A doubled quote stands for one quote, and is never read as the closing one.
pub fn quoted_end(sql: &str, start: usize) -> Option<usize> {
    let quote = sql.as_bytes()[start];
    let bytes = sql.as_bytes();
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] != quote {
            i += 1;
        } else if bytes.get(i + 1) == Some(&quote) {
            i += 2;
        } else {
            return Some(i + 1);
        }
    }
    None
}

/// Like `quoted_end`, but an unclosed text ends at the first half of its last doubled quote,
/// as for a Python pattern that can backtrack.
pub fn quoted_end_backtracking(sql: &str, start: usize) -> Option<usize> {
    quoted_end(sql, start).or_else(|| {
        let quote = char::from(sql.as_bytes()[start]);
        let mut last = None;
        let mut i = start + 1;
        while let Some(found) = sql[i..].find(quote) {
            last = Some(i + found + 1);
            i += found + 2;
        }
        last
    })
}

/// Return the byte offset after the comment at `start`; comments nest, as in Postgres.
fn comment_end(sql: &str, start: usize) -> Result<usize> {
    let bytes = sql.as_bytes();
    let (mut depth, mut i) = (0usize, start);
    while i + 1 < bytes.len() {
        match &bytes[i..i + 2] {
            b"/*" => depth += 1,
            b"*/" => depth -= 1,
            _ => {
                i += 1;
                continue;
            }
        }
        i += 2;
        if depth == 0 {
            return Ok(i);
        }
    }
    Err(syntax_error(
        "unterminated comment",
        sql[..start].chars().count(),
    ))
}

/// A `SqlSyntaxError` at a character offset.
pub fn syntax_error(reason: &str, position: usize) -> Error {
    let mut error = Error::new(Code::SqlSyntax, format!("{reason} at position {position}"));
    error.position = Some(position);
    error
}

/// Replace the text of strings and comments by spaces, keeping every other character position.
pub fn blank_literals(sql: &str) -> Result<String> {
    let mut out = String::with_capacity(sql.len());
    let (mut copied, mut i) = (0, 0);
    let bytes = sql.as_bytes();
    while i < bytes.len() {
        let (end, is_name) = match bytes[i] {
            b'\'' => (quoted_end(sql, i), false),
            b'"' => (quoted_end(sql, i), true),
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let end = sql[i..].find(['\r', '\n']).map_or(sql.len(), |n| i + n);
                (Some(end), false)
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => (Some(comment_end(sql, i)?), false),
            _ => (None, false),
        };
        let Some(end) = end else {
            i += 1;
            continue;
        };
        out.push_str(&sql[copied..i]);
        let length = sql[i..end].chars().count();
        if is_name {
            out.push_str(&sql[i..end]);
        } else if bytes[i] == b'\'' {
            out.push('\'');
            out.extend(std::iter::repeat_n(' ', length - 2));
            out.push('\'');
        } else {
            out.extend(std::iter::repeat_n(' ', length));
        }
        (copied, i) = (end, end);
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}
