//! The SQL engine, ported from `pipedb/sql`. The functions below are for the wire server.

pub(crate) mod ast;
mod binding;
pub mod engine;
mod executor;
mod explain;
pub(crate) mod lexer;
pub(crate) mod parser;
mod plan;
mod planner;
pub(crate) mod pytext;
#[cfg(test)]
mod testing;

use crate::error::Result;
use crate::sql::ast::Statement;
use crate::sql::lexer::{Lexer, TokenKind};

/// The character offset and text of each statement, as `lexer.split_statements`.
pub fn split_statements(sql: &str) -> Vec<(usize, &str)> {
    lexer::split_statements(sql)
}

/// True for SQL with only spaces, comments and semicolons. Tokens are read only up to the first
/// one that makes it false, so a later error is left to whoever runs the statement.
pub fn is_empty(sql: &str) -> Result<bool> {
    let mut lexer = Lexer::new(sql);
    loop {
        match lexer.next_token()?.kind {
            TokenKind::Eof => return Ok(true),
            TokenKind::Op(";") => {}
            _ => return Ok(false),
        }
    }
}

/// What the server needs to know about a statement it has already run.
pub enum StatementInfo {
    /// `SET client_encoding`, with its first value.
    SetClientEncoding(String),
    /// `DEALLOCATE`; `None` means ALL.
    Deallocate(Option<String>),
    Other,
}

pub fn statement_info(sql: &str) -> Result<StatementInfo> {
    Ok(match parser::parse(sql)? {
        Statement::Set { name, values, .. } if name == "client_encoding" => {
            let value = values.first().map(ast::Literal::text).unwrap_or_default();
            StatementInfo::SetClientEncoding(value)
        }
        Statement::Deallocate(name) => StatementInfo::Deallocate(name),
        _ => StatementInfo::Other,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_sql_has_only_space_comments_and_semicolons() {
        for sql in ["", "  ;;\u{1c}", "-- x", "/* ; */ ;"] {
            assert!(is_empty(sql).unwrap(), "{sql:?}");
        }
        assert!(!is_empty("SELECT @").unwrap());
        assert_eq!(is_empty("; @").unwrap_err().position, Some(2));
    }

    #[test]
    fn describes_statements_for_the_server() {
        let encoding = |sql| match statement_info(sql).unwrap() {
            StatementInfo::SetClientEncoding(value) => value,
            _ => panic!("{sql}"),
        };
        assert_eq!(encoding("SET client_encoding TO 'UTF8'"), "UTF8");
        assert_eq!(encoding("SET client_encoding = default"), "default");
        assert_eq!(encoding("SET client_encoding = TRUE"), "True");
        let name = |sql| match statement_info(sql).unwrap() {
            StatementInfo::Deallocate(name) => name,
            _ => panic!("{sql}"),
        };
        assert_eq!(name("DEALLOCATE ALL"), None);
        assert_eq!(name("DEALLOCATE s"), Some("s".into()));
        assert!(matches!(
            statement_info("SET x = 1").unwrap(),
            StatementInfo::Other
        ));
    }
}
