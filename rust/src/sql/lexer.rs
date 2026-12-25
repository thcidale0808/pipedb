//! SQL tokenizer. All positions count characters.

use crate::error::{Code, Error, Result};
use crate::sql::ast::Literal;
use crate::sql::pytext;

const KEYWORDS: &[&str] = &[
    "ALL", "ANALYZE", "AND", "AS", "ASC", "BEGIN", "BY", "COMMIT", "CREATE", "DELETE", "DESC",
    "DISTINCT", "DROP", "EXPLAIN", "FROM", "GROUP", "HAVING", "INNER", "INSERT", "INTO", "JOIN",
    "LEFT", "LIMIT", "NOT", "NULL", "OFFSET", "ON", "OR", "ORDER", "RIGHT", "ROLLBACK", "SELECT",
    "SET", "SHOW", "TABLE", "UNION", "UPDATE", "VALUES", "WHERE",
];

/// Keywords that Postgres also allows as unquoted column names.
pub(crate) const NON_RESERVED_KEYWORDS: &[&str] = &[
    "BEGIN", "BY", "COMMIT", "DELETE", "DROP", "EXPLAIN", "INSERT", "ROLLBACK", "SET", "SHOW",
    "UPDATE", "VALUES",
];

/// The Postgres wire protocol counts parameters in 16 bits.
const MAX_PARAM: u32 = 65535;

/// Python refuses to convert more digits than this to an int.
const MAX_INT_DIGITS: usize = 4300;

const OPERATORS: &[&str] = &[
    "<>", "!=", "<=", ">=", "=", "<", ">", "(", ")", ",", ";", "*", ".", "-", "+",
];

/// Postgres operators that pipedb recognises but has no token for.
pub(crate) const UNSUPPORTED_OPERATORS: &[&str] = &[
    "::", "||", "/", "%", "[", "]", "~", "^", "&", "|", "#", "!~", "@>", "<@", "->", "->>",
];

#[cfg(test)]
thread_local! {
    /// The file and line of each call of `unsupported_error` on this thread.
    pub(crate) static REFUSED_AT: std::cell::RefCell<std::collections::BTreeSet<(&'static str, u32)>> =
        const { std::cell::RefCell::new(std::collections::BTreeSet::new()) };
}

pub(crate) fn syntax_error(message: impl std::fmt::Display, position: usize) -> Error {
    positioned(Code::SqlSyntax, message, position)
}

#[cfg_attr(test, track_caller)]
pub(crate) fn unsupported_error(message: impl std::fmt::Display, position: usize) -> Error {
    #[cfg(test)]
    {
        // Read here: inside a closure it would be the closure's own line.
        let site = std::panic::Location::caller();
        REFUSED_AT.with_borrow_mut(|sites| sites.insert((site.file(), site.line())));
    }
    positioned(Code::SqlUnsupported, message, position)
}

fn positioned(code: Code, message: impl std::fmt::Display, position: usize) -> Error {
    let mut error = Error::new(code, format!("{message} at position {position}"));
    error.position = Some(position);
    error
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TokenKind {
    /// The upper-cased word.
    Keyword(&'static str),
    /// Unquoted names are folded to lower case, as Postgres does.
    Ident {
        name: String,
        quoted: bool,
    },
    Str(String),
    /// An int or float.
    Number(Literal),
    Boolean(bool),
    /// `None` for `?`, `n` for `$n`.
    Param(Option<u32>),
    Op(&'static str),
    Eof,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Token {
    pub kind: TokenKind,
    /// The offset of the token's first character.
    pub pos: usize,
}

/// Reads the tokens of one SQL text, one at a time.
pub(crate) struct Lexer {
    chars: Vec<char>,
    index: usize,
}

impl Lexer {
    pub(crate) fn new(sql: &str) -> Self {
        Self {
            chars: sql.chars().collect(),
            index: 0,
        }
    }

    /// All the tokens, ending with one `Eof`.
    pub(crate) fn tokenize(sql: &str) -> Result<Vec<Token>> {
        let mut lexer = Self::new(sql);
        let mut tokens = Vec::new();
        loop {
            let token = lexer.next_token()?;
            let end = token.kind == TokenKind::Eof;
            tokens.push(token);
            if end {
                return Ok(tokens);
            }
        }
    }

    pub(crate) fn next_token(&mut self) -> Result<Token> {
        self.skip_blank()?;
        let start = self.index;
        let kind = match self.peek(0) {
            None => TokenKind::Eof,
            Some('\'') => TokenKind::Str(self.read_quoted('\'', "string")?),
            Some('"') => {
                let name = self.read_quoted('"', "identifier")?;
                if name.is_empty() {
                    return Err(syntax_error("zero-length quoted identifier", start));
                }
                TokenKind::Ident { name, quoted: true }
            }
            Some(c) if c.is_ascii_digit() || (c == '.' && self.digit_at(1)) => {
                TokenKind::Number(self.read_number()?)
            }
            Some(c) if is_ident_start(c) => self.read_word(),
            Some('?') => {
                self.index += 1;
                TokenKind::Param(None)
            }
            Some('$') => TokenKind::Param(Some(self.read_param()?)),
            Some(c) => self.read_operator(c)?,
        };
        Ok(Token { kind, pos: start })
    }

    fn peek(&self, ahead: usize) -> Option<char> {
        self.chars.get(self.index + ahead).copied()
    }

    fn digit_at(&self, ahead: usize) -> bool {
        self.peek(ahead).is_some_and(|c| c.is_ascii_digit())
    }

    fn starts_with(&self, text: &str) -> bool {
        text.chars()
            .enumerate()
            .all(|(ahead, c)| self.peek(ahead) == Some(c))
    }

    fn skip_digits(&mut self) {
        while self.digit_at(0) {
            self.index += 1;
        }
    }

    fn text_from(&self, start: usize) -> String {
        self.chars[start..self.index].iter().collect()
    }

    fn skip_blank(&mut self) -> Result<()> {
        while let Some(c) = self.peek(0) {
            if pytext::is_space(c) {
                self.index += 1;
            } else if self.starts_with("--") {
                while self.peek(0).is_some_and(|c| c != '\r' && c != '\n') {
                    self.index += 1;
                }
            } else if self.starts_with("/*") {
                self.skip_block_comment()?;
            } else {
                break;
            }
        }
        Ok(())
    }

    /// Comments nest, as in Postgres.
    fn skip_block_comment(&mut self) -> Result<()> {
        let start = self.index;
        let mut depth = 0;
        while self.peek(0).is_some() {
            if self.starts_with("/*") {
                depth += 1;
                self.index += 2;
            } else if self.starts_with("*/") {
                depth -= 1;
                self.index += 2;
                if depth == 0 {
                    return Ok(());
                }
            } else {
                self.index += 1;
            }
        }
        Err(syntax_error("unterminated comment", start))
    }

    /// A doubled quote stands for one quote.
    fn read_quoted(&mut self, quote: char, what: &str) -> Result<String> {
        let start = self.index;
        let mut text = String::new();
        self.index += 1;
        while let Some(c) = self.peek(0) {
            self.index += 1;
            if c != quote {
                text.push(c);
            } else if self.peek(0) == Some(quote) {
                text.push(quote);
                self.index += 1;
            } else {
                return Ok(text);
            }
        }
        Err(syntax_error(format!("unterminated {what}"), start))
    }

    fn read_number(&mut self) -> Result<Literal> {
        let start = self.index;
        let mut is_float = false;
        self.skip_digits();
        if self.peek(0) == Some('.') {
            is_float = true;
            self.index += 1;
            self.skip_digits();
        }
        if matches!(self.peek(0), Some('e' | 'E')) {
            let sign = usize::from(matches!(self.peek(1), Some('+' | '-')));
            if self.digit_at(1 + sign) {
                is_float = true;
                self.index += 1 + sign;
                self.skip_digits();
            }
        }
        if self.peek(0).is_some_and(|c| is_ident_part(c) || c == '.') {
            return Err(syntax_error("invalid number", start));
        }
        let text = self.text_from(start);
        if !is_float {
            if text.len() > MAX_INT_DIGITS {
                return Err(syntax_error("number is too large", start));
            }
            return Ok(Literal::integer(false, &text));
        }
        match text.parse::<f64>() {
            Ok(value) if value.is_finite() => Ok(Literal::Float(value)),
            _ => Err(syntax_error("number is out of range", start)),
        }
    }

    fn read_word(&mut self) -> TokenKind {
        let start = self.index;
        while self.peek(0).is_some_and(is_ident_part) {
            self.index += 1;
        }
        let word = self.text_from(start);
        let upper = word.to_ascii_uppercase();
        if upper == "TRUE" || upper == "FALSE" {
            TokenKind::Boolean(upper == "TRUE")
        } else if let Some(keyword) = KEYWORDS.iter().find(|keyword| **keyword == upper) {
            TokenKind::Keyword(keyword)
        } else {
            TokenKind::Ident {
                name: word.to_ascii_lowercase(),
                quoted: false,
            }
        }
    }

    fn read_param(&mut self) -> Result<u32> {
        let start = self.index;
        self.index += 1;
        self.skip_digits();
        let digits = self.text_from(start + 1);
        if digits.is_empty() {
            return Err(syntax_error("expected a number after '$'", start));
        }
        let too_large = || syntax_error("parameter number is too large", start);
        if digits.len() > MAX_INT_DIGITS {
            return Err(too_large());
        }
        match Literal::integer(false, &digits) {
            Literal::Int(0) => Err(syntax_error("parameters are numbered from $1", start)),
            Literal::Int(number) => u32::try_from(number)
                .ok()
                .filter(|n| *n <= MAX_PARAM)
                .ok_or_else(too_large),
            _ => Err(too_large()),
        }
    }

    /// The longest operator wins, so `<=` is read before `<` and `->` before `-`.
    fn read_operator(&mut self, c: char) -> Result<TokenKind> {
        let start = self.index;
        let found = OPERATORS
            .iter()
            .chain(UNSUPPORTED_OPERATORS)
            .filter(|op| self.starts_with(op))
            .max_by_key(|op| op.len());
        let Some(&op) = found else {
            let message = format!("unexpected character {}", pytext::repr_str(&c.to_string()));
            return Err(syntax_error(message, start));
        };
        if UNSUPPORTED_OPERATORS.contains(&op) {
            let message = format!("{} is not supported", pytext::repr_str(op));
            return Err(unsupported_error(message, start));
        }
        self.index += op.len();
        Ok(TokenKind::Op(op))
    }
}

/// True for the keywords that a column name must be quoted to use.
pub(crate) fn is_reserved_keyword(upper: &str) -> bool {
    KEYWORDS.contains(&upper) && !NON_RESERVED_KEYWORDS.contains(&upper)
}

fn is_ident_start(c: char) -> bool {
    c == '_' || c.is_ascii_alphabetic()
}

fn is_ident_part(c: char) -> bool {
    c == '$' || is_ident_start(c) || c.is_ascii_digit()
}

/// The character offset and text of each statement in `sql`, up to and including its `;`.
///
/// The text after the last `;` comes last, and any of the texts may hold no statement. Text that
/// is not valid SQL is split too: reading the statement it belongs to reports the error.
pub(crate) fn split_statements(sql: &str) -> Vec<(usize, &str)> {
    let bytes = sql.as_bytes();
    let mut pieces = Vec::new();
    // Every mark is ASCII, so each cut falls on a character boundary.
    let (mut start, mut offset, mut at) = (0, 0, 0);
    while at < bytes.len() {
        match bytes[at] {
            b';' => {
                let piece = &sql[start..=at];
                pieces.push((offset, piece));
                offset += piece.chars().count();
                at += 1;
                start = at;
            }
            // A doubled quote reads as two strings side by side.
            quote @ (b'\'' | b'"') => {
                let close = bytes[at + 1..].iter().position(|b| *b == quote);
                at = close.map_or(bytes.len(), |found| at + found + 2);
            }
            b'-' if bytes.get(at + 1) == Some(&b'-') => {
                while at < bytes.len() && !matches!(bytes[at], b'\r' | b'\n') {
                    at += 1;
                }
            }
            b'/' if bytes.get(at + 1) == Some(&b'*') => {
                // An unterminated comment hides the rest of the text.
                at = block_comment_end(bytes, at).unwrap_or(bytes.len());
            }
            _ => at += 1,
        }
    }
    pieces.push((offset, &sql[start..]));
    pieces
}

/// The byte offset after the comment at `start`, if it is closed.
fn block_comment_end(bytes: &[u8], start: usize) -> Option<usize> {
    let (mut at, mut depth) = (start, 0);
    while at + 1 < bytes.len() {
        match &bytes[at..at + 2] {
            b"/*" => depth += 1,
            b"*/" => depth -= 1,
            _ => {
                at += 1;
                continue;
            }
        }
        at += 2;
        if depth == 0 {
            return Some(at);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(sql: &str) -> Vec<TokenKind> {
        let mut tokens = Lexer::tokenize(sql).unwrap();
        tokens.pop();
        tokens.into_iter().map(|token| token.kind).collect()
    }

    fn ident(name: &str, quoted: bool) -> TokenKind {
        TokenKind::Ident {
            name: name.into(),
            quoted,
        }
    }

    #[test]
    fn words() {
        assert_eq!(
            kinds("select SeLeCt"),
            vec![TokenKind::Keyword("SELECT"); 2]
        );
        assert_eq!(
            kinds("Score _x a1$"),
            [
                ident("score", false),
                ident("_x", false),
                ident("a1$", false)
            ]
        );
        assert_eq!(
            kinds(r#""Order" "a""b" "select" "preço""#),
            [
                ident("Order", true),
                ident("a\"b", true),
                ident("select", true),
                ident("preço", true),
            ]
        );
        assert_eq!(
            kinds("TRUE false"),
            [TokenKind::Boolean(true), TokenKind::Boolean(false)]
        );
        let text = |value: &str| TokenKind::Str(value.into());
        assert_eq!(
            kinds("'it''s' '' ''''"),
            [text("it's"), text(""), text("'")]
        );
    }

    #[test]
    fn numbers_and_parameters() {
        for (sql, value) in [
            ("42", Literal::Int(42)),
            ("1.5", Literal::Float(1.5)),
            (".5", Literal::Float(0.5)),
            ("2.", Literal::Float(2.0)),
            ("1e3", Literal::Float(1000.0)),
            ("1.e2", Literal::Float(100.0)),
            ("2.5E-2", Literal::Float(0.025)),
            ("1e-999", Literal::Float(0.0)),
            (
                "100000000000000000000",
                Literal::BigInt("100000000000000000000".into()),
            ),
        ] {
            assert_eq!(kinds(sql), [TokenKind::Number(value)], "{sql}");
        }
        assert_eq!(
            kinds("? $1 $12 $65535"),
            [None, Some(1), Some(12), Some(65535)].map(TokenKind::Param)
        );
    }

    #[test]
    fn comments_and_space_are_skipped() {
        let expected = [ident("a", false), ident("b", false)];
        for sql in [
            "a -- line\n/* block\n */ b -- trailing",
            "a -- comment\rb",
            "a /* x /* y */ z */ b /*/ c */",
            "a\u{1c}\u{1f}\u{a0}\u{2028}b",
        ] {
            assert_eq!(kinds(sql), expected, "{sql:?}");
        }
    }

    #[test]
    fn operators_take_the_longest_match() {
        let ops: Vec<_> = OPERATORS.iter().map(|op| TokenKind::Op(op)).collect();
        assert_eq!(kinds("<> != <= >= = < > ( ) , ; * . - +"), ops);
        assert_eq!(
            kinds("a<-1")[1..3],
            [TokenKind::Op("<"), TokenKind::Op("-")]
        );
        for (sql, op) in [
            ("a->b", "->"),
            ("a->>b", "->>"),
            ("a<@b", "<@"),
            ("a!~b", "!~"),
        ] {
            let error = Lexer::tokenize(sql).unwrap_err();
            assert_eq!(
                error.message,
                format!("'{op}' is not supported at position 1")
            );
            assert_eq!(error.code, Code::SqlUnsupported);
        }
        for op in UNSUPPORTED_OPERATORS {
            let error = Lexer::tokenize(&format!("a {op} b")).unwrap_err();
            assert_eq!(
                (error.code, error.position),
                (Code::SqlUnsupported, Some(2)),
                "{op}"
            );
        }
    }

    #[test]
    fn errors_count_characters() {
        let long_int = format!("a = {}", "9".repeat(5000));
        let long_param = format!("a = ${}", "0".repeat(5000));
        for (sql, position, message) in [
            ("a = 'abc", 4, "unterminated string"),
            ("'é' = 'it''s", 6, "unterminated string"),
            ("\"abc", 0, "unterminated identifier"),
            ("a /* x /* y */", 2, "unterminated comment"),
            ("a = @", 4, "unexpected character '@'"),
            ("a : b", 2, "unexpected character ':'"),
            ("a = $", 4, "expected a number after '$'"),
            ("a = $\u{b2}", 4, "expected a number after '$'"),
            ("a = $0", 4, "parameters are numbered from $1"),
            ("12abc", 0, "invalid number"),
            ("1.2.3", 0, "invalid number"),
            ("\"\"", 0, "zero-length quoted identifier"),
            ("a = 1\u{b2}", 5, "unexpected character '²'"),
            ("a = \u{661}", 4, "unexpected character '١'"),
            ("\u{17f}elect", 0, "unexpected character 'ſ'"),
            ("a = \u{1}", 4, "unexpected character '\\x01'"),
            (&long_int, 4, "number is too large"),
            (&long_param, 4, "parameter number is too large"),
            ("a = $65536", 4, "parameter number is too large"),
            (
                "a = $99999999999999999999",
                4,
                "parameter number is too large",
            ),
            ("a < 1e999", 4, "number is out of range"),
        ] {
            let error = Lexer::tokenize(sql).unwrap_err();
            assert_eq!(error.code, Code::SqlSyntax);
            assert_eq!(error.message, format!("{message} at position {position}"));
            assert_eq!(error.position, Some(position));
        }
    }

    #[test]
    fn splits_statements() {
        for (sql, texts) in [
            ("", &[""][..]),
            ("a; b;", &["a;", " b;", ""]),
            (";;a", &[";", ";", "a"]),
            ("a 'x;''y;' ; b", &["a 'x;''y;' ;", " b"]),
            ("a \"x;\"\"y;\" ; b", &["a \"x;\"\"y;\" ;", " b"]),
            ("a -- ; '\n; b", &["a -- ; '\n;", " b"]),
            ("a /* ; /* ' */ ; */ ; b", &["a /* ; /* ' */ ; */ ;", " b"]),
            ("a '--' ; b", &["a '--' ;", " b"]),
            ("a; b 'c; d", &["a;", " b 'c; d"]),
            ("a; b /* c; d", &["a;", " b /* c; d"]),
            ("é; ü;x", &["é;", " ü;", "x"]),
        ] {
            let pieces = split_statements(sql);
            assert_eq!(
                pieces.iter().map(|piece| piece.1).collect::<Vec<_>>(),
                texts,
                "{sql:?}"
            );
            let mut offset = 0;
            for (start, text) in pieces {
                assert_eq!(start, offset);
                offset += text.chars().count();
            }
        }
    }
}
