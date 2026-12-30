//! Recursive-descent SQL parser.
//!
//! Statement grammar (one statement, optionally followed by `;`):
//!
//! ```text
//! select     := "SELECT" ("*" | ident ("," ident)*) "FROM" table
//!               ["WHERE" expr] ["ORDER" "BY" order ("," order)*]
//!               ["LIMIT" (integer | param)]
//!             | "SELECT" function ("," function)*
//! order      := ident ["ASC" | "DESC"]
//! explain    := "EXPLAIN" ["ANALYZE"] select        (a select from a table)
//! create     := "CREATE" "TABLE" table "(" ident type ("," ident type)* ")"
//!               "ORDER" "BY" "(" ident ("," ident)* ")"    (no schema but public)
//! stream     := "CREATE" "STREAM" ident "INTO" table "FROM" string "ENGINE"
//!               (("KAFKA" | "RABBITMQ") options | "SQS" [options])
//!             | "CREATE" "STREAM" ["IF" "NOT" "EXISTS"] ident "INTO" table "FROM" table
//! options    := "(" option ("," option)* ")"
//! option     := ident "=" string
//! type       := "INT" | "INTEGER" | "BIGINT" | "FLOAT" | "REAL" | "DOUBLE" "PRECISION"
//!             | "TEXT" | "VARCHAR" ["(" integer ")"] | "BOOLEAN"
//! insert     := "INSERT" "INTO" table "(" ident ("," ident)* ")" "VALUES" row ("," row)*
//! row        := "(" value ("," value)* ")"
//! value      := literal | param | ("-" | "+") number
//! table      := [ident "."] ident
//! set        := "SET" ["SESSION" | "LOCAL"] name ("=" | "TO") setting ("," setting)*
//!             | "SET" ["SESSION" | "LOCAL"] "TIME" "ZONE" setting
//!             | "SET" ["SESSION" | "LOCAL"] "TRANSACTION" modes
//!             | "SET" "SESSION" "CHARACTERISTICS" "AS" "TRANSACTION" modes
//! setting    := ident | keyword | literal | ("-" | "+") number
//! literal    := number | string | "TRUE" | "FALSE"
//! name       := ident ("." ident)*
//! show       := "SHOW" (name | "ALL" | "TRANSACTION" "ISOLATION" "LEVEL" | "TIME" "ZONE")
//! begin      := "BEGIN" ["TRANSACTION" | "WORK"] [modes]
//! end        := ("COMMIT" | "ROLLBACK") ["TRANSACTION" | "WORK"]
//! deallocate := "DEALLOCATE" ["PREPARE"] (ident | "ALL")
//! modes      := mode ([","] mode)*
//! mode       := "ISOLATION" "LEVEL" level | "READ" ("ONLY" | "WRITE") | ["NOT"] "DEFERRABLE"
//! level      := "SERIALIZABLE" | "REPEATABLE" "READ" | "READ" ("COMMITTED" | "UNCOMMITTED")
//! ```
//!
//! Common SQL outside this grammar is `SQL_UNSUPPORTED`; the rest is a syntax error.
//!
//! Expression grammar, lowest precedence first:
//!
//! ```text
//! expr       := and_expr ("OR" and_expr)*
//! and_expr   := not_expr ("AND" not_expr)*
//! not_expr   := "NOT" not_expr | comparison
//! comparison := operand [("=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") operand]
//! operand    := literal | column | function | param | ("-" | "+") number | "(" expr ")"
//! function   := ["pg_catalog" "."] ("version" | "current_schema" | "current_database") "(" ")"
//!             | "current_user" | "session_user" | "current_schema" | "current_catalog"
//! ```
//!
//! Parameters are `?` or `$n`, not both in one statement. Parentheses and `NOT` nest at most
//! [`MAX_DEPTH`] deep.

use crate::error::{Code, Error, Result};
use crate::sql::ast::{
    BARE_FUNCTIONS, CALLED_FUNCTIONS, CompareOp, Expr, Literal, OrderItem, Select, Statement,
    StreamSource,
};
use crate::sql::lexer::{
    Lexer, NON_RESERVED_KEYWORDS, Token, TokenKind, syntax_error, unsupported_error,
};
use crate::sql::pytext;
use crate::types::ColumnType;

/// The deepest nesting of parentheses and `NOT`, which bounds every recursion over a tree.
pub(crate) const MAX_DEPTH: usize = 100;

const SUPPORTED_STATEMENTS: &[&str] = &[
    "SELECT", "EXPLAIN", "CREATE", "INSERT", "SET", "SHOW", "BEGIN", "COMMIT", "ROLLBACK",
];

/// SQL that pipedb recognises but does not run: lexer keywords, then words that reach the parser
/// as unquoted identifiers.
pub(crate) const UNSUPPORTED_STATEMENTS: &[&str] =
    &["ANALYZE", "DELETE", "DROP", "TABLE", "UPDATE", "VALUES"];
pub(crate) const UNSUPPORTED_STATEMENT_WORDS: &[&str] = &[
    "abort",
    "alter",
    "call",
    "checkpoint",
    "close",
    "cluster",
    "comment",
    "copy",
    "declare",
    "discard",
    "do",
    "end",
    "execute",
    "fetch",
    "grant",
    "listen",
    "load",
    "lock",
    "merge",
    "move",
    "notify",
    "prepare",
    "refresh",
    "reindex",
    "release",
    "reset",
    "revoke",
    "savepoint",
    "start",
    "truncate",
    "unlisten",
    "vacuum",
    "with",
];
pub(crate) const UNSUPPORTED_CLAUSES: &[&str] = &[
    "JOIN", "INNER", "LEFT", "RIGHT", "GROUP", "HAVING", "UNION", "OFFSET",
];
pub(crate) const UNSUPPORTED_CLAUSE_WORDS: &[&str] = &[
    "cross",
    "except",
    "fetch",
    "for",
    "full",
    "intersect",
    "natural",
    "tablesample",
    "window",
];
pub(crate) const PREDICATE_WORDS: &[&str] = &[
    "between", "collate", "ilike", "in", "is", "isnull", "like", "notnull", "similar",
];
pub(crate) const TABLE_CONSTRAINT_WORDS: &[&str] = &[
    "check",
    "constraint",
    "foreign",
    "like",
    "primary",
    "unique",
];
pub(crate) const COLUMN_CONSTRAINT_WORDS: &[&str] = &[
    "check",
    "collate",
    "constraint",
    "default",
    "generated",
    "primary",
    "references",
    "unique",
];
pub(crate) const TABLE_OPTION_WORDS: &[&str] = &[
    "engine",
    "inherits",
    "partition",
    "tablespace",
    "using",
    "with",
];
/// The Stream Engines, in lower case.
const STREAM_ENGINES: &[&str] = &["kafka", "rabbitmq", "sqs"];
/// Those that need no options.
const ENGINES_WITHOUT_OPTIONS: &[&str] = &["sqs"];
const COMPARISON_OPS: &[&str] = &["=", "<>", "!=", "<", "<=", ">", ">="];
const ISOLATION_LEVELS: &[&[&str]] = &[
    &["serializable"],
    &["repeatable", "read"],
    &["read", "committed"],
    &["read", "uncommitted"],
];

#[derive(Debug, Clone, Copy, PartialEq)]
enum ParamStyle {
    Qmark,
    Numeric,
}

/// A cursor over the tokens of one SQL text.
pub(crate) struct Parser {
    tokens: Vec<Token>,
    index: usize,
    depth: usize,
    param_style: Option<ParamStyle>,
    next_qmark: u32,
}

impl Parser {
    pub(crate) fn new(sql: &str) -> Result<Self> {
        Ok(Self {
            tokens: Lexer::tokenize(sql)?,
            index: 0,
            depth: 0,
            param_style: None,
            next_qmark: 1,
        })
    }

    /// The character offset of the current token.
    pub(crate) fn position(&self) -> usize {
        self.current().pos
    }

    // -- token helpers ------------------------------------------------------------------

    fn current(&self) -> &Token {
        &self.tokens[self.index]
    }

    /// The token after the current one.
    fn following(&self) -> &Token {
        &self.tokens[(self.index + 1).min(self.tokens.len() - 1)]
    }

    fn advance(&mut self) {
        if !self.at_eof() {
            self.index += 1;
        }
    }

    /// Moves the current number, string or boolean out of its token and steps past it, so a
    /// large text is not copied. Nothing reads a token after the parser has passed it.
    fn take_literal(&mut self) -> Option<Literal> {
        let literal = match &mut self.tokens[self.index].kind {
            TokenKind::Number(value) => std::mem::replace(value, Literal::Int(0)),
            TokenKind::Str(value) => Literal::Str(std::mem::take(value)),
            TokenKind::Boolean(value) => Literal::Bool(*value),
            _ => return None,
        };
        self.advance();
        Some(literal)
    }

    fn at_eof(&self) -> bool {
        self.current().kind == TokenKind::Eof
    }

    fn at_keyword(&self, words: &[&str]) -> bool {
        is_keyword(self.current(), words)
    }

    fn at_op(&self, op: &str) -> bool {
        is_op(self.current(), &[op])
    }

    fn at_comparison(&self) -> bool {
        is_op(self.current(), COMPARISON_OPS)
    }

    /// True at one of these unquoted words that the lexer does not reserve, such as TO.
    fn at_word(&self, words: &[&str]) -> bool {
        is_word(self.current(), words)
    }

    /// The current word or keyword, upper-cased.
    fn upper(&self) -> String {
        match &self.current().kind {
            TokenKind::Keyword(word) => (*word).into(),
            TokenKind::Ident { name, .. } => name.to_ascii_uppercase(),
            _ => String::new(),
        }
    }

    fn error_at(&self, message: &str, token: &Token) -> Error {
        syntax_error(format!("{message}, found {}", describe(token)), token.pos)
    }

    fn error(&self, message: &str) -> Error {
        self.error_at(message, self.current())
    }

    #[cfg_attr(test, track_caller)]
    fn unsupported(&self, message: impl std::fmt::Display) -> Error {
        unsupported_error(message, self.position())
    }

    /// The error for an unsupported keyword or word at the current token.
    #[cfg_attr(test, track_caller)]
    fn not_supported(&self) -> Error {
        self.unsupported(format!("{} is not supported", self.upper()))
    }

    /// Count one more level of nesting at the current token; pair with `leave`.
    fn enter(&mut self) -> Result<()> {
        if self.depth == MAX_DEPTH {
            return Err(syntax_error(
                "expression is nested too deeply",
                self.position(),
            ));
        }
        self.depth += 1;
        Ok(())
    }

    fn leave(&mut self) {
        self.depth -= 1;
    }

    fn expect_end(&self) -> Result<()> {
        if !self.at_eof() {
            return Err(self.error("expected end of input"));
        }
        Ok(())
    }

    fn expect_keyword(&mut self, word: &str) -> Result<()> {
        if !self.at_keyword(&[word]) {
            return Err(self.error(&format!("expected {word}")));
        }
        self.advance();
        Ok(())
    }

    /// Returns the position of the operator.
    fn expect_op(&mut self, op: &str) -> Result<usize> {
        if !self.at_op(op) {
            return Err(self.error(&format!("expected {}", pytext::repr_str(op))));
        }
        let position = self.position();
        self.advance();
        Ok(position)
    }

    fn expect_word(&mut self, word: &str) -> Result<()> {
        if !self.at_word(&[word]) {
            return Err(self.error(&format!("expected {}", word.to_ascii_uppercase())));
        }
        self.advance();
        Ok(())
    }

    fn expect_ident(&mut self, what: &str) -> Result<String> {
        let name = self.expect_name(what)?;
        if self.at_op(".") {
            return Err(self.unsupported("qualified names are not supported"));
        }
        Ok(name)
    }

    fn expect_name(&mut self, what: &str) -> Result<String> {
        if self.at_word(BARE_FUNCTIONS) {
            let word = self.upper().to_ascii_lowercase();
            let message = format!("{word} is reserved; quote it to use it as a name");
            return Err(syntax_error(message, self.position()));
        }
        if self.at_keyword(NON_RESERVED_KEYWORDS) {
            let name = self.upper().to_ascii_lowercase();
            self.advance();
            return Ok(name);
        }
        match &self.current().kind {
            TokenKind::Ident { name, .. } => {
                let name = name.clone();
                self.advance();
                Ok(name)
            }
            _ => Err(self.error(&format!("expected {what}"))),
        }
    }

    /// A table name, with its schema or `None` if unqualified.
    fn expect_table(&mut self) -> Result<(Option<String>, String)> {
        let name = self.expect_name("a table name")?;
        if !self.at_op(".") {
            return Ok((None, name));
        }
        self.advance();
        Ok((Some(name), self.expect_ident("a table name")?))
    }

    fn parse_ident_list(&mut self, what: &str) -> Result<Vec<String>> {
        let mut names = vec![self.expect_ident(what)?];
        while self.at_op(",") {
            self.advance();
            names.push(self.expect_ident(what)?);
        }
        Ok(names)
    }

    // -- statements ---------------------------------------------------------------------

    /// Parse one statement, an optional `;` and the end of input.
    pub(crate) fn parse_statement(&mut self) -> Result<Statement> {
        let statement = if self.at_keyword(&["SELECT"]) {
            self.parse_select()?
        } else if self.at_keyword(&["EXPLAIN"]) {
            self.parse_explain()?
        } else if self.at_keyword(&["CREATE"]) {
            self.parse_create()?
        } else if self.at_keyword(&["INSERT"]) {
            self.parse_insert()?
        } else if self.at_keyword(&["SET"]) {
            self.parse_set()?
        } else if self.at_keyword(&["SHOW"]) {
            self.parse_show()?
        } else if self.at_keyword(&["BEGIN", "COMMIT", "ROLLBACK"]) {
            self.parse_transaction()?
        } else if self.at_word(&["deallocate"]) {
            self.parse_deallocate()?
        } else if self.at_keyword(UNSUPPORTED_STATEMENTS)
            || self.at_word(UNSUPPORTED_STATEMENT_WORDS)
        {
            return Err(self.not_supported());
        } else {
            return Err(self.error("expected a statement"));
        };
        if self.at_op(";") {
            self.advance();
        }
        self.expect_end()?;
        Ok(statement)
    }

    fn parse_explain(&mut self) -> Result<Statement> {
        self.expect_keyword("EXPLAIN")?;
        let analyze = self.at_keyword(&["ANALYZE"]);
        if analyze {
            self.advance();
        }
        if self.at_op("(") {
            return Err(self.unsupported("parentheses after EXPLAIN are not supported"));
        }
        if self.at_word(&["verbose"]) {
            return Err(self.unsupported("EXPLAIN VERBOSE is not supported"));
        }
        if self.at_keyword(&["SELECT"]) {
            let start = self.position();
            return match self.parse_select()? {
                Statement::Select(query) => Ok(Statement::Explain { query, analyze }),
                _ => Err(unsupported_error(
                    "EXPLAIN needs a SELECT from a table",
                    start,
                )),
            };
        }
        if self.at_keyword(SUPPORTED_STATEMENTS)
            || self.at_keyword(UNSUPPORTED_STATEMENTS)
            || self.at_word(UNSUPPORTED_STATEMENT_WORDS)
        {
            return Err(self.unsupported("EXPLAIN supports only SELECT"));
        }
        Err(self.error("expected SELECT"))
    }

    /// A `Select`, or `SelectFunctions` for one without a table.
    fn parse_select(&mut self) -> Result<Statement> {
        self.expect_keyword("SELECT")?;
        if self.at_keyword(&["DISTINCT", "ALL"]) {
            return Err(self.unsupported(format!("SELECT {} is not supported", self.upper())));
        }
        if self.at_function() {
            return self.parse_select_functions();
        }
        let columns = if self.at_op("*") {
            self.advance();
            if self.at_op(",") {
                return Err(self.unsupported("selecting '*' with other columns is not supported"));
            }
            None
        } else {
            Some(self.parse_select_list()?)
        };
        self.expect_keyword("FROM")?;
        if self.at_op("(") {
            return Err(self.unsupported("subqueries are not supported"));
        }
        let (schema, table) = self.expect_table()?;
        if self.at_op("(") {
            return Err(self.unsupported("functions are not supported"));
        }
        if self.at_op(",") {
            return Err(self.unsupported("selecting from several tables is not supported"));
        }
        self.reject_unsupported_clause()?;
        if self.at_keyword(&["AS"]) || matches!(self.current().kind, TokenKind::Ident { .. }) {
            return Err(self.unsupported("table aliases are not supported"));
        }
        let mut condition = None;
        if self.at_keyword(&["WHERE"]) {
            self.advance();
            condition = Some(self.parse_expr()?);
        }
        self.reject_unsupported_clause()?;
        let mut order_by = Vec::new();
        if self.at_keyword(&["ORDER"]) {
            self.advance();
            self.expect_keyword("BY")?;
            order_by = self.parse_order_by()?;
        }
        self.reject_unsupported_clause()?;
        let mut limit = None;
        if self.at_keyword(&["LIMIT"]) {
            self.advance();
            limit = Some(self.parse_limit()?);
        }
        self.reject_unsupported_clause()?;
        Ok(Statement::Select(Select {
            table,
            columns,
            condition,
            order_by,
            limit,
            schema,
        }))
    }

    fn parse_select_functions(&mut self) -> Result<Statement> {
        const ONLY: &str = "only functions and column names can be selected";
        let mut functions = vec![self.parse_function()?];
        loop {
            self.reject_expression(ONLY)?;
            if self.at_keyword(&["AS"]) || matches!(self.current().kind, TokenKind::Ident { .. }) {
                return Err(self.unsupported("column aliases are not supported"));
            }
            if !self.at_op(",") {
                break;
            }
            self.advance();
            if !self.at_function() {
                let start = self.position();
                self.parse_plain_column(ONLY)?;
                let message = "selecting functions with columns is not supported";
                return Err(unsupported_error(message, start));
            }
            functions.push(self.parse_function()?);
        }
        if self.at_keyword(&["FROM", "WHERE", "ORDER", "LIMIT"]) {
            return Err(self.unsupported("selecting functions from a table is not supported"));
        }
        self.reject_unsupported_clause()?;
        Ok(Statement::SelectFunctions(functions))
    }

    fn at_function(&self) -> bool {
        if self.at_word(BARE_FUNCTIONS) {
            return true;
        }
        let mut name = self.index;
        if self.at_word(&["pg_catalog"]) && is_op(self.following(), &["."]) {
            name += 2;
        }
        is_word(&self.tokens[name], CALLED_FUNCTIONS) && is_op(&self.tokens[name + 1], &["("])
    }

    /// The name of the function at the current token, which `at_function` accepted.
    fn parse_function(&mut self) -> Result<String> {
        if self.at_word(&["pg_catalog"]) {
            self.advance();
            self.advance();
        }
        let name = self.upper().to_ascii_lowercase();
        self.advance();
        if CALLED_FUNCTIONS.contains(&name.as_str()) && self.at_op("(") {
            self.advance();
            self.expect_op(")")?;
        }
        Ok(name)
    }

    fn parse_select_list(&mut self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        loop {
            names.push(self.parse_plain_column("only column names can be selected")?);
            if self.at_keyword(&["AS"]) || matches!(self.current().kind, TokenKind::Ident { .. }) {
                return Err(self.unsupported("column aliases are not supported"));
            }
            if !self.at_op(",") {
                return Ok(names);
            }
            self.advance();
        }
    }

    /// A column name; any other expression is unsupported, reported as `message`.
    fn parse_plain_column(&mut self, message: &str) -> Result<String> {
        if matches!(
            self.current().kind,
            TokenKind::Number(_) | TokenKind::Str(_) | TokenKind::Boolean(_) | TokenKind::Param(_)
        ) || is_op(self.current(), &["-", "+", "("])
            || self.at_keyword(&["NULL", "NOT"])
            || self.at_function()
        {
            return Err(self.unsupported(message));
        }
        let name = self.expect_ident("a column name")?;
        if self.at_op("(") {
            return Err(self.unsupported("functions are not supported"));
        }
        self.reject_expression(message)?;
        Ok(name)
    }

    /// Reject an operator after a plain column or function, reported as `message`.
    fn reject_expression(&self, message: &str) -> Result<()> {
        if self.at_comparison() || self.at_keyword(&["AND", "OR"]) {
            return Err(self.unsupported(message));
        }
        self.reject_unsupported_operator()
    }

    fn parse_order_by(&mut self) -> Result<Vec<OrderItem>> {
        let mut items = Vec::new();
        loop {
            let column = self.parse_plain_column("ORDER BY takes only column names")?;
            let mut descending = false;
            if self.at_keyword(&["ASC", "DESC"]) {
                descending = self.at_keyword(&["DESC"]);
                self.advance();
            }
            if self.at_word(&["nulls", "using"]) {
                return Err(self.not_supported());
            }
            items.push(OrderItem { column, descending });
            if !self.at_op(",") {
                return Ok(items);
            }
            self.advance();
        }
    }

    fn parse_limit(&mut self) -> Result<Expr> {
        let at = self.index;
        match self.current().kind {
            TokenKind::Param(number) => {
                self.advance();
                Ok(Expr::Param(self.param_index(number, at)?))
            }
            TokenKind::Keyword("ALL") => Err(self.unsupported("LIMIT ALL is not supported")),
            TokenKind::Number(Literal::Int(_) | Literal::BigInt(_)) => {
                let count = self.take_literal();
                Ok(Expr::Literal(count.unwrap_or(Literal::Int(0))))
            }
            _ => Err(self.error("expected a non-negative integer after LIMIT")),
        }
    }

    fn reject_unsupported_clause(&self) -> Result<()> {
        if self.at_keyword(UNSUPPORTED_CLAUSES) || self.at_word(UNSUPPORTED_CLAUSE_WORDS) {
            return Err(self.not_supported());
        }
        Ok(())
    }

    fn parse_create(&mut self) -> Result<Statement> {
        self.expect_keyword("CREATE")?;
        if self.at_word(&["stream"]) {
            return self.parse_create_stream();
        }
        if !self.at_keyword(&["TABLE"]) {
            return Err(self.unsupported("only CREATE TABLE and CREATE STREAM are supported"));
        }
        self.advance();
        if self.at_word(&["if"]) && is_keyword(self.following(), &["NOT"]) {
            return Err(self.unsupported("IF NOT EXISTS is not supported"));
        }
        let start = self.position();
        let (schema, table) = self.expect_table()?;
        if let Some(schema) = schema.as_deref().filter(|schema| *schema != "public") {
            let schema = pytext::repr_str(schema);
            let message = format!("CREATE TABLE in schema {schema} is not supported");
            return Err(unsupported_error(message, start));
        }
        if self.at_keyword(&["AS"]) {
            return Err(self.unsupported("CREATE TABLE AS is not supported"));
        }
        self.expect_op("(")?;
        let mut columns = vec![self.parse_column_def()?];
        while self.at_op(",") {
            self.advance();
            columns.push(self.parse_column_def()?);
        }
        self.expect_op(")")?;
        self.reject_table_option()?;
        self.expect_keyword("ORDER")?;
        self.expect_keyword("BY")?;
        self.expect_op("(")?;
        let sort_key = self.parse_ident_list("a column name")?;
        self.expect_op(")")?;
        self.reject_table_option()?;
        Ok(Statement::CreateTable {
            table,
            columns,
            sort_key,
            schema,
        })
    }

    fn parse_create_stream(&mut self) -> Result<Statement> {
        self.expect_word("stream")?;
        let condition = self.position();
        let if_not_exists = self.at_word(&["if"]) && is_keyword(self.following(), &["NOT"]);
        if if_not_exists {
            self.advance();
            self.advance();
            self.expect_word("exists")?;
        }
        let name = self.expect_ident("a stream name")?;
        self.expect_keyword("INTO")?;
        let (schema, table) = self.expect_stream_table()?;
        self.expect_keyword("FROM")?;
        if matches!(self.current().kind, TokenKind::Ident { .. }) {
            let (source_schema, source) = self.expect_stream_table()?;
            return Ok(Statement::CreateStream {
                name,
                table,
                schema,
                source: StreamSource::Table {
                    name: source,
                    schema: source_schema,
                    if_not_exists,
                },
            });
        }
        if if_not_exists {
            let message = "IF NOT EXISTS is supported only for a Stream from a Table";
            return Err(unsupported_error(message, condition));
        }
        let source = self.expect_string("a Table, or a broker's source as text in quotes")?;
        self.expect_word("engine")?;
        let engine = match &self.current().kind {
            TokenKind::Ident {
                name,
                quoted: false,
            } => name.to_ascii_lowercase(),
            _ => return Err(self.error("expected an engine name")),
        };
        if !STREAM_ENGINES.contains(&engine.as_str()) {
            let engine = self.upper();
            return Err(self.unsupported(format!("ENGINE {engine} is not supported")));
        }
        self.advance();
        let mut options = Vec::new();
        if self.at_op("(") || !ENGINES_WITHOUT_OPTIONS.contains(&engine.as_str()) {
            self.expect_op("(")?;
            options.push(self.parse_stream_option()?);
            while self.at_op(",") {
                self.advance();
                options.push(self.parse_stream_option()?);
            }
            self.expect_op(")")?;
        }
        Ok(Statement::CreateStream {
            name,
            table,
            schema,
            source: StreamSource::Broker {
                name: source,
                engine,
                options,
            },
        })
    }

    /// A Table that a Stream reads or fills, with its schema if one is given.
    fn expect_stream_table(&mut self) -> Result<(Option<String>, String)> {
        let start = self.position();
        let (schema, table) = self.expect_table()?;
        if let Some(schema) = schema.as_deref().filter(|schema| *schema != "public") {
            let schema = pytext::repr_str(schema);
            let message = format!("CREATE STREAM in schema {schema} is not supported");
            return Err(unsupported_error(message, start));
        }
        Ok((schema, table))
    }

    fn parse_stream_option(&mut self) -> Result<(String, String)> {
        let name = self.expect_ident("an option name")?;
        self.expect_op("=")?;
        let value = self.expect_string("the option's value, as text in quotes")?;
        Ok((name, value))
    }

    fn expect_string(&mut self, what: &str) -> Result<String> {
        if !matches!(self.current().kind, TokenKind::Str(_)) {
            return Err(self.error(&format!("expected {what}")));
        }
        match self.take_literal() {
            Some(Literal::Str(text)) => Ok(text),
            _ => Err(self.error(&format!("expected {what}"))),
        }
    }

    fn reject_table_option(&self) -> Result<()> {
        if self.at_keyword(&["AS", "ON"]) || self.at_word(TABLE_OPTION_WORDS) {
            return Err(self.not_supported());
        }
        Ok(())
    }

    fn parse_column_def(&mut self) -> Result<(String, String)> {
        if self.at_word(TABLE_CONSTRAINT_WORDS) {
            return Err(self.unsupported("table constraints are not supported"));
        }
        let name = self.expect_ident("a column name")?;
        let column_type = self.parse_type()?;
        if self.at_keyword(&["NOT", "NULL"]) || self.at_word(COLUMN_CONSTRAINT_WORDS) {
            return Err(self.unsupported("column constraints are not supported"));
        }
        Ok((name, column_type.name().into()))
    }

    fn parse_type(&mut self) -> Result<ColumnType> {
        let TokenKind::Ident { name, quoted } = self.current().kind.clone() else {
            return Err(self.error("expected a type name"));
        };
        self.advance();
        let unknown = |note: &str| {
            let message = format!("Unknown column type {}{note}", pytext::repr_str(&name));
            Error::new(Code::SchemaInvalid, message)
        };
        if quoted {
            return Err(unknown("; type names are not quoted"));
        }
        if name == "double" && self.at_word(&["precision"]) {
            self.advance();
            return Ok(ColumnType::Float);
        }
        let column_type = match name.as_str() {
            "int" | "integer" | "bigint" => ColumnType::Int,
            "float" | "real" => ColumnType::Float,
            "text" | "varchar" => ColumnType::Str,
            "boolean" => ColumnType::Bool,
            _ => return Err(unknown("")),
        };
        if name == "varchar" && self.at_op("(") {
            self.advance();
            let is_length = matches!(
                self.current().kind,
                TokenKind::Number(Literal::Int(_) | Literal::BigInt(_))
            );
            if !is_length {
                return Err(self.error("expected a length"));
            }
            self.advance();
            self.expect_op(")")?;
        }
        Ok(column_type)
    }

    fn parse_insert(&mut self) -> Result<Statement> {
        self.expect_keyword("INSERT")?;
        self.expect_keyword("INTO")?;
        let (schema, table) = self.expect_table()?;
        self.reject_insert_source()?;
        if self.at_keyword(&["AS"]) {
            return Err(self.unsupported("table aliases are not supported"));
        }
        if self.at_keyword(&["VALUES"]) {
            return Err(self.unsupported("INSERT without a column list is not supported"));
        }
        self.expect_op("(")?;
        self.reject_insert_source()?;
        let columns = self.parse_ident_list("a column name")?;
        self.expect_op(")")?;
        self.reject_insert_source()?;
        self.expect_keyword("VALUES")?;
        let mut rows = vec![self.parse_row(columns.len())?];
        while self.at_op(",") {
            self.advance();
            rows.push(self.parse_row(columns.len())?);
        }
        if self.at_keyword(&["ON"]) || self.at_word(&["returning"]) {
            return Err(self.not_supported());
        }
        Ok(Statement::Insert {
            table,
            columns,
            rows,
            schema,
        })
    }

    fn reject_insert_source(&self) -> Result<()> {
        if self.at_keyword(&["SELECT"]) || self.at_word(&["with"]) {
            return Err(self.unsupported("INSERT ... SELECT is not supported"));
        }
        if self.at_word(&["default", "overriding"])
            && !matches!(self.following().kind, TokenKind::Op(_))
        {
            return Err(self.not_supported());
        }
        Ok(())
    }

    fn parse_row(&mut self, width: usize) -> Result<Vec<Expr>> {
        let start = self.expect_op("(")?;
        let mut values = vec![self.parse_value()?];
        while self.at_op(",") {
            self.advance();
            values.push(self.parse_value()?);
        }
        self.expect_op(")")?;
        if values.len() != width {
            let count = values.len();
            let message = format!("row has {count} values but {width} columns were named");
            return Err(syntax_error(message, start));
        }
        Ok(values)
    }

    fn parse_value(&mut self) -> Result<Expr> {
        const NO_EXPRESSIONS: &str = "expressions are not supported in VALUES";
        let at = self.index;
        if self.at_word(&["default"]) {
            return Err(self.not_supported());
        }
        if self.at_op("(") || self.at_keyword(&["NOT"]) || self.at_function() {
            return Err(self.unsupported(NO_EXPRESSIONS));
        }
        let value = self.parse_operand()?;
        if !matches!(value, Expr::Literal(_) | Expr::Param(_)) {
            return Err(self.error_at("expected a constant or parameter", &self.tokens[at]));
        }
        if self.at_comparison() || self.at_keyword(&["AND", "OR"]) {
            return Err(self.unsupported(NO_EXPRESSIONS));
        }
        self.reject_unsupported_operator()?;
        Ok(value)
    }

    fn parse_set(&mut self) -> Result<Statement> {
        self.expect_keyword("SET")?;
        let mut local = false;
        if self.at_word(&["session", "local"]) && !self.at_assigned_name() {
            local = self.at_word(&["local"]);
            self.advance();
            if !local && self.at_word(&["characteristics"]) && !self.at_assigned_name() {
                self.advance();
                self.expect_keyword("AS")?;
                self.expect_word("transaction")?;
                let modes = self.parse_transaction_modes()?;
                return Ok(Statement::SetTransaction {
                    modes,
                    session: true,
                });
            }
        }
        if !self.at_assigned_name() {
            if self.at_word(&["transaction"]) {
                self.advance();
                if self.at_word(&["snapshot"]) {
                    return Err(self.not_supported());
                }
                let modes = self.parse_transaction_modes()?;
                return Ok(Statement::SetTransaction {
                    modes,
                    session: false,
                });
            }
            if self.accept_time_zone() {
                if self.at_word(&["interval"]) {
                    return Err(self.not_supported());
                }
                let values = vec![self.parse_setting_value()?];
                return Ok(Statement::Set {
                    name: "timezone".into(),
                    values,
                    local,
                });
            }
            if self.at_word(&["authorization", "constraints", "names", "role", "schema"]) {
                return Err(self.unsupported(format!("SET {} is not supported", self.upper())));
            }
        }
        let name = self.parse_setting_name()?;
        if !(self.at_op("=") || self.at_word(&["to"])) {
            return Err(self.error("expected '=' or TO"));
        }
        self.advance();
        let mut values = vec![self.parse_setting_value()?];
        while self.at_op(",") {
            self.advance();
            values.push(self.parse_setting_value()?);
        }
        Ok(Statement::Set {
            name,
            values,
            local,
        })
    }

    /// True when the current word is itself a setting name, as in `SET session = 1`.
    fn at_assigned_name(&self) -> bool {
        is_word(self.following(), &["to"]) || is_op(self.following(), &["=", "."])
    }

    fn accept_time_zone(&mut self) -> bool {
        if self.at_word(&["time"]) && is_word(self.following(), &["zone"]) {
            self.advance();
            self.advance();
            return true;
        }
        false
    }

    fn parse_setting_value(&mut self) -> Result<Literal> {
        match &self.current().kind {
            TokenKind::Ident { name, .. } => {
                let name = name.clone();
                self.advance();
                Ok(Literal::Str(name))
            }
            // Such as ON.
            &TokenKind::Keyword(word) => {
                self.advance();
                Ok(Literal::Str(word.to_ascii_lowercase()))
            }
            TokenKind::Number(_)
            | TokenKind::Str(_)
            | TokenKind::Boolean(_)
            | TokenKind::Op("-" | "+") => match self.parse_operand()? {
                Expr::Literal(value) => Ok(value),
                _ => Err(self.error("expected a value")),
            },
            _ => Err(self.error("expected a value")),
        }
    }

    /// Settings may be dotted (`SET my.option = 1`); keep the name as text.
    fn parse_setting_name(&mut self) -> Result<String> {
        let mut name = self.setting_word()?;
        while self.at_op(".") {
            self.advance();
            name.push('.');
            name.push_str(&self.setting_word()?);
        }
        Ok(name)
    }

    fn setting_word(&mut self) -> Result<String> {
        let TokenKind::Ident { name, .. } = self.current().kind.clone() else {
            return Err(self.error("expected a setting name"));
        };
        self.advance();
        Ok(name)
    }

    fn parse_transaction(&mut self) -> Result<Statement> {
        let word = self.upper();
        self.advance();
        if self.at_word(&["transaction", "work"]) {
            self.advance();
        }
        if word == "BEGIN" {
            let modes = if self.at_eof() || self.at_op(";") {
                Vec::new()
            } else {
                self.parse_transaction_modes()?
            };
            return Ok(Statement::Begin(modes));
        }
        if self.at_keyword(&["AND"]) || self.at_word(&["prepared", "to"]) {
            let rest = self.upper();
            return Err(self.unsupported(format!("{word} {rest} is not supported")));
        }
        Ok(if word == "COMMIT" {
            Statement::Commit
        } else {
            Statement::Rollback
        })
    }

    fn parse_transaction_modes(&mut self) -> Result<Vec<String>> {
        let mut modes = vec![self.parse_transaction_mode()?];
        while !self.at_eof() && !self.at_op(";") {
            if self.at_op(",") {
                self.advance();
            }
            modes.push(self.parse_transaction_mode()?);
        }
        Ok(modes)
    }

    fn parse_transaction_mode(&mut self) -> Result<String> {
        if self.at_word(&["isolation"]) {
            self.advance();
            self.expect_word("level")?;
            for level in ISOLATION_LEVELS {
                if self.at_word(&level[..1])
                    && (level.len() == 1 || is_word(self.following(), &level[1..]))
                {
                    for _ in *level {
                        self.advance();
                    }
                    return Ok(format!("isolation level {}", level.join(" ")));
                }
            }
            return Err(self.error("expected an isolation level"));
        }
        if self.at_word(&["read"]) && is_word(self.following(), &["only", "write"]) {
            self.advance();
            let mode = format!("read {}", self.upper().to_ascii_lowercase());
            self.advance();
            return Ok(mode);
        }
        if self.at_word(&["deferrable"]) {
            self.advance();
            return Ok("deferrable".into());
        }
        if self.at_keyword(&["NOT"]) && is_word(self.following(), &["deferrable"]) {
            self.advance();
            self.advance();
            return Ok("not deferrable".into());
        }
        Err(self.error("expected a transaction mode"))
    }

    fn parse_show(&mut self) -> Result<Statement> {
        self.expect_keyword("SHOW")?;
        if self.at_keyword(&["ALL"]) {
            self.advance();
            return Ok(Statement::Show("all".into()));
        }
        if self.at_word(&["transaction"]) && is_word(self.following(), &["isolation"]) {
            self.advance();
            self.advance();
            self.expect_word("level")?;
            return Ok(Statement::Show("transaction_isolation".into()));
        }
        if self.accept_time_zone() {
            return Ok(Statement::Show("timezone".into()));
        }
        Ok(Statement::Show(self.parse_setting_name()?))
    }

    fn parse_deallocate(&mut self) -> Result<Statement> {
        self.expect_word("deallocate")?;
        // As in Postgres, PREPARE is the statement's name if nothing follows it.
        let at_end = self.following().kind == TokenKind::Eof || is_op(self.following(), &[";"]);
        if self.at_word(&["prepare"]) && !at_end {
            self.advance();
        }
        if self.at_keyword(&["ALL"]) {
            self.advance();
            return Ok(Statement::Deallocate(None));
        }
        Ok(Statement::Deallocate(Some(
            self.expect_ident("a prepared statement name")?,
        )))
    }

    // -- expressions --------------------------------------------------------------------

    pub(crate) fn parse_expr(&mut self) -> Result<Expr> {
        let first = self.parse_and()?;
        if !self.at_keyword(&["OR"]) {
            return Ok(first);
        }
        let mut operands = match first {
            Expr::Or(operands) => operands,
            other => vec![other],
        };
        while self.at_keyword(&["OR"]) {
            self.advance();
            operands.push(self.parse_and()?);
        }
        Ok(Expr::Or(operands))
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let first = self.parse_not()?;
        if !self.at_keyword(&["AND"]) {
            return Ok(first);
        }
        let mut operands = match first {
            Expr::And(operands) => operands,
            other => vec![other],
        };
        while self.at_keyword(&["AND"]) {
            self.advance();
            operands.push(self.parse_not()?);
        }
        Ok(Expr::And(operands))
    }

    fn parse_not(&mut self) -> Result<Expr> {
        if self.at_keyword(&["NOT"]) {
            self.enter()?;
            self.advance();
            let operand = self.parse_not()?;
            self.leave();
            return Ok(Expr::Not(Box::new(operand)));
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let left = self.parse_operand()?;
        self.reject_unsupported_operator()?;
        let TokenKind::Op(text) = self.current().kind else {
            return Ok(left);
        };
        let Some(op) = CompareOp::parse(text) else {
            return Ok(left);
        };
        self.advance();
        let right = self.parse_operand()?;
        self.reject_unsupported_operator()?;
        if self.at_comparison() {
            return Err(self.error("comparisons cannot be chained; use AND"));
        }
        Ok(Expr::Comparison(op, Box::new(left), Box::new(right)))
    }

    /// Reject arithmetic and predicates such as `IS NULL` after an operand.
    fn reject_unsupported_operator(&self) -> Result<()> {
        if is_op(self.current(), &["+", "-", "*"]) {
            return Err(self.unsupported("arithmetic is not supported"));
        }
        if self.at_word(PREDICATE_WORDS) {
            return Err(self.not_supported());
        }
        if self.at_keyword(&["NOT"]) && is_word(self.following(), PREDICATE_WORDS) {
            let TokenKind::Ident { name, .. } = &self.following().kind else {
                return Ok(());
            };
            let message = format!("NOT {} is not supported", name.to_ascii_uppercase());
            return Err(self.unsupported(message));
        }
        Ok(())
    }

    fn parse_operand(&mut self) -> Result<Expr> {
        if let Some(literal) = self.take_literal() {
            return Ok(Expr::Literal(literal));
        }
        let at = self.index;
        if self.at_keyword(&["NULL"]) {
            return Err(self.not_supported());
        }
        if self.at_function() {
            return Ok(Expr::Function(self.parse_function()?));
        }
        if matches!(self.current().kind, TokenKind::Ident { .. })
            || self.at_keyword(NON_RESERVED_KEYWORDS)
        {
            let name = self.expect_ident("a column name")?;
            if self.at_op("(") {
                return Err(self.unsupported("functions are not supported"));
            }
            return Ok(Expr::Column(name));
        }
        if let TokenKind::Param(number) = self.current().kind {
            self.advance();
            return Ok(Expr::Param(self.param_index(number, at)?));
        }
        if let TokenKind::Op(sign @ ("-" | "+")) = self.current().kind {
            self.advance();
            let TokenKind::Number(value) = self.current().kind.clone() else {
                let sign = pytext::repr_str(sign);
                return Err(self.error(&format!("expected a number after {sign}")));
            };
            self.advance();
            return Ok(Expr::Literal(if sign == "-" {
                value.negated()
            } else {
                value
            }));
        }
        if self.at_op("(") {
            if is_keyword(self.following(), &["SELECT"]) {
                return Err(self.unsupported("subqueries are not supported"));
            }
            self.enter()?;
            self.advance();
            let expr = self.parse_expr()?;
            if !self.at_op(")") {
                return Err(self.error("expected ')'"));
            }
            self.advance();
            self.leave();
            return Ok(expr);
        }
        Err(self.error("expected an expression"))
    }

    /// The index of the parameter in the token at `at`.
    fn param_index(&mut self, number: Option<u32>, at: usize) -> Result<u32> {
        let style = if number.is_none() {
            ParamStyle::Qmark
        } else {
            ParamStyle::Numeric
        };
        if *self.param_style.get_or_insert(style) != style {
            return Err(self.error_at("cannot mix '?' and '$n' parameters", &self.tokens[at]));
        }
        Ok(number.unwrap_or_else(|| {
            let index = self.next_qmark;
            self.next_qmark += 1;
            index
        }))
    }
}

fn is_keyword(token: &Token, words: &[&str]) -> bool {
    matches!(token.kind, TokenKind::Keyword(word) if words.contains(&word))
}

fn is_word(token: &Token, words: &[&str]) -> bool {
    matches!(&token.kind, TokenKind::Ident { name, quoted: false } if words.contains(&name.as_str()))
}

fn is_op(token: &Token, ops: &[&str]) -> bool {
    matches!(token.kind, TokenKind::Op(op) if ops.contains(&op))
}

fn describe(token: &Token) -> String {
    match &token.kind {
        TokenKind::Eof => "end of input".into(),
        TokenKind::Str(value) => format!("string {}", pytext::repr_str(value)),
        TokenKind::Param(None) => "'?'".into(),
        TokenKind::Param(Some(number)) => format!("'${number}'"),
        TokenKind::Boolean(value) => if *value { "TRUE" } else { "FALSE" }.into(),
        TokenKind::Keyword(word) => (*word).into(),
        TokenKind::Ident { name, .. } => pytext::repr_str(name),
        TokenKind::Number(value) => value.repr(),
        TokenKind::Op(op) => pytext::repr_str(op),
    }
}

/// Parse `sql` as exactly one statement, optionally ending with `;`.
pub(crate) fn parse(sql: &str) -> Result<Statement> {
    Parser::new(sql)?.parse_statement()
}

/// Parse `sql` as a single expression, such as a `WHERE` condition.
#[cfg(test)]
pub(crate) fn parse_expression(sql: &str) -> Result<Expr> {
    let mut parser = Parser::new(sql)?;
    let expr = parser.parse_expr()?;
    parser.expect_end()?;
    Ok(expr)
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod tests;
