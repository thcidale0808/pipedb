"""Recursive-descent SQL parser.

Statement grammar (one statement, optionally followed by ``;``)::

    select := "SELECT" ("*" | ident ("," ident)*) "FROM" table
              ["WHERE" expr] ["ORDER" "BY" ident ["ASC" | "DESC"] ("," ...)*]
              ["LIMIT" (integer | param)]
            | "SELECT" function ("," function)*
    explain := "EXPLAIN" ["ANALYZE"] select        (a select with a table)
    create := "CREATE" "TABLE" table "(" ident type ("," ident type)* ")"
              "ORDER" "BY" "(" ident ("," ident)* ")"
    insert := "INSERT" "INTO" table "(" ident ("," ident)* ")"
              "VALUES" row ("," row)*        row := "(" value ("," value)* ")"
    table  := [ident "."] ident
    set    := "SET" ["SESSION" | "LOCAL"] name ("=" | "TO") setting ("," setting)*
            | "SET" ["SESSION" | "LOCAL"] "TIME" "ZONE" setting
            | "SET" "TRANSACTION" modes
            | "SET" "SESSION" "CHARACTERISTICS" "AS" "TRANSACTION" modes
    show   := "SHOW" (name | "ALL" | "TRANSACTION" "ISOLATION" "LEVEL" | "TIME" "ZONE")
    begin  := "BEGIN" ["TRANSACTION" | "WORK"] [modes]
    end    := ("COMMIT" | "ROLLBACK") ["TRANSACTION" | "WORK"]
    deallocate := "DEALLOCATE" ["PREPARE"] (ident | "ALL")
    modes  := mode ([","] mode)*
    mode   := "ISOLATION" "LEVEL" level | "READ" ("ONLY" | "WRITE") | ["NOT"] "DEFERRABLE"

Common SQL outside this grammar raises ``SqlUnsupportedError``; the rest is a syntax error.

Expression grammar, lowest precedence first::

    expr       := and_expr ("OR" and_expr)*
    and_expr   := not_expr ("AND" not_expr)*
    not_expr   := "NOT" not_expr | comparison
    comparison := operand [("=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") operand]
    operand    := literal | column | function | param | ("-" | "+") number | "(" expr ")"
    function   := ["pg_catalog" "."] ("version" | "current_schema" | "current_database") "(" ")"
                | "current_user" | "session_user" | "current_schema" | "current_catalog"
"""

from __future__ import annotations

from pipedb.core.types import ColumnType
from pipedb.errors import SchemaError, SqlSyntaxError, SqlUnsupportedError
from pipedb.sql import ast
from pipedb.sql.lexer import NON_RESERVED_KEYWORDS, Token, TokenKind, tokenize

COMPARISON_OPS = {"=": "=", "<>": "<>", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

# Each level of parentheses uses about five Python frames, and the default limit is 1000.
MAX_DEPTH = 100

# SQL type names (lower case, as the tokenizer folds them) to pipedb column types.
# DOUBLE PRECISION is two words and is handled in ``_parse_type``.
TYPE_NAMES = {
    "int": ColumnType.INT,
    "integer": ColumnType.INT,
    "bigint": ColumnType.INT,
    "float": ColumnType.FLOAT,
    "real": ColumnType.FLOAT,
    "text": ColumnType.STR,
    "varchar": ColumnType.STR,
    "boolean": ColumnType.BOOL,
}

SUPPORTED_STATEMENTS = (
    "SELECT",
    "EXPLAIN",
    "CREATE",
    "INSERT",
    "SET",
    "SHOW",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
)

# SQL that pipedb recognises but does not run. The upper-case names are lexer keywords; the
# lower-case words reach the parser as unquoted identifiers.
UNSUPPORTED_STATEMENTS = (
    "ANALYZE",
    "DELETE",
    "DROP",
    "TABLE",
    "UPDATE",
    "VALUES",
)
UNSUPPORTED_STATEMENT_WORDS = (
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
)
UNSUPPORTED_CLAUSES = ("JOIN", "INNER", "LEFT", "RIGHT", "GROUP", "HAVING", "UNION", "OFFSET")
UNSUPPORTED_CLAUSE_WORDS = (
    "cross",
    "except",
    "fetch",
    "for",
    "full",
    "intersect",
    "natural",
    "tablesample",
    "window",
)
PREDICATE_WORDS = (
    "between",
    "collate",
    "ilike",
    "in",
    "is",
    "isnull",
    "like",
    "notnull",
    "similar",
)
TABLE_CONSTRAINT_WORDS = ("check", "constraint", "foreign", "like", "primary", "unique")
COLUMN_CONSTRAINT_WORDS = (
    "check",
    "collate",
    "constraint",
    "default",
    "generated",
    "primary",
    "references",
    "unique",
)
TABLE_OPTION_WORDS = ("engine", "inherits", "partition", "tablespace", "using", "with")

ISOLATION_LEVELS = (
    ("serializable",),
    ("repeatable", "read"),
    ("read", "committed"),
    ("read", "uncommitted"),
)


class Parser:
    """A cursor over the tokens of one SQL text."""

    def __init__(self, sql: str) -> None:
        self.tokens = tokenize(sql)
        self.index = 0
        self._depth = 0
        self._param_style: str | None = None
        self._next_qmark = 1

    # -- token helpers -----------------------------------------------------------------

    @property
    def current(self) -> Token:
        return self.tokens[self.index]

    def advance(self) -> Token:
        token = self.tokens[self.index]
        if token.kind is not TokenKind.EOF:
            self.index += 1
        return token

    def at_keyword(self, *words: str) -> bool:
        return _is_keyword(self.current, *words)

    def at_op(self, *ops: str) -> bool:
        return self.current.kind is TokenKind.OP and self.current.value in ops

    def error(self, message: str, token: Token | None = None) -> SqlSyntaxError:
        token = self.current if token is None else token
        return SqlSyntaxError(f"{message}, found {describe(token)}", position=token.pos)

    def enter(self) -> None:
        """Count one more level of nesting at the current token; pair with ``leave``."""
        if self._depth == MAX_DEPTH:
            raise SqlSyntaxError("expression is nested too deeply", position=self.current.pos)
        self._depth += 1

    def leave(self) -> None:
        self._depth -= 1

    def unsupported(self, message: str, token: Token | None = None) -> SqlUnsupportedError:
        token = self.current if token is None else token
        return SqlUnsupportedError(message, position=token.pos)

    def expect_end(self) -> None:
        if self.current.kind is not TokenKind.EOF:
            raise self.error("expected end of input")

    def expect_keyword(self, word: str) -> Token:
        if not self.at_keyword(word):
            raise self.error(f"expected {word}")
        return self.advance()

    def expect_op(self, op: str) -> Token:
        if not self.at_op(op):
            raise self.error(f"expected {op!r}")
        return self.advance()

    def at_word(self, *words: str) -> bool:
        """True at one of these unquoted words that the lexer does not reserve, such as TO."""
        return _is_word(self.current, *words)

    @property
    def following(self) -> Token:
        """The token after the current one."""
        return self.tokens[min(self.index + 1, len(self.tokens) - 1)]

    def expect_word(self, word: str) -> Token:
        if not self.at_word(word):
            raise self.error(f"expected {word.upper()}")
        return self.advance()

    def expect_ident(self, what: str) -> str:
        name = self._expect_name(what)
        if self.at_op("."):
            raise self.unsupported("qualified names are not supported")
        return name

    def _expect_name(self, what: str) -> str:
        if self.at_word(*ast.BARE_FUNCTIONS):
            raise SqlSyntaxError(
                f"{self.current.value} is reserved; quote it to use it as a name",
                position=self.current.pos,
            )
        if self.at_keyword(*NON_RESERVED_KEYWORDS):
            name = self.advance().value.lower()
        elif self.current.kind is TokenKind.IDENT:
            name = self.advance().value
        else:
            raise self.error(f"expected {what}")
        return name

    def _expect_table(self) -> tuple[str | None, str]:
        """Parse a table name and return its schema, or None if unqualified, and the name."""
        name = self._expect_name("a table name")
        if not self.at_op("."):
            return None, name
        self.advance()
        return name, self.expect_ident("a table name")

    def _not_supported(self) -> SqlUnsupportedError:
        """The error for an unsupported keyword or word at the current token."""
        return self.unsupported(f"{str(self.current.value).upper()} is not supported")

    def parse_ident_list(self, what: str) -> tuple[str, ...]:
        names = [self.expect_ident(what)]
        while self.at_op(","):
            self.advance()
            names.append(self.expect_ident(what))
        return tuple(names)

    # -- statements --------------------------------------------------------------------

    def parse_statement(self) -> ast.Statement:
        """Parse one statement, an optional ``;`` and the end of input."""
        if self.at_keyword("SELECT"):
            statement = self.parse_select()
        elif self.at_keyword("EXPLAIN"):
            statement = self.parse_explain()
        elif self.at_keyword("CREATE"):
            statement = self.parse_create()
        elif self.at_keyword("INSERT"):
            statement = self.parse_insert()
        elif self.at_keyword("SET"):
            statement = self.parse_set()
        elif self.at_keyword("SHOW"):
            statement = self.parse_show()
        elif self.at_keyword("BEGIN", "COMMIT", "ROLLBACK"):
            statement = self.parse_transaction()
        elif self.at_word("deallocate"):
            statement = self.parse_deallocate()
        elif self.at_keyword(*UNSUPPORTED_STATEMENTS) or self.at_word(*UNSUPPORTED_STATEMENT_WORDS):
            raise self._not_supported()
        else:
            raise self.error("expected a statement")
        if self.at_op(";"):
            self.advance()
        self.expect_end()
        return statement

    def parse_explain(self) -> ast.Explain:
        self.expect_keyword("EXPLAIN")
        analyze = self.at_keyword("ANALYZE")
        if analyze:
            self.advance()
        if self.at_op("("):
            raise self.unsupported("parentheses after EXPLAIN are not supported")
        if self.at_word("verbose"):
            raise self.unsupported("EXPLAIN VERBOSE is not supported")
        if self.at_keyword("SELECT"):
            start = self.current
            query = self.parse_select()
            if not isinstance(query, ast.Select):
                raise self.unsupported("EXPLAIN needs a SELECT from a table", start)
            return ast.Explain(query, analyze)
        if self.at_keyword(*SUPPORTED_STATEMENTS, *UNSUPPORTED_STATEMENTS) or self.at_word(
            *UNSUPPORTED_STATEMENT_WORDS
        ):
            raise self.unsupported("EXPLAIN supports only SELECT")
        raise self.error("expected SELECT")

    def parse_select(self) -> ast.Select | ast.SelectFunctions:
        self.expect_keyword("SELECT")
        if self.at_keyword("DISTINCT", "ALL"):
            raise self.unsupported(f"SELECT {self.current.value} is not supported")
        if self._at_function():
            return self._parse_select_functions()
        columns: tuple[str, ...] | None
        if self.at_op("*"):
            self.advance()
            if self.at_op(","):
                raise self.unsupported("selecting '*' with other columns is not supported")
            columns = None
        else:
            columns = self._parse_select_list()
        self.expect_keyword("FROM")
        if self.at_op("("):
            raise self.unsupported("subqueries are not supported")
        schema, table = self._expect_table()
        if self.at_op("("):
            raise self.unsupported("functions are not supported")
        if self.at_op(","):
            raise self.unsupported("selecting from several tables is not supported")
        self._reject_unsupported_clause()
        if self.at_keyword("AS") or self.current.kind is TokenKind.IDENT:
            raise self.unsupported("table aliases are not supported")
        where = None
        if self.at_keyword("WHERE"):
            self.advance()
            where = self.parse_expr()
        self._reject_unsupported_clause()
        order_by: tuple[ast.OrderItem, ...] = ()
        if self.at_keyword("ORDER"):
            self.advance()
            self.expect_keyword("BY")
            order_by = self._parse_order_by()
        self._reject_unsupported_clause()
        limit: int | ast.Param | None = None
        if self.at_keyword("LIMIT"):
            self.advance()
            limit = self._parse_limit()
        self._reject_unsupported_clause()
        return ast.Select(table, columns, where, order_by, limit, schema)

    def _parse_select_functions(self) -> ast.SelectFunctions:
        functions = [self._parse_function()]
        while True:
            self._reject_expression("only functions and column names can be selected")
            if self.at_keyword("AS") or self.current.kind is TokenKind.IDENT:
                raise self.unsupported("column aliases are not supported")
            if not self.at_op(","):
                break
            self.advance()
            if not self._at_function():
                token = self.current
                self._parse_plain_column("only functions and column names can be selected")
                raise self.unsupported("selecting functions with columns is not supported", token)
            functions.append(self._parse_function())
        if self.at_keyword("FROM", "WHERE", "ORDER", "LIMIT"):
            raise self.unsupported("selecting functions from a table is not supported")
        self._reject_unsupported_clause()
        return ast.SelectFunctions(tuple(functions))

    def _at_function(self) -> bool:
        if self.at_word(*ast.BARE_FUNCTIONS):
            return True
        name = self.index
        if self.at_word("pg_catalog") and _is_op(self.following, "."):
            name += 2
        return _is_word(self.tokens[name], *ast.CALLED_FUNCTIONS) and _is_op(
            self.tokens[name + 1], "("
        )

    def _parse_function(self) -> ast.Function:
        if self.at_word("pg_catalog"):
            self.advance()
            self.advance()
        name = self.advance().value
        if name in ast.CALLED_FUNCTIONS and self.at_op("("):
            self.advance()
            self.expect_op(")")
        return ast.Function(name)

    def _parse_select_list(self) -> tuple[str, ...]:
        names = []
        while True:
            names.append(self._parse_plain_column("only column names can be selected"))
            if self.at_keyword("AS") or self.current.kind is TokenKind.IDENT:
                raise self.unsupported("column aliases are not supported")
            if not self.at_op(","):
                return tuple(names)
            self.advance()

    def _parse_plain_column(self, message: str) -> str:
        """Parse a column name; any other expression is unsupported, reported as ``message``."""
        if (
            self.current.kind
            in (TokenKind.NUMBER, TokenKind.STRING, TokenKind.BOOLEAN, TokenKind.PARAM)
            or self.at_op("-", "+", "(")
            or self.at_keyword("NULL", "NOT")
            or self._at_function()
        ):
            raise self.unsupported(message)
        name = self.expect_ident("a column name")
        if self.at_op("("):
            raise self.unsupported("functions are not supported")
        self._reject_expression(message)
        return name

    def _reject_expression(self, message: str) -> None:
        """Reject an operator after a plain column or function, reported as ``message``."""
        if self.at_op(*COMPARISON_OPS) or self.at_keyword("AND", "OR"):
            raise self.unsupported(message)
        self._reject_unsupported_operator()

    def _parse_order_by(self) -> tuple[ast.OrderItem, ...]:
        items = []
        while True:
            column = self._parse_plain_column("ORDER BY takes only column names")
            descending = False
            if self.at_keyword("ASC", "DESC"):
                descending = self.advance().value == "DESC"
            if self.at_word("nulls", "using"):
                raise self._not_supported()
            items.append(ast.OrderItem(column, descending))
            if not self.at_op(","):
                return tuple(items)
            self.advance()

    def _parse_limit(self) -> int | ast.Param:
        token = self.current
        if token.kind is TokenKind.PARAM:
            self.advance()
            return ast.Param(self._param_index(token))
        if token.kind is TokenKind.KEYWORD and token.value == "ALL":
            raise self.unsupported("LIMIT ALL is not supported")
        if token.kind is not TokenKind.NUMBER or not isinstance(token.value, int):
            raise self.error("expected a non-negative integer after LIMIT")
        self.advance()
        return token.value

    def _reject_unsupported_clause(self) -> None:
        if self.at_keyword(*UNSUPPORTED_CLAUSES) or self.at_word(*UNSUPPORTED_CLAUSE_WORDS):
            raise self._not_supported()

    def parse_create(self) -> ast.CreateTable:
        self.expect_keyword("CREATE")
        if not self.at_keyword("TABLE"):
            raise self.unsupported("only CREATE TABLE is supported")
        self.advance()
        if self.at_word("if") and _is_keyword(self.following, "NOT"):
            raise self.unsupported("IF NOT EXISTS is not supported")
        start = self.current
        schema, table = self._expect_table()
        if schema not in (None, "public"):
            raise self.unsupported(f"CREATE TABLE in schema {schema!r} is not supported", start)
        if self.at_keyword("AS"):
            raise self.unsupported("CREATE TABLE AS is not supported")
        self.expect_op("(")
        columns = [self._parse_column_def()]
        while self.at_op(","):
            self.advance()
            columns.append(self._parse_column_def())
        self.expect_op(")")
        self._reject_table_option()
        self.expect_keyword("ORDER")
        self.expect_keyword("BY")
        self.expect_op("(")
        sort_key = self.parse_ident_list("a column name")
        self.expect_op(")")
        self._reject_table_option()
        return ast.CreateTable(table, tuple(columns), sort_key, schema)

    def _reject_table_option(self) -> None:
        if self.at_keyword("AS", "ON") or self.at_word(*TABLE_OPTION_WORDS):
            raise self._not_supported()

    def _parse_column_def(self) -> tuple[str, str]:
        if self.at_word(*TABLE_CONSTRAINT_WORDS):
            raise self.unsupported("table constraints are not supported")
        name = self.expect_ident("a column name")
        column_type = self._parse_type()
        if self.at_keyword("NOT", "NULL") or self.at_word(*COLUMN_CONSTRAINT_WORDS):
            raise self.unsupported("column constraints are not supported")
        return name, column_type

    def _parse_type(self) -> str:
        token = self.current
        if token.kind is not TokenKind.IDENT:
            raise self.error("expected a type name")
        self.advance()
        if token.quoted:
            raise SchemaError(f"Unknown column type {token.value!r}; type names are not quoted")
        if token.value == "double" and self.at_word("precision"):
            self.advance()
            return ColumnType.FLOAT.value
        column_type = TYPE_NAMES.get(token.value)
        if column_type is None:
            raise SchemaError(f"Unknown column type {token.value!r}")
        if token.value == "varchar" and self.at_op("("):
            self.advance()
            length = self.current
            if length.kind is not TokenKind.NUMBER or not isinstance(length.value, int):
                raise self.error("expected a length")
            self.advance()
            self.expect_op(")")
        return column_type.value

    def parse_insert(self) -> ast.Insert:
        self.expect_keyword("INSERT")
        self.expect_keyword("INTO")
        schema, table = self._expect_table()
        self._reject_insert_source()
        if self.at_keyword("AS"):
            raise self.unsupported("table aliases are not supported")
        if self.at_keyword("VALUES"):
            raise self.unsupported("INSERT without a column list is not supported")
        self.expect_op("(")
        self._reject_insert_source()
        columns = self.parse_ident_list("a column name")
        self.expect_op(")")
        self._reject_insert_source()
        self.expect_keyword("VALUES")
        rows = [self._parse_row(len(columns))]
        while self.at_op(","):
            self.advance()
            rows.append(self._parse_row(len(columns)))
        if self.at_keyword("ON") or self.at_word("returning"):
            raise self._not_supported()
        return ast.Insert(table, columns, tuple(rows), schema)

    def _reject_insert_source(self) -> None:
        if self.at_keyword("SELECT") or self.at_word("with"):
            raise self.unsupported("INSERT ... SELECT is not supported")
        if self.at_word("default", "overriding") and self.following.kind is not TokenKind.OP:
            raise self._not_supported()

    def _parse_row(self, width: int) -> tuple[ast.Literal | ast.Param, ...]:
        start = self.expect_op("(")
        values = [self._parse_value()]
        while self.at_op(","):
            self.advance()
            values.append(self._parse_value())
        self.expect_op(")")
        if len(values) != width:
            raise SqlSyntaxError(
                f"row has {len(values)} values but {width} columns were named",
                position=start.pos,
            )
        return tuple(values)

    def _parse_value(self) -> ast.Literal | ast.Param:
        token = self.current
        if self.at_word("default"):
            raise self._not_supported()
        if self.at_op("(") or self.at_keyword("NOT") or self._at_function():
            raise self.unsupported("expressions are not supported in VALUES")
        value = self.parse_operand()
        if not isinstance(value, (ast.Literal, ast.Param)):
            raise self.error("expected a constant or parameter", token)
        if self.at_op(*COMPARISON_OPS) or self.at_keyword("AND", "OR"):
            raise self.unsupported("expressions are not supported in VALUES")
        self._reject_unsupported_operator()
        return value

    def parse_set(self) -> ast.Set | ast.SetTransaction:
        self.expect_keyword("SET")
        local = False
        if self.at_word("session", "local") and not self._at_assigned_name():
            local = self.advance().value == "local"
            if not local and self.at_word("characteristics") and not self._at_assigned_name():
                self.advance()
                self.expect_keyword("AS")
                self.expect_word("transaction")
                return ast.SetTransaction(self._parse_transaction_modes(), session=True)
        if not self._at_assigned_name():
            if self.at_word("transaction"):
                self.advance()
                if self.at_word("snapshot"):
                    raise self._not_supported()
                return ast.SetTransaction(self._parse_transaction_modes())
            if self._accept_time_zone():
                if self.at_word("interval"):
                    raise self._not_supported()
                return ast.Set("timezone", (self._parse_setting_value(),), local)
            if self.at_word("authorization", "constraints", "names", "role", "schema"):
                raise self.unsupported(f"SET {self.current.value.upper()} is not supported")
        name = self._parse_setting_name()
        if not (self.at_op("=") or self.at_word("to")):
            raise self.error("expected '=' or TO")
        self.advance()
        values = [self._parse_setting_value()]
        while self.at_op(","):
            self.advance()
            values.append(self._parse_setting_value())
        return ast.Set(name, tuple(values), local)

    def _at_assigned_name(self) -> bool:
        """True when the current word is itself a setting name, as in ``SET session = 1``."""
        token = self.following
        return _is_word(token, "to") or (token.kind is TokenKind.OP and token.value in ("=", "."))

    def _accept_time_zone(self) -> bool:
        if self.at_word("time") and _is_word(self.following, "zone"):
            self.advance()
            self.advance()
            return True
        return False

    def _parse_setting_value(self) -> ast.Literal:
        token = self.current
        if token.kind is TokenKind.IDENT:
            self.advance()
            return ast.Literal(token.value)
        if token.kind is TokenKind.KEYWORD:  # such as ON
            self.advance()
            return ast.Literal(token.value.lower())
        if token.kind in (
            TokenKind.NUMBER,
            TokenKind.STRING,
            TokenKind.BOOLEAN,
        ) or self.at_op("-", "+"):
            value = self.parse_operand()
            assert isinstance(value, ast.Literal)
            return value
        raise self.error("expected a value")

    def _parse_setting_name(self) -> str:
        # Settings may be dotted (``SET my.option = 1``); keep the name as text.
        parts = [self._setting_word()]
        while self.at_op("."):
            self.advance()
            parts.append(self._setting_word())
        return ".".join(parts)

    def _setting_word(self) -> str:
        if self.current.kind is not TokenKind.IDENT:
            raise self.error("expected a setting name")
        return self.advance().value

    def parse_transaction(self) -> ast.Begin | ast.Commit | ast.Rollback:
        word = self.advance().value
        if self.at_word("transaction", "work"):
            self.advance()
        if word == "BEGIN":
            if self.current.kind is TokenKind.EOF or self.at_op(";"):
                return ast.Begin()
            return ast.Begin(self._parse_transaction_modes())
        if self.at_keyword("AND") or self.at_word("prepared", "to"):
            raise self.unsupported(f"{word} {self.current.value.upper()} is not supported")
        return ast.Commit() if word == "COMMIT" else ast.Rollback()

    def _parse_transaction_modes(self) -> tuple[str, ...]:
        modes = [self._parse_transaction_mode()]
        while self.current.kind is not TokenKind.EOF and not self.at_op(";"):
            if self.at_op(","):
                self.advance()
            modes.append(self._parse_transaction_mode())
        return tuple(modes)

    def _parse_transaction_mode(self) -> str:
        if self.at_word("isolation"):
            self.advance()
            self.expect_word("level")
            for level in ISOLATION_LEVELS:
                if self.at_word(level[0]) and (
                    len(level) == 1 or _is_word(self.following, level[1])
                ):
                    for _ in level:
                        self.advance()
                    return f"isolation level {' '.join(level)}"
            raise self.error("expected an isolation level")
        if self.at_word("read") and _is_word(self.following, "only", "write"):
            self.advance()
            return f"read {self.advance().value}"
        if self.at_word("deferrable"):
            self.advance()
            return "deferrable"
        if self.at_keyword("NOT") and _is_word(self.following, "deferrable"):
            self.advance()
            self.advance()
            return "not deferrable"
        raise self.error("expected a transaction mode")

    def parse_show(self) -> ast.Show:
        self.expect_keyword("SHOW")
        if self.at_keyword("ALL"):
            self.advance()
            return ast.Show("all")
        if self.at_word("transaction") and _is_word(self.following, "isolation"):
            self.advance()
            self.advance()
            self.expect_word("level")
            return ast.Show("transaction_isolation")
        if self._accept_time_zone():
            return ast.Show("timezone")
        return ast.Show(self._parse_setting_name())

    def parse_deallocate(self) -> ast.Deallocate:
        self.expect_word("deallocate")
        # As in Postgres, PREPARE is the statement's name if nothing follows it.
        if self.at_word("prepare") and not self._at_end(self.following):
            self.advance()
        if self.at_keyword("ALL"):
            self.advance()
            return ast.Deallocate(None)
        return ast.Deallocate(self.expect_ident("a prepared statement name"))

    @staticmethod
    def _at_end(token: Token) -> bool:
        return token.kind is TokenKind.EOF or (token.kind is TokenKind.OP and token.value == ";")

    # -- expressions -------------------------------------------------------------------

    def parse_expr(self) -> ast.Expr:
        left = self.parse_and()
        while self.at_keyword("OR"):
            self.advance()
            left = ast.Or(left, self.parse_and())
        return left

    def parse_and(self) -> ast.Expr:
        left = self.parse_not()
        while self.at_keyword("AND"):
            self.advance()
            left = ast.And(left, self.parse_not())
        return left

    def parse_not(self) -> ast.Expr:
        if self.at_keyword("NOT"):
            self.enter()
            self.advance()
            operand = self.parse_not()
            self.leave()
            return ast.Not(operand)
        return self.parse_comparison()

    def parse_comparison(self) -> ast.Expr:
        left = self.parse_operand()
        self._reject_unsupported_operator()
        if self.at_op(*COMPARISON_OPS):
            op = COMPARISON_OPS[self.advance().value]
            right = self.parse_operand()
            self._reject_unsupported_operator()
            if self.at_op(*COMPARISON_OPS):
                raise self.error("comparisons cannot be chained; use AND")
            return ast.Comparison(op, left, right)
        return left

    def _reject_unsupported_operator(self) -> None:
        """Reject arithmetic and predicates such as ``IS NULL`` after an operand."""
        if self.at_op("+", "-", "*"):
            raise self.unsupported("arithmetic is not supported")
        if self.at_word(*PREDICATE_WORDS):
            raise self._not_supported()
        if self.at_keyword("NOT") and _is_word(self.following, *PREDICATE_WORDS):
            raise self.unsupported(f"NOT {self.following.value.upper()} is not supported")

    def parse_operand(self) -> ast.Expr:
        token = self.current
        if token.kind in (TokenKind.NUMBER, TokenKind.STRING, TokenKind.BOOLEAN):
            self.advance()
            return ast.Literal(token.value)
        if self.at_keyword("NULL"):
            raise self._not_supported()
        if self._at_function():
            return self._parse_function()
        if token.kind is TokenKind.IDENT or self.at_keyword(*NON_RESERVED_KEYWORDS):
            name = self.expect_ident("a column name")
            if self.at_op("("):
                raise self.unsupported("functions are not supported")
            return ast.Column(name)
        if token.kind is TokenKind.PARAM:
            self.advance()
            return ast.Param(self._param_index(token))
        if self.at_op("-", "+"):
            self.advance()
            number = self.current
            if number.kind is not TokenKind.NUMBER:
                raise self.error(f"expected a number after {token.value!r}")
            self.advance()
            return ast.Literal(-number.value if token.value == "-" else number.value)
        if self.at_op("("):
            if _is_keyword(self.following, "SELECT"):
                raise self.unsupported("subqueries are not supported")
            self.enter()
            self.advance()
            expr = self.parse_expr()
            if not self.at_op(")"):
                raise self.error("expected ')'")
            self.advance()
            self.leave()
            return expr
        raise self.error("expected an expression")

    def _param_index(self, token: Token) -> int:
        style = "qmark" if token.value is None else "numeric"
        if self._param_style is None:
            self._param_style = style
        elif self._param_style != style:
            raise self.error("cannot mix '?' and '$n' parameters", token)
        if token.value is None:
            index = self._next_qmark
            self._next_qmark += 1
            return index
        return token.value


def _is_keyword(token: Token, *words: str) -> bool:
    return token.kind is TokenKind.KEYWORD and token.value in words


def _is_word(token: Token, *words: str) -> bool:
    return token.kind is TokenKind.IDENT and not token.quoted and token.value in words


def _is_op(token: Token, op: str) -> bool:
    return token.kind is TokenKind.OP and token.value == op


def describe(token: Token) -> str:
    if token.kind is TokenKind.EOF:
        return "end of input"
    if token.kind is TokenKind.STRING:
        return f"string {token.value!r}"
    if token.kind is TokenKind.PARAM:
        return "'?'" if token.value is None else f"'${token.value}'"
    if token.kind is TokenKind.BOOLEAN:
        return "TRUE" if token.value else "FALSE"
    return f"{token.value!r}" if token.kind is not TokenKind.KEYWORD else str(token.value)


def parse(sql: str) -> ast.Statement:
    """Parse ``sql`` as exactly one statement, optionally ending with ``;``."""
    return Parser(sql).parse_statement()


def parse_expression(sql: str) -> ast.Expr:
    """Parse ``sql`` as a single expression, such as a ``WHERE`` condition."""
    parser = Parser(sql)
    expr = parser.parse_expr()
    parser.expect_end()
    return expr
