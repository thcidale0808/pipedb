"""Recursive-descent SQL parser.

Statement grammar (one statement, optionally followed by ``;``)::

    select := "SELECT" ("*" | ident ("," ident)*) "FROM" ident
              ["WHERE" expr] ["ORDER" "BY" ident ["ASC" | "DESC"] ("," ...)*]
              ["LIMIT" (integer | param)]
    create := "CREATE" "TABLE" ident "(" ident type ("," ident type)* ")"
              "ORDER" "BY" "(" ident ("," ident)* ")"
    insert := "INSERT" "INTO" ident "(" ident ("," ident)* ")"
              "VALUES" row ("," row)*        row := "(" value ("," value)* ")"
    set    := "SET" name ("=" | "TO") value
    show   := "SHOW" (name | "ALL")
    begin  := "BEGIN" ["TRANSACTION" | "WORK"]      (COMMIT and ROLLBACK alike)

Expression grammar, lowest precedence first::

    expr       := and_expr ("OR" and_expr)*
    and_expr   := not_expr ("AND" not_expr)*
    not_expr   := "NOT" not_expr | comparison
    comparison := operand [("=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") operand]
    operand    := literal | column | param | ("-" | "+") number | "(" expr ")"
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

# Keywords for statements and clauses pipedb recognises but does not run.
UNSUPPORTED_STATEMENTS = ("UPDATE", "DELETE", "DROP", "EXPLAIN")
UNSUPPORTED_CLAUSES = ("JOIN", "INNER", "LEFT", "RIGHT", "GROUP", "HAVING", "UNION", "OFFSET")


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
        return self.current.kind is TokenKind.KEYWORD and self.current.value in words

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

    def at_word(self, word: str) -> bool:
        """True at an unquoted-looking identifier ``word`` (a non-reserved word like TO)."""
        return self.current.kind is TokenKind.IDENT and self.current.value == word

    def expect_ident(self, what: str) -> str:
        if self.at_keyword(*NON_RESERVED_KEYWORDS):
            name = self.advance().value.lower()
        elif self.current.kind is TokenKind.IDENT:
            name = self.advance().value
        else:
            raise self.error(f"expected {what}")
        if self.at_op("."):
            raise self.unsupported("qualified names are not supported")
        return name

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
        elif self.at_keyword(*UNSUPPORTED_STATEMENTS):
            raise self.unsupported(f"{self.current.value} is not supported")
        else:
            raise self.error("expected a statement")
        if self.at_op(";"):
            self.advance()
        self.expect_end()
        return statement

    def parse_select(self) -> ast.Select:
        self.expect_keyword("SELECT")
        if self.at_keyword("DISTINCT", "ALL"):
            raise self.unsupported(f"SELECT {self.current.value} is not supported")
        columns: tuple[str, ...] | None
        if self.at_op("*"):
            self.advance()
            columns = None
        else:
            columns = self._parse_select_list()
        self.expect_keyword("FROM")
        table = self.expect_ident("a table name")
        if self.at_op(","):
            raise self.unsupported("selecting from several tables is not supported")
        if self.at_keyword("AS") or self.current.kind is TokenKind.IDENT:
            raise self.unsupported("table aliases are not supported")
        self._reject_unsupported_clause()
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
        return ast.Select(table, columns, where, order_by, limit)

    def _parse_select_list(self) -> tuple[str, ...]:
        names = []
        while True:
            if self.current.kind in (TokenKind.NUMBER, TokenKind.STRING, TokenKind.BOOLEAN):
                raise self.unsupported("only column names can be selected")
            names.append(self.expect_ident("a column name or '*'"))
            if self.at_op("("):
                raise self.unsupported("functions are not supported")
            if self.at_keyword("AS") or self.current.kind is TokenKind.IDENT:
                raise self.unsupported("column aliases are not supported")
            if not self.at_op(","):
                return tuple(names)
            self.advance()

    def _parse_order_by(self) -> tuple[ast.OrderItem, ...]:
        items = []
        while True:
            if self.current.kind is TokenKind.NUMBER:
                raise self.unsupported("ORDER BY position is not supported")
            column = self.expect_ident("a column name")
            descending = False
            if self.at_keyword("ASC", "DESC"):
                descending = self.advance().value == "DESC"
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
        if self.at_keyword(*UNSUPPORTED_CLAUSES):
            raise self.unsupported(f"{self.current.value} is not supported")

    def parse_create(self) -> ast.CreateTable:
        self.expect_keyword("CREATE")
        if not self.at_keyword("TABLE"):
            raise self.unsupported("only CREATE TABLE is supported")
        self.advance()
        table = self.expect_ident("a table name")
        self.expect_op("(")
        columns = [self._parse_column_def()]
        while self.at_op(","):
            self.advance()
            columns.append(self._parse_column_def())
        self.expect_op(")")
        self.expect_keyword("ORDER")
        self.expect_keyword("BY")
        self.expect_op("(")
        sort_key = self.parse_ident_list("a column name")
        self.expect_op(")")
        return ast.CreateTable(table, tuple(columns), sort_key)

    def _parse_column_def(self) -> tuple[str, str]:
        name = self.expect_ident("a column name")
        return name, self._parse_type()

    def _parse_type(self) -> str:
        token = self.current
        if token.kind is not TokenKind.IDENT:
            raise self.error("expected a type name")
        self.advance()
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
        table = self.expect_ident("a table name")
        self.expect_op("(")
        columns = self.parse_ident_list("a column name")
        self.expect_op(")")
        if self.at_keyword("SELECT"):
            raise self.unsupported("INSERT ... SELECT is not supported")
        self.expect_keyword("VALUES")
        rows = [self._parse_row(len(columns))]
        while self.at_op(","):
            self.advance()
            rows.append(self._parse_row(len(columns)))
        return ast.Insert(table, columns, tuple(rows))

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
        if token.kind is TokenKind.KEYWORD and token.value == "NULL":
            raise self.unsupported("NULL is not supported")
        if self.at_op("("):
            raise self.error("expected a constant or parameter")
        value = self.parse_operand()
        if not isinstance(value, (ast.Literal, ast.Param)):
            raise self.error("expected a constant or parameter", token)
        return value

    def parse_set(self) -> ast.Set:
        self.expect_keyword("SET")
        name = self._parse_setting_name()
        if self.at_op("=") or self.at_word("to"):
            self.advance()
        else:
            raise self.error("expected '=' or TO")
        token = self.current
        if token.kind in (TokenKind.NUMBER, TokenKind.STRING, TokenKind.BOOLEAN) or self.at_op(
            "-", "+"
        ):
            value = self.parse_operand()
            assert isinstance(value, ast.Literal)
            return ast.Set(name, value.value)
        if token.kind in (TokenKind.IDENT, TokenKind.KEYWORD):
            self.advance()
            return ast.Set(name, str(token.value).lower())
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
        if self.at_word("transaction") or self.at_word("work"):
            self.advance()
        return {"BEGIN": ast.Begin, "COMMIT": ast.Commit, "ROLLBACK": ast.Rollback}[word]()

    def parse_show(self) -> ast.Show:
        self.expect_keyword("SHOW")
        if self.at_keyword("ALL"):
            self.advance()
            return ast.Show("all")
        return ast.Show(self._parse_setting_name())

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
        if self.current.kind is TokenKind.OP and self.current.value in COMPARISON_OPS:
            op = COMPARISON_OPS[self.advance().value]
            right = self.parse_operand()
            if self.current.kind is TokenKind.OP and self.current.value in COMPARISON_OPS:
                raise self.error("comparisons cannot be chained; use AND")
            return ast.Comparison(op, left, right)
        return left

    def parse_operand(self) -> ast.Expr:
        token = self.current
        if token.kind in (TokenKind.NUMBER, TokenKind.STRING, TokenKind.BOOLEAN):
            self.advance()
            return ast.Literal(token.value)
        if token.kind is TokenKind.IDENT:
            self.advance()
            return ast.Column(token.value)
        if self.at_keyword(*NON_RESERVED_KEYWORDS):
            self.advance()
            return ast.Column(token.value.lower())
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
