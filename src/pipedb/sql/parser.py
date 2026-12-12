"""Recursive-descent SQL parser.

Expression grammar, lowest precedence first::

    expr       := and_expr ("OR" and_expr)*
    and_expr   := not_expr ("AND" not_expr)*
    not_expr   := "NOT" not_expr | comparison
    comparison := operand [("=" | "<>" | "!=" | "<" | "<=" | ">" | ">=") operand]
    operand    := literal | column | param | ("-" | "+") number | "(" expr ")"
"""

from __future__ import annotations

from pipedb.errors import SqlSyntaxError
from pipedb.sql import ast
from pipedb.sql.lexer import NON_RESERVED_KEYWORDS, Token, TokenKind, tokenize

COMPARISON_OPS = {"=": "=", "<>": "<>", "!=": "<>", "<": "<", "<=": "<=", ">": ">", ">=": ">="}

# Each level of parentheses uses about five Python frames, and the default limit is 1000.
MAX_DEPTH = 100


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

    def expect_end(self) -> None:
        if self.current.kind is not TokenKind.EOF:
            raise self.error("expected end of input")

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


def parse_expression(sql: str) -> ast.Expr:
    """Parse ``sql`` as a single expression, such as a ``WHERE`` condition."""
    parser = Parser(sql)
    expr = parser.parse_expr()
    parser.expect_end()
    return expr
