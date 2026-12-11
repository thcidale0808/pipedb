"""SQL tokenizer."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from pipedb.errors import SqlSyntaxError


class TokenKind(Enum):
    KEYWORD = "keyword"
    IDENT = "ident"
    STRING = "string"
    NUMBER = "number"
    BOOLEAN = "boolean"
    PARAM = "param"
    OP = "op"
    EOF = "eof"


KEYWORDS = frozenset(
    {
        "ALL",
        "ANALYZE",
        "AND",
        "AS",
        "ASC",
        "BEGIN",
        "BY",
        "COMMIT",
        "CREATE",
        "DELETE",
        "DESC",
        "DISTINCT",
        "DROP",
        "EXPLAIN",
        "FROM",
        "GROUP",
        "HAVING",
        "INNER",
        "INSERT",
        "INTO",
        "JOIN",
        "LEFT",
        "LIMIT",
        "NOT",
        "NULL",
        "OFFSET",
        "ON",
        "OR",
        "ORDER",
        "RIGHT",
        "ROLLBACK",
        "SELECT",
        "SET",
        "SHOW",
        "TABLE",
        "UNION",
        "UPDATE",
        "VALUES",
        "WHERE",
    }
)

# Longest first, so "<=" wins over "<".
OPERATORS = ("<>", "!=", "<=", ">=", "=", "<", ">", "(", ")", ",", ";", "*", ".", "-", "+")


@dataclass(frozen=True, slots=True)
class Token:
    """One token.

    ``value`` is: the upper-cased word for KEYWORD; the name for IDENT (unquoted names are
    folded to lower case, as Postgres does); the decoded text for STRING; an int or float for
    NUMBER; a bool for BOOLEAN; the operator text for OP; for PARAM, ``None`` for ``?`` and
    the int ``n`` for ``$n``. ``pos`` is the 0-based offset of the token's first character.
    """

    kind: TokenKind
    value: object
    pos: int


def _is_ident_start(ch: str) -> bool:
    return ch == "_" or ch.isalpha()


def _is_ident_part(ch: str) -> bool:
    return ch == "_" or ch == "$" or ch.isalnum()


def tokenize(sql: str) -> list[Token]:
    """Split ``sql`` into tokens, ending with one EOF token."""
    tokens: list[Token] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
        elif sql.startswith("--", i):
            end = sql.find("\n", i)
            i = n if end == -1 else end + 1
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            if end == -1:
                raise SqlSyntaxError("unterminated comment", position=i)
            i = end + 2
        elif ch == "'":
            value, i_next = _read_quoted(sql, i, "'", "string")
            tokens.append(Token(TokenKind.STRING, value, i))
            i = i_next
        elif ch == '"':
            value, i_next = _read_quoted(sql, i, '"', "identifier")
            if value == "":
                raise SqlSyntaxError("zero-length quoted identifier", position=i)
            tokens.append(Token(TokenKind.IDENT, value, i))
            i = i_next
        elif ch.isdigit() or (ch == "." and i + 1 < n and sql[i + 1].isdigit()):
            value, i_next = _read_number(sql, i)
            tokens.append(Token(TokenKind.NUMBER, value, i))
            i = i_next
        elif _is_ident_start(ch):
            start = i
            while i < n and _is_ident_part(sql[i]):
                i += 1
            word = sql[start:i]
            upper = word.upper()
            if upper in ("TRUE", "FALSE"):
                tokens.append(Token(TokenKind.BOOLEAN, upper == "TRUE", start))
            elif upper in KEYWORDS:
                tokens.append(Token(TokenKind.KEYWORD, upper, start))
            else:
                tokens.append(Token(TokenKind.IDENT, word.lower(), start))
        elif ch == "?":
            tokens.append(Token(TokenKind.PARAM, None, i))
            i += 1
        elif ch == "$":
            start = i
            i += 1
            while i < n and sql[i].isdigit():
                i += 1
            if i == start + 1:
                raise SqlSyntaxError("expected a number after '$'", position=start)
            number = int(sql[start + 1 : i])
            if number == 0:
                raise SqlSyntaxError("parameters are numbered from $1", position=start)
            tokens.append(Token(TokenKind.PARAM, number, start))
        else:
            for op in OPERATORS:
                if sql.startswith(op, i):
                    tokens.append(Token(TokenKind.OP, op, i))
                    i += len(op)
                    break
            else:
                raise SqlSyntaxError(f"unexpected character {ch!r}", position=i)
    tokens.append(Token(TokenKind.EOF, None, n))
    return tokens


def _read_quoted(sql: str, start: int, quote: str, what: str) -> tuple[str, int]:
    """Read a quoted string or identifier; a doubled quote stands for one quote."""
    parts: list[str] = []
    i = start + 1
    while True:
        end = sql.find(quote, i)
        if end == -1:
            raise SqlSyntaxError(f"unterminated {what}", position=start)
        parts.append(sql[i:end])
        if sql.startswith(quote * 2, end):
            parts.append(quote)
            i = end + 2
        else:
            return "".join(parts), end + 1


def _read_number(sql: str, start: int) -> tuple[int | float, int]:
    n = len(sql)
    i = start
    is_float = False
    while i < n and sql[i].isdigit():
        i += 1
    if i < n and sql[i] == ".":
        is_float = True
        i += 1
        while i < n and sql[i].isdigit():
            i += 1
    if i < n and sql[i] in "eE":
        j = i + 1
        if j < n and sql[j] in "+-":
            j += 1
        if j < n and sql[j].isdigit():
            is_float = True
            i = j
            while i < n and sql[i].isdigit():
                i += 1
    if i < n and (_is_ident_part(sql[i]) or sql[i] == "."):
        raise SqlSyntaxError("invalid number", position=start)
    text = sql[start:i]
    return (float(text) if is_float else int(text)), i
