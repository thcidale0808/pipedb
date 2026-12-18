"""SQL tokenizer."""

from __future__ import annotations

import math
import re
from collections.abc import Iterator
from dataclasses import dataclass
from enum import Enum

from pipedb.errors import SqlSyntaxError, SqlUnsupportedError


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

# Keywords that Postgres also allows as unquoted column names.
NON_RESERVED_KEYWORDS = frozenset(
    {
        "BEGIN",
        "BY",
        "COMMIT",
        "DELETE",
        "DROP",
        "EXPLAIN",
        "INSERT",
        "ROLLBACK",
        "SET",
        "SHOW",
        "UPDATE",
        "VALUES",
    }
)

# The Postgres wire protocol counts parameters in 16 bits.
MAX_PARAM = 65535

OPERATORS = ("<>", "!=", "<=", ">=", "=", "<", ">", "(", ")", ",", ";", "*", ".", "-", "+")

# Postgres operators that pipedb recognises but has no token for. The parser never sees them, so
# the lexer reports them.
UNSUPPORTED_OPERATORS = (
    *("::", "||", "/", "%", "[", "]", "~"),
    *("^", "&", "|", "#", "!~", "@>", "<@", "->", "->>"),
)

# Longest first across both, so "<=" wins over "<" and "->" over "-".
_ALL_OPERATORS = sorted(OPERATORS + UNSUPPORTED_OPERATORS, key=len, reverse=True)


_COMMENT_MARK = re.compile(r"/\*|\*/")

# A ";" and whatever can hide one. A doubled quote reads as two strings side by side, and an
# unclosed quote reaches the end of the text.
_SPLIT_MARK = re.compile(r""";|'[^']*(?:'|\Z)|"[^"]*(?:"|\Z)|--[^\r\n]*|/\*""")


@dataclass(frozen=True, slots=True)
class Token:
    """One token.

    ``value`` is: the upper-cased word for KEYWORD; the name for IDENT (unquoted names are
    folded to lower case, as Postgres does); the decoded text for STRING; an int or float for
    NUMBER; a bool for BOOLEAN; the operator text for OP; for PARAM, ``None`` for ``?`` and
    the int ``n`` for ``$n``. ``pos`` is the 0-based offset of the token's first character.
    ``quoted`` is true for a ``"quoted"`` IDENT, which never stands for a bare word like TO.
    """

    kind: TokenKind
    value: object
    pos: int
    quoted: bool = False


# ASCII only: str.isdigit() accepts characters int() rejects, such as "\u00b2", and
# str.upper() maps some non-ASCII letters to ASCII ones. Quoted identifiers may hold any text.
def _is_digit(ch: str) -> bool:
    return "0" <= ch <= "9"


def _is_ident_start(ch: str) -> bool:
    return ch == "_" or (ch.isascii() and ch.isalpha())


def _is_ident_part(ch: str) -> bool:
    return ch == "$" or _is_ident_start(ch) or _is_digit(ch)


def tokenize(sql: str) -> list[Token]:
    """Split ``sql`` into tokens, ending with one EOF token."""
    return list(iter_tokens(sql))


def iter_tokens(sql: str) -> Iterator[Token]:
    """Yield the tokens of ``sql`` as they are read, ending with one EOF token."""
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch.isspace():
            i += 1
        elif sql.startswith("--", i):
            while i < n and sql[i] not in "\r\n":
                i += 1
        elif sql.startswith("/*", i):
            i = skip_block_comment(sql, i)
        elif ch == "'":
            value, i_next = _read_quoted(sql, i, "'", "string")
            yield Token(TokenKind.STRING, value, i)
            i = i_next
        elif ch == '"':
            value, i_next = _read_quoted(sql, i, '"', "identifier")
            if value == "":
                raise SqlSyntaxError("zero-length quoted identifier", position=i)
            yield Token(TokenKind.IDENT, value, i, quoted=True)
            i = i_next
        elif _is_digit(ch) or (ch == "." and i + 1 < n and _is_digit(sql[i + 1])):
            value, i_next = _read_number(sql, i)
            yield Token(TokenKind.NUMBER, value, i)
            i = i_next
        elif _is_ident_start(ch):
            start = i
            while i < n and _is_ident_part(sql[i]):
                i += 1
            word = sql[start:i]
            upper = word.upper()
            if upper in ("TRUE", "FALSE"):
                yield Token(TokenKind.BOOLEAN, upper == "TRUE", start)
            elif upper in KEYWORDS:
                yield Token(TokenKind.KEYWORD, upper, start)
            else:
                yield Token(TokenKind.IDENT, word.lower(), start)
        elif ch == "?":
            yield Token(TokenKind.PARAM, None, i)
            i += 1
        elif ch == "$":
            number, i_next = read_param(sql, i)
            yield Token(TokenKind.PARAM, number, i)
            i = i_next
        else:
            op = next((op for op in _ALL_OPERATORS if sql.startswith(op, i)), None)
            if op is None:
                raise SqlSyntaxError(f"unexpected character {ch!r}", position=i)
            if op in UNSUPPORTED_OPERATORS:
                raise SqlUnsupportedError(f"{op!r} is not supported", position=i)
            yield Token(TokenKind.OP, op, i)
            i += len(op)
    yield Token(TokenKind.EOF, None, n)


def split_statements(sql: str) -> Iterator[tuple[int, str]]:
    """Yield the offset and text of each statement in ``sql``, up to and including its ``;``.

    The text after the last ``;`` comes last, and any of the texts may hold no statement. Text
    that is not valid SQL is split too: reading the statement it belongs to reports the error.
    """
    start = end = 0
    while (match := _SPLIT_MARK.search(sql, end)) is not None:
        end = match.end()
        if match[0] == ";":
            yield start, sql[start:end]
            start = end
        elif match[0] == "/*":
            try:
                end = skip_block_comment(sql, match.start())
            except SqlSyntaxError:  # unterminated, so it hides the rest of the text
                break
    yield start, sql[start:]


def read_param(sql: str, start: int) -> tuple[int, int]:
    """Return the number of the ``$n`` parameter at ``start``, and the offset after it."""
    i = start + 1
    while i < len(sql) and _is_digit(sql[i]):
        i += 1
    if i == start + 1:
        raise SqlSyntaxError("expected a number after '$'", position=start)
    number = _to_int(sql[start + 1 : i], start, "parameter number")
    if number == 0:
        raise SqlSyntaxError("parameters are numbered from $1", position=start)
    if number > MAX_PARAM:
        raise SqlSyntaxError("parameter number is too large", position=start)
    return number, i


def skip_block_comment(sql: str, start: int) -> int:
    """Return the offset after the comment at ``start``; comments nest, as in Postgres."""
    depth = 0
    for match in _COMMENT_MARK.finditer(sql, start):
        depth += 1 if match.group() == "/*" else -1
        if depth == 0:
            return match.end()
    raise SqlSyntaxError("unterminated comment", position=start)


def _to_int(text: str, start: int, what: str) -> int:
    try:
        return int(text)
    except ValueError as exc:  # Python limits how many digits int() converts
        raise SqlSyntaxError(f"{what} is too large", position=start) from exc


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
    while i < n and _is_digit(sql[i]):
        i += 1
    if i < n and sql[i] == ".":
        is_float = True
        i += 1
        while i < n and _is_digit(sql[i]):
            i += 1
    if i < n and sql[i] in "eE":
        j = i + 1
        if j < n and sql[j] in "+-":
            j += 1
        if j < n and _is_digit(sql[j]):
            is_float = True
            i = j
            while i < n and _is_digit(sql[i]):
                i += 1
    if i < n and (_is_ident_part(sql[i]) or sql[i] == "."):
        raise SqlSyntaxError("invalid number", position=start)
    text = sql[start:i]
    if not is_float:
        return _to_int(text, start, "number"), i
    value = float(text)
    if not math.isfinite(value):
        raise SqlSyntaxError("number is out of range", position=start)
    return value, i
