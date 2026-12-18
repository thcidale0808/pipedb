import pytest

from pipedb.errors import PipeDBError, SqlSyntaxError, SqlUnsupportedError
from pipedb.sql.lexer import (
    UNSUPPORTED_OPERATORS,
    Token,
    TokenKind,
    split_statements,
    tokenize,
)


def kinds_values(sql: str) -> list[tuple[TokenKind, object]]:
    return [(t.kind, t.value) for t in tokenize(sql)[:-1]]


def test_keywords_are_case_insensitive() -> None:
    assert kinds_values("select SeLeCt SELECT") == [(TokenKind.KEYWORD, "SELECT")] * 3


def test_unquoted_identifiers_fold_to_lower_case() -> None:
    assert kinds_values("Score _x a1$") == [
        (TokenKind.IDENT, "score"),
        (TokenKind.IDENT, "_x"),
        (TokenKind.IDENT, "a1$"),
    ]


def test_quoted_identifiers_keep_case_and_escape_quotes() -> None:
    assert kinds_values('"Order" "a""b"') == [
        (TokenKind.IDENT, "Order"),
        (TokenKind.IDENT, 'a"b'),
    ]


def test_quoted_keyword_is_an_identifier() -> None:
    assert kinds_values('"select"') == [(TokenKind.IDENT, "select")]


def test_string_literals_with_doubled_quote_escape() -> None:
    assert kinds_values("'it''s' '' ''''") == [
        (TokenKind.STRING, "it's"),
        (TokenKind.STRING, ""),
        (TokenKind.STRING, "'"),
    ]


@pytest.mark.parametrize(
    ("sql", "value"),
    [
        ("42", 42),
        ("0", 0),
        ("1.5", 1.5),
        (".5", 0.5),
        ("2.", 2.0),
        ("1e3", 1000.0),
        ("2.5E-2", 0.025),
    ],
)
def test_numbers(sql: str, value: int | float) -> None:
    [(kind, got)] = kinds_values(sql)
    assert kind is TokenKind.NUMBER
    assert got == value
    assert type(got) is type(value)


def test_booleans() -> None:
    assert kinds_values("TRUE false") == [(TokenKind.BOOLEAN, True), (TokenKind.BOOLEAN, False)]


def test_parameters() -> None:
    assert kinds_values("? $1 $12") == [
        (TokenKind.PARAM, None),
        (TokenKind.PARAM, 1),
        (TokenKind.PARAM, 12),
    ]


def test_operators_longest_match() -> None:
    assert [v for _, v in kinds_values("<= >= <> != < > = ( ) , ; * . -")] == [
        "<=",
        ">=",
        "<>",
        "!=",
        "<",
        ">",
        "=",
        "(",
        ")",
        ",",
        ";",
        "*",
        ".",
        "-",
    ]


def test_comments_are_skipped() -> None:
    sql = "a -- line comment\n/* block\ncomment */ b -- trailing"
    assert kinds_values(sql) == [(TokenKind.IDENT, "a"), (TokenKind.IDENT, "b")]


@pytest.mark.parametrize("newline", ["\n", "\r", "\r\n"])
def test_line_comment_ends_at_any_newline(newline: str) -> None:
    sql = f"a -- comment{newline}b"
    assert kinds_values(sql) == [(TokenKind.IDENT, "a"), (TokenKind.IDENT, "b")]


def test_block_comments_nest() -> None:
    sql = "a /* x /* y */ z */ b /*/ c */"
    assert kinds_values(sql) == [(TokenKind.IDENT, "a"), (TokenKind.IDENT, "b")]


def test_quoted_identifiers_may_be_non_ascii() -> None:
    assert kinds_values('"pre\u00e7o"') == [(TokenKind.IDENT, "pre\u00e7o")]


def test_largest_parameter_number() -> None:
    assert kinds_values("$65535") == [(TokenKind.PARAM, 65535)]


def test_positions_and_eof() -> None:
    tokens = tokenize("  a = 'x'")
    assert tokens == [
        Token(TokenKind.IDENT, "a", 2),
        Token(TokenKind.OP, "=", 4),
        Token(TokenKind.STRING, "x", 6),
        Token(TokenKind.EOF, None, 9),
    ]


@pytest.mark.parametrize(
    ("sql", "position", "fragment"),
    [
        ("a = 'abc", 4, "unterminated string"),
        ("a = 'it''s", 4, "unterminated string"),
        ('"abc', 0, "unterminated identifier"),
        ("a /* x", 2, "unterminated comment"),
        ("a = @", 4, "unexpected character '@'"),
        ("a = $", 4, "expected a number after '$'"),
        ("a = $0", 4, "numbered from $1"),
        ("12abc", 0, "invalid number"),
        ("1.2.3", 0, "invalid number"),
        ('""', 0, "zero-length"),
        ("a /* x /* y */", 2, "unterminated comment"),
        ("a = 1\u00b2", 5, "unexpected character"),
        ("a = $\u00b2", 4, "expected a number after '$'"),
        ("a = \u0661", 4, "unexpected character"),
        ("\u017felect", 0, "unexpected character"),
        ("\u212a", 0, "unexpected character"),
        ("a = " + "9" * 5000, 4, "number is too large"),
        ("a = $" + "9" * 5000, 4, "parameter number is too large"),
        ("a = $65536", 4, "parameter number is too large"),
        ("a < 1e999", 4, "out of range"),
    ],
)
def test_errors_carry_position(sql: str, position: int, fragment: str) -> None:
    with pytest.raises(SqlSyntaxError) as caught:
        tokenize(sql)
    error = caught.value
    assert isinstance(error, PipeDBError)
    assert error.code == "SQL_SYNTAX"
    assert error.position == position
    assert fragment in error.message
    assert f"at position {position}" in str(error)


@pytest.mark.parametrize("op", UNSUPPORTED_OPERATORS)
def test_unsupported_operators_carry_position(op: str) -> None:
    with pytest.raises(SqlUnsupportedError) as caught:
        tokenize(f"a {op} b")
    assert caught.value.code == "SQL_UNSUPPORTED"
    assert caught.value.position == 2
    assert repr(op) in caught.value.message


@pytest.mark.parametrize("sql", ["a : b", "a ! b", "a @ b", "a { b"])
def test_characters_that_only_start_an_operator_are_syntax_errors(sql: str) -> None:
    with pytest.raises(SqlSyntaxError) as caught:
        tokenize(sql)
    assert caught.value.position == 2


@pytest.mark.parametrize(
    ("sql", "op"),
    [("a->b", "->"), ("a->>b", "->>"), ("a<@b", "<@"), ("a!~b", "!~"), ("a||b", "||")],
)
def test_longest_unsupported_operator_wins(sql: str, op: str) -> None:
    with pytest.raises(SqlUnsupportedError) as caught:
        tokenize(sql)
    assert caught.value.position == 1
    assert repr(op) in caught.value.message


@pytest.mark.parametrize(("sql", "op"), [("a<-1", "<"), ("a>-1", ">")])
def test_comparison_with_a_negative_number(sql: str, op: str) -> None:
    assert kinds_values(sql) == [
        (TokenKind.IDENT, "a"),
        (TokenKind.OP, op),
        (TokenKind.OP, "-"),
        (TokenKind.NUMBER, 1),
    ]


def test_unsupported_operators_inside_quotes_and_comments_are_text() -> None:
    sql = """'a::b->c' "c||d" /* / % -> */ -- [~] ->>"""
    assert kinds_values(sql) == [(TokenKind.STRING, "a::b->c"), (TokenKind.IDENT, "c||d")]


def test_tokens_record_whether_an_identifier_was_quoted() -> None:
    assert [token.quoted for token in tokenize('a "a"')] == [False, True, False]


@pytest.mark.parametrize(
    ("sql", "texts"),
    [
        ("", [""]),
        ("a", ["a"]),
        ("a; b;", ["a;", " b;", ""]),
        (";;a", [";", ";", "a"]),
        ("a 'x;''y;' ; b", ["a 'x;''y;' ;", " b"]),
        ('a "x;""y;" ; b', ['a "x;""y;" ;', " b"]),
        ("a -- ; '\n; b", ["a -- ; '\n;", " b"]),
        ("a /* ; /* ' */ ; */ ; b", ["a /* ; /* ' */ ; */ ;", " b"]),
        ("a '--' ; b", ["a '--' ;", " b"]),
        ("a; b 'c; d", ["a;", " b 'c; d"]),
        ("a; b /* c; d", ["a;", " b /* c; d"]),
        ("a ~ [$]; b", ["a ~ [$];", " b"]),
    ],
)
def test_split_statements(sql: str, texts: list[str]) -> None:
    pieces = list(split_statements(sql))
    assert [text for _, text in pieces] == texts
    assert all(sql.startswith(text, start) for start, text in pieces)
    assert "".join(texts) == sql
