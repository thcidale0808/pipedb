"""Run the README's snippets in order, and check its reference lists against the code."""

import ast as python_ast
import re
import shlex
import subprocess
import sys
from itertools import pairwise
from pathlib import Path

import pytest

import pipedb
from pipedb.core.types import ColumnType
from pipedb.dbapi import DatabaseError, _WrapErrors
from pipedb.errors import SqlUnsupportedError
from pipedb.pg import server as server_module
from pipedb.pg.messages import DataRow
from pipedb.pg.server import SQLSTATES, Server
from pipedb.sql import parser as parser_module
from pipedb.sql.lexer import UNSUPPORTED_OPERATORS
from pipedb.sql.parser import TYPE_NAMES, Parser, parse

from .psql_queries import COMMANDS
from .test_pg_server import Client, running

README = (Path(__file__).parent.parent / "README.md").read_text(encoding="utf-8")


def section(title: str) -> str:
    """Return the text under a heading, up to the next heading of the same or a higher level."""
    heading = re.search(rf"^(#+) {re.escape(title)}\n", README, re.M)
    rest = README[heading.end() :]
    end = re.search(rf"^#{{1,{len(heading[1])}}} ", rest, re.M)
    return rest[: end.start()] if end else rest


def blocks(text: str) -> list[tuple[str, str]]:
    """Return the language and contents of each fenced block."""
    return re.findall(r"^```(\w+)\n(.*?)^```$", text, re.M | re.S)


def statements(text: str) -> list[str]:
    """Return the statements in the SQL blocks, which have one on each line."""
    lines = [
        line for language, code in blocks(text) if language == "sql" for line in code.split("\n")
    ]
    return [line for line in lines if line and not line.startswith("--")]


def table(text: str, first_column: str) -> list[list[str]]:
    """Return the cells of the Markdown table whose header starts with ``first_column``."""
    rows = re.search(rf"^\| {first_column} \|.*\n\| ---.*\n((?:\|.*\n)+)", text, re.M)[1]
    return [[cell.strip() for cell in row.strip("|").split("|")] for row in rows.splitlines()]


def quoted(text: str) -> list[str]:
    return re.findall(r"`([^`]+)`", text)


def without_times(output: str) -> str:
    return re.sub(r"\d+\.\d{3} ms", "N ms", output)


def psql_rows(output: str) -> list[tuple[str, ...]]:
    """Return the cells of a table that psql printed, without its title, header and row count."""
    _, rows = re.split(r"^-[-+]+\n", output, flags=re.M)
    lines = [line for line in rows.splitlines() if not re.fullmatch(r"\(\d+ rows?\)", line)]
    return [tuple(cell.strip() for cell in line.split("|")) for line in lines]


def described_column(
    name: str, type_name: str, default: str, not_null: str, collation: str, *_: str
) -> tuple[str, ...]:
    """Return what ``\\d`` prints for a row of its query for the columns of a Table."""
    return name, type_name, collation, "not null" if not_null == "t" else "", default


def test_walkthrough(tmp_path: Path) -> None:
    walkthrough = blocks(section("Walkthrough"))
    python = [pair for pair in pairwise(walkthrough) if pair[0][0] == "python"]
    psql = [pair for pair in pairwise(walkthrough) if pair[0][1].startswith("psql ")]
    assert (len(python), len(psql)) == (4, 4)

    for (_, code), (language, expected) in python:
        assert language == "text"
        done = subprocess.run(
            [sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True, timeout=60
        )
        assert done.returncode == 0, done.stderr
        assert without_times(done.stdout) == without_times(expected)

    with pipedb.open(tmp_path / "data") as db, running(Server(db, port=0)) as server:
        client = Client(server.server_address[1])
        client.start()
        for (_, command), (language, expected) in psql:
            assert language == "text"
            *options, sql = shlex.split(command)
            assert options == ["psql", "-h", "127.0.0.1", "-c"]
            *messages, complete = client.query(COMMANDS.get(sql, sql))
            rows = [message.values for message in messages if isinstance(message, DataRow)]
            if rows:
                cells = [tuple((value or b"").decode() for value in row) for row in rows]
                if sql.startswith(r"\d "):
                    cells = [described_column(*row) for row in cells]
                assert cells == psql_rows(expected)
                assert complete.tag == f"SELECT {len(rows)}"
            else:
                assert complete.tag == expected.strip()
        client.socket.close()

        for sql in statements(section("DBeaver")) + supported_statements():
            list(db.execute(sql))


def supported_statements() -> list[str]:
    return statements(section("SQL").partition("### Unsupported SQL")[0])


def test_types_match_the_parser() -> None:
    documented = {}
    for name, aliases, python in table(section("SQL"), "Type"):
        column_type = ColumnType(quoted(python)[0])
        for alias in quoted(name) + quoted(aliases):
            documented[alias.lower()] = column_type
    assert documented.pop("double precision") is ColumnType.FLOAT
    del documented["varchar(n)"], documented["n"]
    assert documented == TYPE_NAMES


def test_unsupported_examples_cover_every_case(data_dir: Path, monkeypatch) -> None:
    raised = set()
    create_error = Parser.unsupported

    def unsupported(self, *args):
        frame = sys._getframe(1)
        if frame.f_code is Parser._not_supported.__code__:
            frame = frame.f_back
        raised.add(frame.f_lineno)
        return create_error(self, *args)

    monkeypatch.setattr(Parser, "unsupported", unsupported)
    with pipedb.open(data_dir) as db:
        for sql in statements(section("Unsupported SQL")):
            with pytest.raises(SqlUnsupportedError):
                db.execute(sql)
                pytest.fail(f"pipedb runs {sql}")
    # One word is enough for the cases that take any of a list; the next test checks the lists.
    with pytest.raises(SqlUnsupportedError):
        parse("DROP TABLE t")

    source = Path(parser_module.__file__).read_text(encoding="utf-8")
    cases = {
        node.exc.lineno: python_ast.get_source_segment(source, node)
        for node in python_ast.walk(python_ast.parse(source))
        if isinstance(node, python_ast.Raise)
        and isinstance(node.exc, python_ast.Call)
        and isinstance(node.exc.func, python_ast.Attribute)
        and node.exc.func.attr in ("unsupported", "_not_supported")
    }
    assert len(cases) > 40
    assert [cases[line] for line in sorted(cases.keys() - raised)] == []


@pytest.mark.parametrize(
    ("start", "words"),
    [
        (
            "Statements that start with",
            parser_module.UNSUPPORTED_STATEMENTS + parser_module.UNSUPPORTED_STATEMENT_WORDS,
        ),
        ("- Clauses:", parser_module.UNSUPPORTED_CLAUSES + parser_module.UNSUPPORTED_CLAUSE_WORDS),
        ("- Predicates:", (*parser_module.PREDICATE_WORDS, "NOT")),
        ("- Table constraints:", parser_module.TABLE_CONSTRAINT_WORDS),
        ("- Column constraints:", ("NULL", "NOT NULL", *parser_module.COLUMN_CONSTRAINT_WORDS)),
        ("- Table options:", ("AS", "ON", *parser_module.TABLE_OPTION_WORDS)),
    ],
)
def test_unsupported_words_match_the_parser(start: str, words: tuple[str, ...]) -> None:
    text = section("Unsupported SQL")
    item = re.split(r"\n\n|\n- ", text[text.index(start) :])[0]
    assert sorted(quoted(item)) == sorted(word.upper() for word in words)


def test_unsupported_operators_match_the_lexer() -> None:
    item = re.search(r"^Operators,.*?\n\n", section("Unsupported SQL"), re.M | re.S)[0]
    assert sorted(quoted(item)) == sorted(UNSUPPORTED_OPERATORS)


def test_error_codes_match_the_server_and_the_driver() -> None:
    documented = {
        code.strip("`"): (sqlstate.strip("`"), exception.strip("`"))
        for code, sqlstate, exception, _ in table(section("Errors"), "Code")
    }
    # The Server raises PROTOCOL_VIOLATION itself, so only its SQLSTATE is public.
    assert documented == {
        code: (sqlstate, _WrapErrors.CLASSES.get(code, DatabaseError).__name__)
        for code, sqlstate in SQLSTATES.items()
        if code != "PROTOCOL_VIOLATION"
    }


def test_server_sqlstates_match_the_server() -> None:
    documented = [
        state for states, _ in table(section("Errors"), "SQLSTATE") for state in quoted(states)
    ]
    assert sorted(documented) == sorted(
        {
            value
            for name, value in vars(server_module).items()
            if name.isupper() and isinstance(value, str) and re.fullmatch(r"[0-9A-Z]{5}", value)
        }
    )
