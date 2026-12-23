"""Run one SQL corpus through Python and Rust pipedb and compare everything they answer.

Each statement is described and then executed, against one database per side that the corpus
fills as it goes. The error cases come from the parametrized lists of the Python SQL tests.
"""

import importlib.util
import json
import re
import subprocess
from pathlib import Path
from types import ModuleType

import pipedb
from pipedb.errors import PipeDBError

_TESTS = Path(__file__).parents[1]


def _module(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(f"parity_{name}", _TESTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _cases(module: ModuleType, test: str) -> list:
    """Return the parameter sets of a test's first ``parametrize`` mark."""
    return list(getattr(module, test).pytestmark[0].args[1])


def _from_python_tests() -> list[str]:
    lexer = _module("test_sql_lexer")
    statements = _module("test_sql_statement_parser")
    expressions = _module("test_sql_expression_parser")
    planner = _module("test_sql_planner")

    sql = [case[0] for case in _cases(lexer, "test_errors_carry_position")]
    sql += [f"a {op} b" for op in _cases(lexer, "test_unsupported_operators_carry_position")]
    sql += _cases(lexer, "test_characters_that_only_start_an_operator_are_syntax_errors")
    for test in (
        "test_select",
        "test_explain",
        "test_session_and_transaction_statements",
        "test_syntax_errors_carry_position",
        "test_unsupported_syntax",
    ):
        sql += [case[0] for case in _cases(statements, test)]
    sql += [
        f"CREATE TABLE typed (a {name}) ORDER BY (a)"
        for name in _cases(statements, "test_unknown_type_is_schema_error")
    ]

    conditions = [case[0] for case in _cases(expressions, "test_syntax_errors_report_position")]
    conditions += [case[0] for case in _cases(planner, "test_other_conditions_prune_nothing")]
    conditions += [case[0] for case in _cases(planner, "test_bool_column_is_a_condition")]
    conditions += [
        case[0] for case in _cases(planner, "test_range_on_the_first_sort_key_column_prunes_parts")
    ]
    conditions += _cases(planner, "test_incompatible_types_fail_at_plan_time")
    conditions += _cases(planner, "test_compatible_types_are_accepted")
    conditions += _cases(planner, "test_format_expr_round_trips")
    sql += [f"SELECT a FROM t WHERE {condition}" for condition in conditions]
    sql += [f"EXPLAIN SELECT b FROM t WHERE {condition}" for condition in conditions]
    return sql


_SETUP = [
    "CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a, b)",
    "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 0.5, TRUE), (-3, 'é', 1e-7, FALSE)",
    "INSERT INTO t (a, b, c, d) VALUES (10, 'y', 1e16, TRUE), (19, 'x', -0.0, FALSE)",
    "INSERT INTO t (a, b, c, d) VALUES (20, 'it''s', 2, TRUE), (29, 'x\ty', 2.5, TRUE)",
    "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 100, FALSE), "
    "(9007199254740993, '', 9007199254740992, TRUE)",
    'CREATE TABLE "Order" ("Id" INT, "current_user" TEXT) ORDER BY ("Id")',
    'INSERT INTO "Order" ("current_user", "Id") VALUES (\'ann\', 2), (\'bob\', 1)',
    "CREATE TABLE tables (a INT) ORDER BY (a)",
    "CREATE TABLE public.pg_class (a INT) ORDER BY (a)",
]

_ORDER_BY = ["a", "a, b", "a DESC", "b", "c DESC, a", "d, a DESC, b", "c", "a, a DESC, b"]

_WHERE = [
    "a = 1",
    "a <> 1",
    "a < 10 OR b = 'x' AND d",
    "(a < 10 OR b = 'x') AND d",
    "a > c",
    "a = c",
    "c = 9007199254740993",
    "a = 9007199254740992.0",
    "a < 100000000000000000000",
    "a > -100000000000000000000",
    "c < 100000000000000000000000",
    "100000000000000000000 = 100000000000000000000",
    "c > 1e-7",
    "c = 0",
    "d",
    "NOT d AND a > 0",
    "d = (a > 0)",
    "b = 'é'",
    "b < 'y'",
    "a >= 10 AND a < 20",
    "a > 100",
    "FALSE",
    "b = current_user",
    "b = version()",
    "\u001ca\u001d=\u001e1\u001f",
    "é = 1",
    "a = 'é\u2028\t'",
    " AND ".join(["a = 1"] * 500),
    " OR ".join(["a = 1"] * 500),
    "(" * 100 + "d" + ")" * 100,
    "(" * 101 + "d" + ")" * 101,
    "NOT " * 101 + "d",
]

_VIRTUAL = [
    f"SELECT * FROM {table}"
    for table in (
        "pg_namespace",
        "pg_database",
        "pg_catalog.pg_class",
        "pg_attribute",
        "pg_type",
        "pg_catalog.pg_namespace",
        "pg_catalog.pg_database",
        "pg_catalog.pg_attribute",
        "pg_catalog.pg_type",
        "information_schema.tables",
        "information_schema.columns",
        "tables",
        "public.pg_class",
        "pg_catalog.users",
        "nope.users",
        "information_schema.pg_class",
    )
] + [
    "SELECT column_name FROM information_schema.columns "
    "ORDER BY numeric_precision, column_name DESC",
    "SELECT column_name FROM information_schema.columns ORDER BY numeric_precision DESC",
    "SELECT column_name FROM information_schema.columns WHERE NOT numeric_precision = 64",
    "SELECT column_name FROM information_schema.columns "
    "WHERE NOT (numeric_precision = 64 AND TRUE)",
    "SELECT relname FROM pg_class WHERE relkind = 'r' ORDER BY relname",
    "EXPLAIN ANALYZE SELECT relname FROM pg_class WHERE relname = 't'",
    "SELECT oid FROM pg_class WHERE oid = 'x'",
    "SELECT oid FROM pg_class WHERE oid = version()",
    "SELECT nope FROM pg_class",
    "INSERT INTO pg_type (oid) VALUES (1)",
    "  INSERT INTO information_schema.tables (oid) VALUES (1)",
    "CREATE TABLE pg_type (id INT) ORDER BY (id)",
]

_OTHER = [
    "SELECT version(), pg_catalog.current_database(), current_user, current_schema",
    "SELECT current_schema(), current_catalog, session_user",
    "SHOW server_version",
    "SHOW datestyle",
    'SHOW "DATESTYLE"',
    "SHOW TIME ZONE",
    "SHOW TRANSACTION ISOLATION LEVEL",
    "SHOW session_authorization",
    "SHOW ALL",
    "\n\n  SHOW nope",
    "BEGIN READ ONLY",
    "COMMIT;",
    "ROLLBACK",
    "DEALLOCATE ALL",
    "DEALLOCATE s",
    "SET client_encoding TO 'UTF8'",
    "",
    "-- nothing",
    "SELECT * FROM t LIMIT 0",
    "SELECT * FROM t LIMIT 1000000000000000000000000000000",
    "EXPLAIN SELECT * FROM t LIMIT 1000000000000000000000000000000",
    "EXPLAIN SELECT b FROM t WHERE a >= 10 AND c < 4 ORDER BY c DESC LIMIT 5",
    "EXPLAIN ANALYZE SELECT b FROM t WHERE a >= 10 AND c < 4 ORDER BY c DESC LIMIT 5",
    "EXPLAIN ANALYZE SELECT * FROM t LIMIT 1",
    'EXPLAIN SELECT "Id" FROM "Order" WHERE "current_user" = \'a\nb\' LIMIT 1',
    "EXPLAIN SELECT a FROM t WHERE c = -1e16 OR c = 1e-7 OR c = 1.5e300 OR b = 'a\\\n'",
    "INSERT INTO t (a, b, c, d) VALUES (9223372036854775808, 'x', 1, TRUE)",
    "INSERT INTO t (a, b, c, d) VALUES (1, 9223372036854775808, 1, TRUE)",
    "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 1, 9223372036854775808)",
    f"INSERT INTO t (a, b, c, d) VALUES (1, 'x', {'1' * 400}, TRUE)",
    "INSERT INTO t (a, b, c, d) VALUES (1, 'x', 9223372036854775808, TRUE)",
    "INSERT INTO t (a, b, c) VALUES (9223372036854775808, 'x', 1)",
    "INSERT INTO nope (a) VALUES (9223372036854775808)",
    "INSERT INTO t (a) VALUES (1)",
    "INSERT INTO t (a, b, c, d) VALUES ('x', 'x', 1, TRUE)",
    "CREATE TABLE t (a INT) ORDER BY (a)",
    "CREATE TABLE bad (a INT, a INT) ORDER BY (a)",
    "CREATE TABLE bad (a INT) ORDER BY (b)",
    "SELECT c FROM t ORDER BY c",
]

_PARAMETERS = [
    ("SELECT * FROM t WHERE a = ?", [1]),
    ("SELECT * FROM t WHERE a = $1 OR b = $2 OR a = $1", [1, "x"]),
    ("SELECT * FROM t WHERE a >= ? AND b <> ? LIMIT ?", [2, "x", 2]),
    ("SELECT * FROM t WHERE ? OR c = ?", [False, 1]),
    ("SELECT * FROM t WHERE $1", [True]),
    ("SELECT * FROM t WHERE $1 = 5 AND 1.5 < $2", [5, 2.0]),
    ("SELECT * FROM t WHERE (a = 1) = $1", [True]),
    ("SELECT * FROM t WHERE $1 = $2", ["a", "a"]),
    ("SELECT * FROM t WHERE a = $3", [1, 2, 3]),
    ("EXPLAIN SELECT a FROM t WHERE a = ? LIMIT ?", [25, 1]),
    ("EXPLAIN SELECT a FROM t WHERE b = ?", ["é\u2028\U000e0001"]),
    ("SELECT * FROM t WHERE a = ?", []),
    ("SELECT * FROM t WHERE a = ?", [1, 2]),
    ("SELECT * FROM t WHERE a = $2", [1]),
    ("SELECT * FROM t", [1]),
    ("BEGIN", [1]),
    ("SELECT * FROM t WHERE a = ?", ["1"]),
    ("SELECT * FROM t WHERE a = ?", [None]),
    ("SELECT * FROM t WHERE ?", [1]),
    ("SELECT * FROM t LIMIT ?", [-1]),
    ("SELECT * FROM t LIMIT ?", [1.0]),
    ("SELECT * FROM t LIMIT ?", [True]),
    ("SELECT * FROM t LIMIT ?", ["it's"]),
    ("INSERT INTO t (a, b, c, d) VALUES (?, 'x', 1, TRUE)", ["1"]),
    ("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", [5, "p", 1, True]),
    ("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", [5, "p", 1]),
    ("SELECT * FROM t WHERE b = 'p'", []),
]


def corpus() -> list[tuple[str, list]]:
    """Return every statement with its parameters, in the order they run."""
    sql = [f"SELECT * FROM t WHERE {where}" for where in _WHERE]
    sql += [f"EXPLAIN SELECT c FROM t WHERE {where}" for where in _WHERE]
    sql += [f"SELECT * FROM t ORDER BY {keys}" for keys in _ORDER_BY]
    sql += [f"EXPLAIN ANALYZE SELECT c, a, c FROM t ORDER BY {keys} LIMIT 3" for keys in _ORDER_BY]
    sql = [*_SETUP, *sql, *_VIRTUAL, *_OTHER, *_from_python_tests()]
    return [(statement, []) for statement in sql] + _PARAMETERS


def requests() -> list[dict]:
    return [
        {"sql": sql, "params": params, "describe": describe}
        for sql, params in corpus()
        for describe in (True, False)
    ]


def answer(db, request: dict) -> dict:
    """Answer ``request`` with the Python Database, shaped as ``pipedb sql`` answers."""
    try:
        if request["describe"]:
            description = db.describe(request["sql"])
            return {
                "param_types": list(description.param_types),
                "columns": [list(column) for column in description.columns],
            }
        result = db.execute(request["sql"], request["params"])
        rows = [list(row) for row in result]
        columns = [list(column) for column in result.columns]
        return {"columns": columns, "rows": rows, "tag": result.tag}
    except PipeDBError as error:
        position = getattr(error, "position", None)
        return {"error": {"code": error.code, "message": error.message, "position": position}}


def masked(response: dict) -> str:
    """Return ``response`` as text, without the times and byte counts of EXPLAIN ANALYZE."""
    text = json.dumps(response, sort_keys=True)
    text = re.sub(r"(time=|Time: )\d+\.\d{3} ms", r"\1_ ms", text)
    return re.sub(r"bytes_read=\d+", "bytes_read=_", text)


def run_rust(binary: Path, data_dir: Path, sent: list[dict]) -> list[dict]:
    lines = "".join(json.dumps(request) + "\n" for request in sent)
    done = subprocess.run(
        [binary, "sql", data_dir], input=lines.encode(), capture_output=True, timeout=120
    )
    assert done.returncode == 0, done.stderr.decode()
    # Not splitlines(), which also splits at U+2028 inside a string.
    return [json.loads(line) for line in done.stdout.decode().split("\n") if line]


def test_sql_answers_match(rust_binary: Path, tmp_path: Path) -> None:
    sent = requests()
    received = run_rust(rust_binary, tmp_path / "rust", sent)
    assert len(received) == len(sent)
    with pipedb.open(tmp_path / "python") as db:
        for request, rust in zip(sent, received, strict=True):
            assert masked(rust) == masked(answer(db, request)), request
