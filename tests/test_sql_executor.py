import os
import random
from collections import Counter
from enum import IntEnum

import pytest

import pipedb
from pipedb.core import scan
from pipedb.core.jsonl import JsonlFile
from pipedb.core.types import ColumnType
from pipedb.errors import (
    CorruptionError,
    LockedError,
    PipeDBError,
    SchemaError,
    SqlSyntaxError,
    SqlUnsupportedError,
    TableExistsError,
    TableNotFoundError,
    ValidationError,
)
from pipedb.sql import planner
from pipedb.sql.executor import Result, RowLayout

COLUMNS = ["a", "b", "c", "d"]


@pytest.fixture
def db(data_dir):
    with pipedb.open(data_dir) as db:
        db.execute(
            "CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a, b)"
        )
        yield db


@pytest.fixture
def mixed(db):
    """Fill ``t`` with Parts of different sizes whose Sort Key ranges overlap.

    Returns the rows in Sort Key order, with ties in insertion order.
    """
    rng = random.Random(27)
    rows = []
    for size in (1, 40, 7, 100, 3):
        part = [
            (rng.randrange(-9, 10), rng.choice("xyzé"), rng.randrange(8) / 2, rng.random() < 0.5)
            for _ in range(size)
        ]
        db.insert_from_statement("t", COLUMNS, part)
        rows += sorted(part, key=lambda row: row[:2])
    return sorted(rows, key=lambda row: row[:2])


@pytest.fixture
def reads(monkeypatch):
    """Count the column files read from each Part directory."""
    counts = Counter()
    read_column = scan.read_column

    def record_read(path):
        counts[path.parent.name] += 1
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", record_read)
    return counts


def _fill(db, parts: int) -> None:
    for start in range(0, parts * 10, 10):
        rows = [(start + n, "x", 0.5, True) for n in range(10)]
        db.insert_from_statement("t", COLUMNS, rows)


# -- queries against a Python reference ------------------------------------------------


@pytest.mark.parametrize(
    ("where", "params", "expected"),
    [
        ("a = 3", (), lambda a, b, c, d: a == 3),
        ("a <> 3", (), lambda a, b, c, d: a != 3),
        ("a < 0", (), lambda a, b, c, d: a < 0),
        ("a <= 0", (), lambda a, b, c, d: a <= 0),
        ("c > 2", (), lambda a, b, c, d: c > 2),
        ("c >= 1.5", (), lambda a, b, c, d: c >= 1.5),
        ("a > c", (), lambda a, b, c, d: a > c),
        ("b = 'é'", (), lambda a, b, c, d: b == "é"),
        ("d", (), lambda a, b, c, d: d),
        ("NOT d AND a > 0", (), lambda a, b, c, d: not d and a > 0),
        ("a = 1 OR b = 'x' AND d", (), lambda a, b, c, d: a == 1 or b == "x" and d),
        ("(a = 1 OR b = 'x') AND d", (), lambda a, b, c, d: (a == 1 or b == "x") and d),
        ("d = (a > 0)", (), lambda a, b, c, d: d == (a > 0)),
        ("FALSE", (), lambda a, b, c, d: False),
        ("a >= ? AND b <> ?", (2, "x"), lambda a, b, c, d: a >= 2 and b != "x"),
        ("b = $2 OR a = $1 OR b = $2", (4, "y"), lambda a, b, c, d: b == "y" or a == 4),
        ("? OR c = ?", (False, 1), lambda a, b, c, d: c == 1),
    ],
)
def test_where_matches_python(db, mixed, where, params, expected) -> None:
    result = db.execute(f"SELECT * FROM t WHERE {where}", params)
    assert list(result) == [row for row in mixed if expected(*row)]


@pytest.mark.parametrize(
    ("order_by", "key"),
    [
        ("a", lambda row: 0),
        ("a, b", lambda row: 0),
        ("a DESC", lambda row: -row[0]),
        ("b", lambda row: row[1]),
        ("c DESC, a", lambda row: (-row[2], row[0])),
        ("d, a DESC, b", lambda row: (row[3], -row[0], row[1])),
    ],
)
def test_order_by_matches_python_and_keeps_ties_in_scan_order(db, mixed, order_by, key) -> None:
    assert list(db.execute(f"SELECT * FROM t ORDER BY {order_by}")) == sorted(mixed, key=key)


def test_operators_compose(db, mixed) -> None:
    result = db.execute("SELECT c, a, c FROM t WHERE d ORDER BY b DESC LIMIT 5")
    expected = sorted((row for row in mixed if row[3]), key=lambda row: row[1], reverse=True)[:5]
    assert list(result) == [(c, a, c) for a, _, c, _ in expected]


@pytest.mark.parametrize("limit", [0, 1, 150, 151, 152, 10**30])
def test_limit(db, mixed, limit) -> None:
    assert list(db.execute(f"SELECT * FROM t LIMIT {limit}")) == mixed[:limit]
    assert list(db.execute("SELECT * FROM t LIMIT ?", [limit])) == mixed[:limit]


def test_long_condition_with_parameters(db, mixed) -> None:
    where = " OR ".join(["a = ?"] * 5000)
    assert list(db.execute(f"SELECT * FROM t WHERE {where}", [3] * 5000)) == [
        row for row in mixed if row[0] == 3
    ]


def test_projecting_a_wide_table_looks_up_its_columns_once(db, monkeypatch) -> None:
    names = [f"c{n}" for n in range(50)]
    db.create_table("wide", [(name, "int") for name in names], ["c0"])
    calls = []
    positions = RowLayout.positions
    monkeypatch.setattr(RowLayout, "positions", lambda self: calls.append(self) or positions(self))
    assert list(db.execute("SELECT * FROM wide")) == []
    assert len(calls) == 1


# -- reading Parts ---------------------------------------------------------------------


@pytest.mark.parametrize("sql", ["SELECT * FROM t LIMIT 1", "SELECT c FROM t ORDER BY a LIMIT 1"])
def test_limit_one_reads_one_part(db, reads, sql) -> None:
    _fill(db, 50)
    assert len(list(db.execute(sql))) == 1
    assert list(reads) == ["000000000001"]


def test_limit_one_reads_one_part_when_every_part_starts_equal(db, reads) -> None:
    for c in range(5):
        db.insert_from_statement("t", COLUMNS, [(1, "x", c, True)])
    assert list(db.execute("SELECT c FROM t LIMIT 1")) == [(0.0,)]
    assert list(reads) == ["000000000001"]


def test_parts_are_read_as_rows_are_pulled(db, reads) -> None:
    _fill(db, 5)
    result = db.execute("SELECT a FROM t WHERE NOT a < 10")  # NOT prunes no Part
    assert not reads
    assert next(result) == (10,)
    assert list(reads) == ["000000000001", "000000000002"]


def test_limit_zero_reads_no_part(db, reads) -> None:
    _fill(db, 2)
    assert list(db.execute("SELECT * FROM t LIMIT 0")) == []
    assert not reads


def test_parts_without_stats_merge_in_order(db, data_dir, mixed) -> None:
    db.close()
    registry = data_dir / "_system" / "parts.jsonl"
    records = list(JsonlFile(registry).iter_records())
    registry.unlink()
    for record in records:
        if record["part_id"] in ("000000000002", "000000000004"):
            record.pop("stats", None)
        JsonlFile(registry).append(record)

    with pipedb.open(data_dir) as reopened:
        assert sum("stats" not in part for part in reopened._system.active_parts("t")) == 2
        assert list(reopened.execute("SELECT * FROM t")) == mixed


def test_select_sees_the_parts_active_when_it_started(db) -> None:
    _fill(db, 1)
    result = db.execute("SELECT a FROM t")
    db.execute("INSERT INTO t (a, b, c, d) VALUES (-1, 'x', 1, TRUE)")
    assert len(list(result)) == 10


@pytest.mark.skipif(not os.path.isdir("/dev/fd"), reason="needs /dev/fd to count open files")
def test_error_while_iterating_propagates_and_leaves_no_open_file(db, data_dir) -> None:
    _fill(db, 3)
    (data_dir / "tables/t/parts/000000000002/a.col").write_bytes(b"broken")
    before = os.listdir("/dev/fd")

    result = db.execute("SELECT a FROM t WHERE a >= 0")
    assert [next(result) for _ in range(10)] == [(n,) for n in range(10)]
    with pytest.raises(CorruptionError):
        next(result)

    assert len(os.listdir("/dev/fd")) == len(before)
    with pytest.raises(CorruptionError):
        next(result)
    assert result.tag is None
    db.execute("INSERT INTO t (a, b, c, d) VALUES (1, 'x', 1, TRUE)")


# -- pruning Parts ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("where", "params", "opened"),
    [
        ("a >= 420 AND a < 450", (), range(43, 46)),
        ("a > 419 AND a <= 450", (), range(43, 47)),
        ("a = 425", (), [43]),
        ("a = ?", (425,), [43]),
        ("a = 425 AND b = 'x'", (), [43]),
        ("a < 0", (), []),
        ("a = 425 OR a = 5", (), range(1, 101)),
        ("b = 'y'", (), range(1, 101)),
        ("c > 1", (), range(1, 101)),
    ],
)
def test_query_opens_only_the_parts_that_may_match(db, reads, where, params, opened) -> None:
    _fill(db, 100)
    list(db.execute(f"SELECT * FROM t WHERE {where}", params))
    assert sorted(reads) == [f"{part:012}" for part in opened]


def test_pruning_does_not_change_results(db, mixed, monkeypatch) -> None:
    rng = random.Random(19)
    for a in range(-12, 13):
        db.insert_from_statement("t", COLUMNS, [(a, "x", 1, True), (a + 2, "y", 2, False)])
    values = [*range(-13, 16), -2.5, 0.0, 3.5, float("inf"), float("-inf")]
    queries = [
        (f"a {op} ?", [value]) for op in ("=", "<>", "<", "<=", ">", ">=") for value in values
    ]
    queries += [(f"? {where[2:-2]} a", params) for where, params in queries]
    for _ in range(300):
        (left, first), (right, second) = rng.choices(queries, k=2)
        word = rng.choice(["AND", "AND", "OR", "AND NOT", "AND d AND"])
        queries.append((f"{left} {word} {right}", first + second))

    def run_all() -> list[list[tuple]]:
        return [list(db.execute(f"SELECT * FROM t WHERE {where}", p)) for where, p in queries]

    pruned = run_all()
    monkeypatch.setattr(planner.PartPruner, "prune", lambda self, parts: parts)
    assert pruned == run_all()


# -- parameters ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "params"),
    [
        ("SELECT * FROM t WHERE a = ?", ()),
        ("SELECT * FROM t WHERE a = ?", (1, 2)),
        ("SELECT * FROM t WHERE a = $2", (1,)),
        ("SELECT * FROM t LIMIT ?", ()),
        ("SELECT * FROM t", (1,)),
        ("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", (1, "x", 1.5)),
        ("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", (1, "x", 1.5, True, 2)),
        ("BEGIN", (1,)),
    ],
)
def test_wrong_number_of_parameters(db, sql, params) -> None:
    with pytest.raises(ValueError, match="parameters"):
        db.execute(sql, params)
    assert list(db.execute("SELECT * FROM t")) == []


@pytest.mark.parametrize(
    ("column_type", "params"),
    [
        ("TEXT", "xy"),
        ("BIGINT", b"xy"),
        ("BIGINT", bytearray(b"xy")),
        ("BIGINT", memoryview(b"xy")),
        ("BIGINT", {0: 1, 1: 2}),
        ("BIGINT", {1, 2}),
        ("BIGINT", None),
    ],
)
def test_params_that_are_not_a_tuple_or_list(db, column_type, params) -> None:
    # Each character or byte fits its column, so only the type of ``params`` is wrong.
    db.execute(f"CREATE TABLE pair (a {column_type}, b {column_type}) ORDER BY (a)")
    with pytest.raises(ValueError, match="must be a tuple or list"):
        db.execute("INSERT INTO pair (a, b) VALUES (?, ?)", params)
    assert list(db.execute("SELECT * FROM pair")) == []


def test_params_need_only_a_length_and_indexing(db) -> None:
    class Row:  # like a NumPy array, which is not registered as a Sequence
        def __len__(self):
            return 4

        def __getitem__(self, index):
            return (1, "x", 0.5, True)[index]

    db.execute("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", Row())
    db.insert_from_statement("t", COLUMNS, [Row()])
    assert list(db.execute("SELECT * FROM t")) == [(1, "x", 0.5, True)] * 2


@pytest.mark.parametrize(
    ("sql", "param"),
    [
        ("SELECT * FROM t WHERE a = ?", "1"),
        ("SELECT * FROM t WHERE a = ?", None),
        ("SELECT * FROM t WHERE b = ?", b"x"),
        ("SELECT * FROM t WHERE ?", 1),
        ("SELECT * FROM t WHERE c < ?", float("nan")),
        ("SELECT * FROM t LIMIT ?", -1),
        ("SELECT * FROM t LIMIT ?", 1.0),
        ("SELECT * FROM t LIMIT ?", True),
        ("INSERT INTO t (a, b, c, d) VALUES (?, 'x', 1, TRUE)", "1"),
        ("INSERT INTO t (a, b, c, d) VALUES (?, 'x', 1, TRUE)", 2**63),
    ],
)
def test_parameter_of_the_wrong_type(db, sql, param) -> None:
    with pytest.raises(ValidationError) as caught:
        db.execute(sql, [param])
    assert caught.value.code == "VALUE_INVALID"


def test_parameters_may_be_subclasses(db) -> None:
    class Level(IntEnum):
        HIGH = 3

    db.execute("INSERT INTO t (a, b, c, d) VALUES (?, 'x', 1, TRUE)", [Level.HIGH])
    assert list(db.execute("SELECT a FROM t WHERE a = ?", [Level.HIGH])) == [(3,)]


# -- results of each statement ---------------------------------------------------------


def test_create_insert_select(db) -> None:
    created = db.execute('CREATE TABLE u ("Id" INT, name TEXT) ORDER BY ("Id")')
    assert (created.tag, created.columns, list(created)) == ("CREATE TABLE", (), [])

    inserted = db.execute("INSERT INTO u (name, \"Id\") VALUES ('b', 2), (?, ?)", ("a", 1))
    assert (inserted.tag, inserted.columns, list(inserted)) == ("INSERT 0 2", (), [])
    assert len(db._system.active_parts("u")) == 1

    selected = db.execute('SELECT name, "Id", name FROM u')
    assert selected.columns == (("name", "str"), ("Id", "int"), ("name", "str"))
    assert selected.tag is None
    assert next(selected) == ("a", 1, "a")
    assert selected.tag is None
    assert list(selected) == [("b", 2, "b")]
    assert selected.tag == "SELECT 2"
    assert list(selected) == []
    assert selected.tag == "SELECT 2"


def test_select_without_rows(db) -> None:
    result = db.execute("SELECT d FROM t")
    assert result.columns == (("d", "bool"),)
    assert list(result) == []
    assert result.tag == "SELECT 0"


@pytest.mark.parametrize(
    ("sql", "tag"),
    [
        ("BEGIN", "BEGIN"),
        ("COMMIT;", "COMMIT"),
        ("ROLLBACK", "ROLLBACK"),
        ("DEALLOCATE ALL", "DEALLOCATE ALL"),
        ("SET extra_float_digits = 3", "SET"),
        ("SET TRANSACTION READ ONLY", "SET"),
    ],
)
def test_session_statements_do_nothing(db, data_dir, sql, tag) -> None:
    def files():
        return {path: path.read_bytes() for path in data_dir.rglob("*") if path.is_file()}

    before = files()
    result = db.execute(sql)
    assert (result.tag, result.columns, list(result)) == (tag, (), [])
    assert files() == before


@pytest.mark.parametrize(
    ("sql", "error"),
    [
        ("SELEC 1", SqlSyntaxError),
        ("SHOW nope", SqlUnsupportedError),
        ("SELECT * FROM nope", TableNotFoundError),
        ("SELECT nope FROM t", SchemaError),
        ("SELECT a FROM t WHERE a = 'x'", ValidationError),
        ("CREATE TABLE t (a INT) ORDER BY (a)", TableExistsError),
        ("INSERT INTO t (a) VALUES (1)", SchemaError),
    ],
)
def test_errors_are_raised_by_execute_itself(db, sql, error) -> None:
    with pytest.raises(error):
        db.execute(sql)


@pytest.mark.parametrize("sql", ["SELECT * FROM t", "BEGIN"])
def test_closed_database(db, sql) -> None:
    db.close()
    with pytest.raises(LockedError):
        db.execute(sql)


def test_select_stops_after_database_closes(db) -> None:
    _fill(db, 1)
    result = db.execute("SELECT a FROM t")
    assert next(result) == (0,)
    db.close()
    for _ in range(2):
        with pytest.raises(LockedError, match="Database is closed"):
            next(result)
    assert result.tag is None


@pytest.mark.parametrize("rest", ["ORDER BY c DESC", "WHERE c > 100"])
def test_closing_the_database_stops_a_select_that_has_yielded_nothing(
    db, monkeypatch, rest
) -> None:
    _fill(db, 5)
    read_parts = set()
    read_column = scan.read_column

    def close_and_read(path):
        db.close()
        read_parts.add(path.parent.name)
        return read_column(path)

    result = db.execute(f"SELECT c FROM t {rest}")
    monkeypatch.setattr(scan, "read_column", close_and_read)
    with pytest.raises(LockedError):
        next(result)
    assert read_parts == {"000000000001"}


def test_sorted_rows_are_not_returned_after_the_database_closes(db) -> None:
    _fill(db, 1)
    result = db.execute("SELECT a FROM t ORDER BY a DESC")
    assert next(result) == (9,)
    db.close()
    with pytest.raises(LockedError):
        next(result)


def test_reading_after_an_interrupt_raises_an_ordinary_error() -> None:
    def rows():
        yield (1,)
        raise KeyboardInterrupt

    result = Result(None, [("a", ColumnType.INT)], rows())
    assert next(result) == (1,)
    with pytest.raises(KeyboardInterrupt):
        next(result)
    for _ in range(2):
        with pytest.raises(PipeDBError, match="interrupted"):
            next(result)
    assert result.tag is None


def test_show_error_points_at_the_statement(db) -> None:
    with pytest.raises(SqlUnsupportedError) as caught:
        db.execute("\n\n  SHOW nope")
    assert caught.value.position == 4


@pytest.mark.parametrize(
    ("where", "types"),
    [
        ("$1", ["bool"]),
        ("NOT $1 OR $2", ["bool", "bool"]),
        ("$1 = 5 AND 1.5 < $2", ["int", "float"]),
        ("(a = 1) = $1", ["bool"]),
        ("$1 = $2", ["str", "str"]),
        ("a = $3", ["str", "str", "int"]),
        ("a = $1 OR s = $1", ["int"]),
    ],
)
def test_describe_infers_parameter_types(db, where, types) -> None:
    db.execute("CREATE TABLE typed (a BIGINT, s TEXT) ORDER BY (a)")

    description = db.describe(f"SELECT s FROM typed WHERE {where}")

    assert list(description.param_types) == types
    assert description.columns == (("s", "str"),)


def test_execute_takes_one_statement(db) -> None:
    with pytest.raises(SqlSyntaxError):
        db.execute("INSERT INTO t (a, b, c, d) VALUES (1, 'x', 0.5, TRUE); SELECT * FROM t")
    assert list(db.execute("SELECT * FROM t")) == []
