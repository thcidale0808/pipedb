import re
import time

import pytest

import pipedb
from pipedb.core import scan
from pipedb.errors import CorruptionError, LockedError, TableNotFoundError
from pipedb.pg.messages import DataRow, FieldDescription, RowDescription

# A Query that uses every Operator and skips one of the three Parts.
EVERY_OPERATOR = "SELECT b FROM t WHERE a >= 10 AND c < 4 ORDER BY c DESC LIMIT 5"


@pytest.fixture
def db(data_dir):
    """A Table ``t`` sorted by ``a``, with Parts covering a = 0-9, 10-19 and 20-29."""
    with pipedb.open(data_dir) as db:
        db.execute("CREATE TABLE t (a INT, b TEXT, c FLOAT) ORDER BY (a)")
        for start in (0, 10, 20):
            rows = [(start + n, "x", n) for n in range(10)]
            db.insert_from_statement("t", ["a", "b", "c"], rows)
        yield db


@pytest.fixture
def reads(monkeypatch):
    """Record the path of each column file read."""
    paths = []
    read_column = scan.read_column

    def record_read(path):
        paths.append(path)
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", record_read)
    return paths


def _lines(db, sql: str, params=()) -> list[str]:
    return [line for (line,) in db.execute(sql, params)]


def _actual(line: str) -> dict[str, float]:
    """Return the numbers ANALYZE added to an Operator's line."""
    text = line[line.index("(actual ") :]
    return {name: float(value) for name, value in re.findall(r"(\w+)=([\d.]+)", text)}


# -- EXPLAIN ---------------------------------------------------------------------------


def test_explain_indents_one_line_per_operator(db) -> None:
    assert _lines(db, f"EXPLAIN {EVERY_OPERATOR}") == [
        "Project (b)",
        "  ->  Limit (5)",
        "        ->  Sort (c DESC)",
        "              ->  Filter (a >= 10 AND c < 4)",
        "                    ->  Scan t (parts 2 of 3, 1 pruned) cols=[a, b, c]",
    ]


def test_explain_returns_one_text_column(db) -> None:
    result = db.execute("EXPLAIN SELECT a FROM t")
    assert result.columns == (("QUERY PLAN", "str"),)
    assert list(result) == [("Project (a)",), ("  ->  Scan t (parts 3) cols=[a]",)]
    assert result.tag == "EXPLAIN"


def test_explain_opens_no_part(db, data_dir, reads) -> None:
    for path in data_dir.rglob("*.col"):
        path.unlink()
    assert len(_lines(db, f"EXPLAIN {EVERY_OPERATOR}")) == 5
    assert reads == []


def test_explain_shows_bound_parameters_and_prunes_with_them(db) -> None:
    assert _lines(db, "EXPLAIN SELECT a FROM t WHERE a = ? LIMIT ?", (25, 1)) == [
        "Project (a)",
        "  ->  Limit (1)",
        "        ->  Filter (a = 25)",
        "              ->  Scan t (parts 1 of 3, 2 pruned) cols=[a]",
    ]
    with pytest.raises(ValueError, match="parameters"):
        db.execute("EXPLAIN SELECT a FROM t WHERE a = ?")


# -- EXPLAIN ANALYZE -------------------------------------------------------------------


def test_analyze_adds_actual_numbers_to_the_same_plan(db) -> None:
    *operators, total = _lines(db, f"EXPLAIN ANALYZE {EVERY_OPERATOR}")

    plan = [line[: line.index(" (actual ")] for line in operators]
    assert plan == _lines(db, f"EXPLAIN {EVERY_OPERATOR}")
    assert [_actual(line)["rows"] for line in operators] == [5, 5, 5, 8, 20]
    assert re.fullmatch(r"Execution Time: \d+\.\d{3} ms", total)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM t",
        "SELECT a FROM t WHERE a = 15",
        "SELECT a FROM t WHERE a > 100",
        "SELECT a FROM t WHERE c = 3 OR a = 1",
        "SELECT a FROM t ORDER BY c LIMIT 7",
        "SELECT a FROM t LIMIT 0",
    ],
)
def test_analyze_row_count_matches_the_result(db, query) -> None:
    root = _lines(db, f"EXPLAIN ANALYZE {query}")[0]
    assert _actual(root)["rows"] == len(list(db.execute(query)))


@pytest.mark.parametrize(
    ("query", "parts"),
    [
        ("SELECT b FROM t", 3),
        ("SELECT b FROM t WHERE a >= 10", 2),
        ("SELECT b FROM t LIMIT 1", 1),
        ("SELECT b FROM t LIMIT 0", 0),
        ("SELECT b FROM t WHERE a > 100", 0),
    ],
)
def test_analyze_counts_the_parts_and_bytes_read(db, reads, query, parts) -> None:
    scan_line = _lines(db, f"EXPLAIN ANALYZE {query}")[-2]
    actual = _actual(scan_line)
    assert actual["parts_read"] == parts == len({path.parent for path in reads})
    assert actual["bytes_read"] == sum(path.stat().st_size for path in reads)


def test_only_the_scan_reports_reads(db) -> None:
    *others, _, _ = _lines(db, f"EXPLAIN ANALYZE {EVERY_OPERATOR}")
    assert not any("read" in line for line in others)


def test_analyze_time_includes_the_child(db, monkeypatch) -> None:
    read_column = scan.read_column

    def slow_read(path):
        time.sleep(0.005)
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", slow_read)
    *operators, total = _lines(db, f"EXPLAIN ANALYZE {EVERY_OPERATOR}")
    times = [_actual(line)["time"] for line in operators]
    assert times == sorted(times, reverse=True)
    assert times[-1] >= 30  # 2 Parts of 3 columns
    assert float(total.split()[-2]) >= times[0]


def test_analyze_reports_errors_from_the_query(db, data_dir) -> None:
    (data_dir / "tables/t/parts/000000000002/a.col").write_bytes(b"broken")
    with pytest.raises(CorruptionError):
        db.execute("EXPLAIN ANALYZE SELECT a FROM t")
    assert len(_lines(db, "EXPLAIN SELECT a FROM t")) == 2


# -- both ------------------------------------------------------------------------------


@pytest.mark.parametrize("explain", ["EXPLAIN", "EXPLAIN ANALYZE"])
def test_errors(db, explain) -> None:
    with pytest.raises(TableNotFoundError):
        db.execute(f"{explain} SELECT a FROM nope")
    db.close()
    with pytest.raises(LockedError):
        db.execute(f"{explain} SELECT a FROM t")


@pytest.mark.parametrize("explain", ["EXPLAIN", "EXPLAIN ANALYZE"])
def test_result_encodes_as_one_text_column_on_the_wire(db, explain) -> None:
    result = db.execute(f"{explain} SELECT a FROM t")
    fields = tuple(FieldDescription.for_column(*column) for column in result.columns)
    assert [(field.name, field.type_oid) for field in fields] == [("QUERY PLAN", 25)]
    assert RowDescription(fields).encode()
    assert all(DataRow(tuple(value.encode() for value in row)).encode() for row in result)
