import re
import time
from contextlib import closing

import pytest

import pipedb
from pipedb.core import scan
from pipedb.errors import CorruptionError, LockedError, TableNotFoundError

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


def _milliseconds(line: str) -> float:
    return float(line.split()[-2])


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


def test_scan_shows_the_sort_key_columns_it_reads_only_to_merge(db) -> None:
    assert _lines(db, "EXPLAIN SELECT b FROM t")[-1].endswith("cols=[b] key_cols=[a]")
    assert _lines(db, "EXPLAIN SELECT b, a FROM t")[-1].endswith("cols=[a, b]")


@pytest.mark.parametrize("explain", ["EXPLAIN", "EXPLAIN ANALYZE"])
@pytest.mark.parametrize(
    ("rest", "operator"), [("LIMIT ?", "Limit ({})"), ("WHERE a < ?", "Filter (a < {})")]
)
def test_int_too_long_for_decimal_text_is_shown_in_hex(db, explain, rest, operator) -> None:
    huge = 10**5000
    assert len(list(db.execute(f"SELECT a FROM t {rest}", (huge,)))) == 30
    line = _lines(db, f"{explain} SELECT a FROM t {rest}", (huge,))[1]
    assert line.startswith("  ->  " + operator.format(hex(huge)))


# -- EXPLAIN ANALYZE -------------------------------------------------------------------


def test_analyze_adds_actual_numbers_to_the_same_plan(db) -> None:
    *operators, planning, execution = _lines(db, f"EXPLAIN ANALYZE {EVERY_OPERATOR}")

    plan = [line[: line.index(" (actual ")] for line in operators]
    assert plan == _lines(db, f"EXPLAIN {EVERY_OPERATOR}")
    assert [_actual(line)["rows"] for line in operators] == [5, 5, 5, 8, 20]
    assert re.fullmatch(r"Planning Time: \d+\.\d{3} ms", planning)
    assert re.fullmatch(r"Execution Time: \d+\.\d{3} ms", execution)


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
    scan_line = _lines(db, f"EXPLAIN ANALYZE {query}")[-3]
    actual = _actual(scan_line)
    assert actual["parts_read"] == parts == len({path.parent for path in reads})
    assert actual["bytes_read"] == sum(path.stat().st_size for path in reads)


def test_only_the_scan_reports_reads(db) -> None:
    *others, _, _, _ = _lines(db, f"EXPLAIN ANALYZE {EVERY_OPERATOR}")
    assert not any("read" in line for line in others)


def test_analyze_time_includes_the_child(db, monkeypatch) -> None:
    read_column = scan.read_column

    def slow_read(path):
        time.sleep(0.005)
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", slow_read)
    *operators, planning, execution = _lines(db, f"EXPLAIN ANALYZE {EVERY_OPERATOR}")
    times = [_actual(line)["time"] for line in operators]
    assert times == sorted(times, reverse=True)
    assert times[-1] >= 30  # 2 Parts of 3 columns
    assert _milliseconds(execution) >= times[0] > _milliseconds(planning)


def test_planning_time_includes_building_virtual_rows(db, monkeypatch) -> None:
    committed_tables = db._system.committed_tables

    def slow_tables():
        time.sleep(0.02)
        return committed_tables()

    monkeypatch.setattr(db._system, "committed_tables", slow_tables)
    *_, planning, _ = _lines(db, "EXPLAIN ANALYZE SELECT relname FROM pg_catalog.pg_class")
    assert _milliseconds(planning) >= 20


@pytest.mark.parametrize("when", ["before", "after"])
def test_column_file_removed_during_analyze(db, monkeypatch, when) -> None:
    """Removed before the read it is corruption; after the read it no longer matters."""
    read_column = scan.read_column

    def remove_around_read(path):
        if when == "before":
            path.unlink()
            return read_column(path)
        column = read_column(path)
        path.unlink()
        return column

    monkeypatch.setattr(scan, "read_column", remove_around_read)
    if when == "before":
        with pytest.raises(CorruptionError):
            db.execute("EXPLAIN ANALYZE SELECT b FROM t")
    else:
        assert _actual(_lines(db, "EXPLAIN ANALYZE SELECT b FROM t")[0])["rows"] == 30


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


def test_virtual_table(db, reads) -> None:
    query = "SELECT relname FROM pg_catalog.pg_class WHERE relname = 't'"
    assert _lines(db, f"EXPLAIN {query}") == [
        "Project (relname)",
        "  ->  Filter (relname = 't')",
        "        ->  Scan pg_catalog.pg_class cols=[relname]",
    ]
    *operators, _, _ = _lines(db, f"EXPLAIN ANALYZE {query}")
    assert [_actual(line)["rows"] for line in operators[:2]] == [1, 1]
    assert "parts_read" not in operators[-1]
    assert reads == []


def test_dbapi_cursor_fetches_the_plan(tmp_path) -> None:
    with closing(pipedb.connect(tmp_path / "dbapi")) as connection:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE t (a INT) ORDER BY (a)")
        cursor.execute("EXPLAIN SELECT a FROM t WHERE a = ?", (1,))
        assert cursor.description[0][0] == "QUERY PLAN"
        assert cursor.rowcount == -1
        assert cursor.fetchone() == ("Project (a)",)


def test_closing_the_database_stops_analyze(db, monkeypatch, reads) -> None:
    read_column = scan.read_column

    def close_and_read(path):
        db.close()
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", close_and_read)
    with pytest.raises(LockedError):
        db.execute("EXPLAIN ANALYZE SELECT a FROM t ORDER BY c")
    assert {path.parent.name for path in reads} == {"000000000001"}
