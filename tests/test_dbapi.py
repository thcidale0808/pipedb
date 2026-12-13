import gc
import threading
from contextlib import closing
from datetime import date, datetime, time

import pytest

import pipedb
from pipedb import dbapi, errors
from pipedb.core import scan


@pytest.fixture
def connection(data_dir):
    with closing(pipedb.connect(data_dir)) as connection:
        yield connection


@pytest.fixture
def cursor(connection):
    """A Cursor on a Database with an empty Table ``t``."""
    cursor = connection.cursor()
    cursor.execute("CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a)")
    return cursor


@pytest.fixture
def filled(cursor):
    """The same Cursor, with the rows 0 to 4 inserted."""
    cursor.executemany(
        "INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)",
        [(n, f"row {n}", n / 2, n % 2 == 0) for n in range(5)],
    )
    return cursor


def parts(data_dir):
    return [path for path in data_dir.rglob("*.col") if path.name == "a.col"]


def test_module_globals():
    assert (dbapi.apilevel, dbapi.threadsafety, dbapi.paramstyle) == ("2.0", 2, "qmark")
    assert pipedb.connect is dbapi.connect


def test_exception_hierarchy():
    assert issubclass(dbapi.Warning, Exception)
    assert not issubclass(dbapi.Warning, dbapi.Error)
    assert dbapi.InterfaceError.__base__ is dbapi.Error
    assert dbapi.DatabaseError.__base__ is dbapi.Error
    for name in ("Data", "Operational", "Integrity", "Internal", "Programming", "NotSupported"):
        assert getattr(dbapi, f"{name}Error").__base__ is dbapi.DatabaseError


def test_constructors():
    ticks = datetime(2026, 1, 2, 3, 4, 5).timestamp()
    assert dbapi.Date(2026, 1, 2) == dbapi.DateFromTicks(ticks) == date(2026, 1, 2)
    assert dbapi.Time(3, 4, 5) == dbapi.TimeFromTicks(ticks) == time(3, 4, 5)
    assert dbapi.Timestamp(2026, 1, 2, 3, 4, 5) == dbapi.TimestampFromTicks(ticks)
    assert dbapi.Binary(b"x") == b"x"


@pytest.mark.parametrize("value", [dbapi.Date(2026, 1, 2), dbapi.Time(3), dbapi.Binary(b"x")])
def test_values_without_a_column_type_are_rejected(cursor, value):
    with pytest.raises(dbapi.DataError):
        cursor.execute("SELECT a FROM t WHERE b = ?", (value,))


def test_type_objects_are_not_hashable():
    with pytest.raises(TypeError):
        hash(dbapi.STRING)


def test_description_gives_names_and_type_codes(filled):
    filled.execute("SELECT d, a, b, c FROM t")

    assert [column[:2] for column in filled.description] == [
        ("d", "bool"),
        ("a", "int"),
        ("b", "str"),
        ("c", "float"),
    ]
    assert all(column[2:] == (None,) * 5 for column in filled.description)
    codes = [column[1] for column in filled.description]
    kinds = [dbapi.BOOLEAN, dbapi.NUMBER, dbapi.STRING, dbapi.NUMBER]
    assert codes == kinds
    assert codes[2] != dbapi.NUMBER
    assert not any(code in (dbapi.BINARY, dbapi.DATETIME, dbapi.ROWID) for code in codes)


def test_description_is_none_without_rows_to_return(filled):
    assert filled.description is None
    filled.execute("SELECT a FROM t WHERE a > 100")
    assert filled.description is not None
    filled.execute("SET x = 1")
    assert filled.description is None


def test_fetch_methods_share_one_position(filled):
    filled.execute("SELECT a FROM t")

    assert filled.fetchone() == (0,)
    assert filled.fetchmany() == [(1,)]
    assert filled.fetchmany(2) == [(2,), (3,)]
    assert filled.fetchmany(0) == []
    assert filled.fetchall() == [(4,)]
    assert filled.fetchone() is None
    assert filled.fetchmany(3) == []
    assert filled.fetchall() == []


def test_fetchmany_uses_arraysize(filled):
    filled.arraysize = 3
    filled.execute("SELECT a FROM t")
    assert filled.fetchmany() == [(0,), (1,), (2,)]


def test_fetchmany_rejects_a_negative_size_and_keeps_the_result(filled):
    filled.execute("SELECT a FROM t LIMIT 1")
    with pytest.raises(dbapi.ProgrammingError):
        filled.fetchmany(-1)
    assert filled.fetchall() == [(0,)]


def test_iteration(filled):
    filled.execute("SELECT a FROM t WHERE a < ? ORDER BY a DESC", (3,))
    assert list(filled) == [(2,), (1,), (0,)]


def test_rowcount(filled):
    assert filled.rowcount == 5
    filled.execute("INSERT INTO t (a, b, c, d) VALUES (9, 'x', 1.0, TRUE), (8, 'y', 1.0, TRUE)")
    assert filled.rowcount == 2
    filled.execute("SELECT a FROM t")
    assert filled.rowcount == -1
    filled.fetchall()
    assert filled.rowcount == 7
    filled.execute("BEGIN")
    assert filled.rowcount == -1


def test_rowcount_is_known_once_a_fetch_finds_the_end(filled):
    filled.execute("SELECT a FROM t")
    filled.fetchmany(5)
    assert filled.rowcount == -1
    assert filled.fetchone() is None
    assert filled.rowcount == 5


def test_cursors_have_separate_results(connection, filled):
    other = connection.cursor()
    filled.execute("SELECT a FROM t")
    other.execute("SELECT b FROM t")
    assert filled.fetchone() == (0,)
    assert other.fetchone() == ("row 0",)
    assert filled.fetchone() == (1,)


def test_select_does_not_see_a_later_insert(connection, filled):
    filled.execute("SELECT a FROM t")
    connection.cursor().execute("INSERT INTO t (a, b, c, d) VALUES (9, 'x', 1.0, TRUE)")
    assert len(filled.fetchall()) == 5


def test_rows_are_there_after_reconnecting(data_dir):
    with closing(pipedb.connect(data_dir)) as connection:
        cursor = connection.cursor()
        cursor.execute("CREATE TABLE t (a BIGINT) ORDER BY (a)")
        cursor.execute("INSERT INTO t (a) VALUES (?)", [1])
        connection.commit()
    with closing(pipedb.connect(data_dir)) as connection:
        cursor = connection.cursor()
        cursor.execute("SELECT a FROM t")
        assert cursor.fetchall() == [(1,)]


def test_threads_can_share_a_connection(connection, cursor):
    def insert(n):
        connection.cursor().execute(
            "INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", (n, "x", 0.5, True)
        )

    threads = [threading.Thread(target=insert, args=(n,)) for n in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    cursor.execute("SELECT a FROM t")
    assert cursor.fetchall() == [(n,) for n in range(8)]


# -- executemany -----------------------------------------------------------------------


def test_executemany_writes_one_part(data_dir, filled):
    assert len(parts(data_dir)) == 1


def test_executemany_inserts_nothing_when_one_row_is_invalid(cursor):
    rows = iter([(1, "x", 1.0, True), ("bad", "x", 1.0, True)])
    with pytest.raises(dbapi.DataError):
        cursor.executemany("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", rows)
    assert cursor.rowcount == -1
    cursor.execute("SELECT a FROM t")
    assert cursor.fetchall() == []


def test_executemany_repeats_every_row_of_the_statement(cursor):
    cursor.executemany(
        "INSERT INTO t (a, b, c, d) VALUES (?, 'x', 1.0, TRUE), (0, ?, 1.0, TRUE)",
        [(1, "p"), (2, "q")],
    )
    assert cursor.rowcount == 4
    cursor.execute("SELECT a, b FROM t")
    assert cursor.fetchall() == [(0, "p"), (0, "q"), (1, "x"), (2, "x")]


@pytest.mark.parametrize("sql", ["missing (a, b, c, d)", "t (a)", "t (a, b, c, z)"])
def test_executemany_without_parameters_checks_the_names(cursor, sql):
    with pytest.raises(dbapi.ProgrammingError):
        cursor.executemany(f"INSERT INTO {sql} VALUES (?{', ?' * sql.count(',')})", [])


def test_executemany_without_parameters_does_nothing(data_dir, cursor):
    cursor.executemany("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", [])
    assert cursor.rowcount == 0
    assert parts(data_dir) == []


@pytest.mark.parametrize("error", [ValueError, OSError])
def test_executemany_does_not_wrap_errors_of_the_callers_iterator(cursor, error):
    def rows():
        yield (1, "x", 1.0, True)
        raise error("from the caller")

    with pytest.raises(error, match="from the caller"):
        cursor.executemany("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", rows())
    cursor.execute("SELECT a FROM t")
    assert cursor.fetchall() == []


def test_executemany_resolves_the_schema_of_the_table(cursor):
    cursor.execute("CREATE TABLE tables (a BIGINT) ORDER BY (a)")
    with pytest.raises(dbapi.NotSupportedError):
        cursor.executemany("INSERT INTO information_schema.tables (a) VALUES (?)", [(1,)])
    with pytest.raises(dbapi.ProgrammingError):
        cursor.executemany("INSERT INTO nope.tables (a) VALUES (?)", [(1,)])
    cursor.executemany("INSERT INTO public.tables (a) VALUES (?)", [(2,)])
    cursor.execute("SELECT a FROM tables")
    assert cursor.fetchall() == [(2,)]


def test_executemany_rejects_other_statements(filled):
    with pytest.raises(dbapi.ProgrammingError, match="INSERT"):
        filled.executemany("SELECT a FROM t WHERE a = ?", [(1,)])


# -- errors ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("sql", "parameters", "error", "code"),
    [
        ("SELEC a FROM t", (), dbapi.ProgrammingError, "SQL_SYNTAX"),
        ("SELECT a FROM t GROUP BY a", (), dbapi.NotSupportedError, "SQL_UNSUPPORTED"),
        ("SELECT a FROM missing", (), dbapi.ProgrammingError, "TABLE_NOT_FOUND"),
        ("SELECT missing FROM t", (), dbapi.ProgrammingError, "SCHEMA_INVALID"),
        ("CREATE TABLE t (a BIGINT) ORDER BY (a)", (), dbapi.ProgrammingError, "TABLE_EXISTS"),
        ("SELECT a FROM t WHERE a = 'x'", (), dbapi.DataError, "VALUE_INVALID"),
        ("SELECT a FROM t WHERE a = ?", (None,), dbapi.DataError, "VALUE_INVALID"),
    ],
)
def test_pipedb_errors_are_wrapped(cursor, sql, parameters, error, code):
    with pytest.raises(dbapi.Error) as caught:
        cursor.execute(sql, parameters)
    assert type(caught.value) is error
    assert caught.value.code == code
    assert isinstance(caught.value.__cause__, errors.PipeDBError)
    assert str(caught.value) == str(caught.value.__cause__)


def test_every_pipedb_error_code_is_mapped():
    codes = {
        cls.code for cls in vars(errors).values() if isinstance(cls, type) and hasattr(cls, "code")
    }
    assert codes - {"PIPEDB_ERROR"} == set(dbapi._WrapErrors.CLASSES)


@pytest.mark.parametrize(
    ("column_type", "parameters", "message"),
    [
        ("BIGINT", (), "takes 1 parameters, got 0"),
        ("BIGINT", (1, 2), "takes 1 parameters, got 2"),
        ("BIGINT", {0: 1}, "must be a tuple or list, got dict"),
        ("BIGINT", {1}, "must be a tuple or list, got set"),
        ("BIGINT", None, "must be a tuple or list, got NoneType"),
        ("TEXT", "7", "must be a tuple or list, got str"),
        ("BIGINT", b"7", "must be a tuple or list, got bytes"),
        ("BIGINT", bytearray(b"7"), "must be a tuple or list, got bytearray"),
        ("BIGINT", memoryview(b"7"), "must be a tuple or list, got memoryview"),
    ],
)
def test_wrong_parameters(cursor, column_type, parameters, message):
    # The character or byte fits the only column, so nothing else is wrong with the INSERT.
    cursor.execute(f"CREATE TABLE one (a {column_type}) ORDER BY (a)")
    insert = "INSERT INTO one (a) VALUES (?)"
    with pytest.raises(dbapi.ProgrammingError, match=message):
        cursor.execute(insert, parameters)
    with pytest.raises(dbapi.ProgrammingError, match=message):
        cursor.executemany(insert, [parameters])
    cursor.execute("SELECT a FROM one")
    assert cursor.fetchall() == []


def test_locked_data_directory(data_dir, connection):
    with pytest.raises(dbapi.OperationalError) as caught:
        pipedb.connect(data_dir)
    assert caught.value.code == "LOCKED"


def test_path_that_is_a_file(data_dir):
    path = data_dir / "file"
    path.write_text("")
    with pytest.raises(dbapi.OperationalError):
        pipedb.connect(path)


def test_fetch_before_execute(connection):
    cursor = connection.cursor()
    for fetch in (cursor.fetchone, cursor.fetchmany, cursor.fetchall, lambda: next(cursor)):
        with pytest.raises(dbapi.ProgrammingError):
            fetch()


@pytest.mark.parametrize("sql", ["SET x = 1", "SELEC"])
def test_execute_drops_the_previous_result(filled, sql):
    filled.execute("SELECT a FROM t")
    try:
        filled.execute(sql)
    except dbapi.ProgrammingError:
        pass
    with pytest.raises(dbapi.ProgrammingError, match="no rows to fetch"):
        filled.fetchall()


def test_corrupt_part_is_not_mistaken_for_the_end_of_the_rows(data_dir, filled):
    filled.execute("SELECT a FROM t")
    parts(data_dir)[0].write_bytes(b"")
    for _ in range(2):
        with pytest.raises(dbapi.InternalError) as caught:
            filled.fetchall()
        assert caught.value.code == "DATA_CORRUPT"
        assert filled.rowcount == -1


def test_closed_connection(data_dir, connection, filled):
    filled.execute("SELECT a FROM t")
    connection.close()
    connection.close()
    for use in (
        connection.cursor,
        connection.commit,
        lambda: filled.execute("SELECT a FROM t"),
        lambda: filled.executemany("INSERT INTO t (a) VALUES (?)", [(1,)]),
        filled.fetchone,
        filled.fetchmany,
        filled.fetchall,
        lambda: next(filled),
    ):
        with pytest.raises(dbapi.InterfaceError):
            use()
    filled.close()
    pipedb.connect(data_dir).close()


def test_connection_closed_by_another_thread_during_a_call(monkeypatch, connection, filled):
    read_column = scan.read_column

    def close_and_read(path):
        connection.close()
        return read_column(path)

    monkeypatch.setattr(scan, "read_column", close_and_read)
    filled.execute("SELECT a FROM t")
    with pytest.raises(dbapi.InterfaceError, match="Connection is closed"):
        filled.fetchall()


def test_interrupted_fetch_drops_the_result(monkeypatch, filled):
    def interrupt(path):
        raise KeyboardInterrupt

    filled.execute("SELECT a FROM t")
    with monkeypatch.context() as patch:
        patch.setattr(scan, "read_column", interrupt)
        with pytest.raises(KeyboardInterrupt):
            filled.fetchall()
    with pytest.raises(dbapi.ProgrammingError):
        filled.fetchone()
    filled.execute("SELECT a FROM t")
    assert len(filled.fetchall()) == 5


def test_with_block_closes_the_connection(data_dir):
    with pipedb.connect(data_dir) as connection:
        connection.cursor()
    with pytest.raises(dbapi.InterfaceError):
        connection.cursor()
    with pytest.raises(dbapi.InterfaceError):
        connection.__enter__()
    pipedb.connect(data_dir).close()


def test_garbage_collection_releases_the_lock(data_dir):
    cursor = pipedb.connect(data_dir).cursor()
    gc.collect()
    cursor.execute("CREATE TABLE t (a BIGINT) ORDER BY (a)")  # the Cursor keeps it open
    cursor.execute("SELECT a FROM t")
    del cursor
    gc.collect()
    pipedb.connect(data_dir).close()


def test_closed_cursor(connection, filled):
    filled.execute("SELECT a FROM t")
    filled.close()
    filled.close()
    for use in (filled.fetchall, lambda: filled.execute("SELECT a FROM t")):
        with pytest.raises(dbapi.InterfaceError):
            use()
    connection.cursor().execute("SELECT a FROM t")
