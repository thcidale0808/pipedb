"""The wire server's tests.

Those that only need the wire run against the Python Server and, once it is built
(``cargo build --manifest-path rust/Cargo.toml``), against the Rust ``pipedb serve``.
``python_only`` marks the ones that reach into the server's process.
"""

import functools
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from struct import pack

import pytest

import pipedb
from pipedb import errors
from pipedb.core import scan
from pipedb.errors import PipeDBError
from pipedb.pg import server as server_module
from pipedb.pg.messages import (
    BOOL_OID,
    FLOAT8_OID,
    INT8_OID,
    MAX_LARGE_MESSAGE_LENGTH,
    TEXT_OID,
    AuthenticationOk,
    Bind,
    BindComplete,
    CancelRequest,
    Close,
    CloseComplete,
    CommandComplete,
    DataRow,
    Describe,
    EmptyQueryResponse,
    ErrorResponse,
    Execute,
    Flush,
    GSSENCRequest,
    NegotiateProtocolVersion,
    NoData,
    ParameterDescription,
    ParameterStatus,
    Parse,
    ParseComplete,
    PortalSuspended,
    Query,
    ReadyForQuery,
    RowDescription,
    SSLRequest,
    StartupMessage,
    Sync,
    Terminate,
    decode_backend,
)
from pipedb.pg.server import SQLSTATES, Server, TextFormat

CREATE = "CREATE TABLE t (a BIGINT, b TEXT, c DOUBLE PRECISION, d BOOLEAN) ORDER BY (a)"
INSERT = "INSERT INTO t (a, b, c, d) VALUES (2, 'é', 2.0, FALSE), (1, '', 0.5, TRUE)"
STARTUP = StartupMessage((("user", "ada"), ("database", "db")))

RUST_BINARY = Path(
    os.environ.get(
        "PIPEDB_RUST_BINARY", Path(__file__).parents[1] / "rust" / "target" / "debug" / "pipedb"
    )
)
COMMANDS = {"python": [sys.executable, "-m", "pipedb"], "rust": [str(RUST_BINARY)]}
IMPLEMENTATIONS = tuple(COMMANDS)

python_only = pytest.mark.python_only
needs_compat = pytest.mark.needs_compat


class Client:
    """A minimal Postgres client built on the message codec."""

    def __init__(self, port):
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.buffer = bytearray()

    def send(self, *messages):
        self.socket.sendall(b"".join(message.encode() for message in messages))

    def receive(self):
        """Return the next message, or None once the server closes the connection."""
        while (decoded := decode_backend(self.buffer)) is None:
            chunk = self.socket.recv(65536)
            if not chunk:
                assert not self.buffer
                return None
            self.buffer += chunk
        message, consumed = decoded
        del self.buffer[:consumed]
        return message

    def until_ready(self):
        """Return the messages before the next ReadyForQuery."""
        messages = []
        while not isinstance(message := self.receive(), ReadyForQuery):
            assert message is not None, f"connection closed after {messages}"
            messages.append(message)
        self.status = message.status
        return messages

    def start(self, message=STARTUP):
        self.send(message)
        return self.until_ready()

    def query(self, sql):
        self.send(Query(sql))
        return self.until_ready()

    def batch(self, *messages):
        """Send messages and a Sync, and return the replies before ReadyForQuery."""
        self.send(*messages, Sync())
        return self.until_ready()

    def run(self, sql, *params, types=()):
        return self.batch(Parse("", sql, types), Bind("", "", params), Execute())


@pytest.fixture
def db(data_dir):
    with pipedb.open(data_dir) as db:
        yield db


@contextmanager
def running(server):
    """Run the accept loop in a thread, and close the Server at the end."""
    with server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


class ServerProcess:
    """A ``serve`` command of either implementation, listening on a free port."""

    def __init__(self, implementation, data_dir, *flags):
        self._errors = tempfile.TemporaryFile()
        command = [*COMMANDS[implementation], "serve", str(data_dir), "--port", "0", *flags]
        self.process = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=self._errors,
            text=True,
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
        )
        self.banner = self.process.stdout.readline()
        if not self.banner:
            self.process.wait()
            raise RuntimeError(f"serve did not start: {self.errors()}")
        port = int(self.banner.split("127.0.0.1:")[1].split()[0])
        self.server_address = ("127.0.0.1", port)

    def errors(self):
        """Return what the server has written to stderr."""
        # pread leaves the offset alone, which the server shares and writes at.
        file = self._errors.fileno()
        return os.pread(file, os.fstat(file).st_size, 0).decode()

    def interrupt(self):
        """Stop the server as Ctrl-C does, and return its exit status."""
        self.process.send_signal(signal.SIGINT)
        return self.process.wait(timeout=20)

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        if self.process.poll() is None:
            self.interrupt()
        self.process.stdout.close()
        self._errors.close()


@functools.cache
def rust_unavailable():
    """Return why the Rust server cannot answer a query yet, or None if it can.

    Only a missing binary or an unported layer counts; other failures are left to the tests.
    """
    if not RUST_BINARY.is_file():
        return f"Rust binary not built: {RUST_BINARY}"
    with tempfile.TemporaryDirectory() as data_dir:
        process = subprocess.Popen(
            [str(RUST_BINARY), "serve", data_dir, "--port", "0"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            if banner := process.stdout.readline():
                client = Client(int(banner.split("127.0.0.1:")[1].split()[0]))
                client.start()
                client.query("SELECT current_user")
                client.socket.close()
        except (AssertionError, OSError):
            pass
        finally:
            process.kill()
            errors = process.communicate()[1]
    unported = ("not yet implemented", "not ported yet")
    if any(text in errors for text in unported):
        return "the Rust storage or SQL layer is not ported yet"
    return None


@functools.cache
def rust_has_compat():
    """Return False while ``pg/compat.rs`` still passes every query to the engine."""
    with tempfile.TemporaryDirectory() as data_dir, ServerProcess("rust", data_dir) as server:
        client = Client(server.server_address[1])
        client.start()
        [first, *_] = client.query("SELECT 'a'::regclass FROM pg_catalog.pg_index")
        client.socket.close()
    return not isinstance(first, ErrorResponse)


def skip_unless_rust_has_compat():
    if not rust_has_compat():
        pytest.skip("pg/compat.rs is not ported yet")


def skip_unless_rust_can_serve():
    if reason := rust_unavailable():
        pytest.skip(reason)


@pytest.fixture(params=IMPLEMENTATIONS)
def implementation(request):
    """Which server a test that only needs the wire runs against."""
    if request.param == "rust" and (marker := request.node.get_closest_marker("python_only")):
        pytest.skip(f"not run against Rust: {marker.args[0]}")
    return request.param


@pytest.fixture
def server(implementation, request):
    if implementation == "rust":
        skip_unless_rust_can_serve()
        if request.node.get_closest_marker("needs_compat"):
            skip_unless_rust_has_compat()
        with ServerProcess("rust", request.getfixturevalue("data_dir")) as server:
            yield server
    else:
        with running(Server(request.getfixturevalue("db"), port=0)) as server:
            yield server


@pytest.fixture
def connect(server):
    clients = []

    def connect(start=True):
        client = Client(server.server_address[1])
        clients.append(client)
        if start:
            client.start()
        return client

    yield connect
    for client in clients:
        client.socket.close()


def assert_quiet(server):
    """Check a server process's stderr; capfd checks a Server in this process."""
    if isinstance(server, ServerProcess):
        assert server.errors() == ""


def assert_fatal(client, sqlstate):
    """Check that the next message is a FATAL error, and that the connection then closes."""
    error = client.receive()
    assert (error.sqlstate, dict(error.fields)["S"]) == (sqlstate, "FATAL")
    assert client.receive() is None
    return error


def only_error(messages):
    [error] = messages
    assert isinstance(error, ErrorResponse)
    return error


def test_listens_on_loopback_only(server):
    assert server.server_address[0] == "127.0.0.1"


def test_startup_trusts_any_user_and_reports_parameters(connect):
    first, *statuses = connect(start=False).start()

    assert first == AuthenticationOk()
    assert all(isinstance(status, ParameterStatus) for status in statuses)
    parameters = {status.name: status.value for status in statuses}
    assert parameters["server_version"].startswith("16.0")
    assert parameters["client_encoding"] == "UTF8"


def test_startup_parameters_match_show(connect):
    client = connect(start=False)
    _, *statuses = client.start()
    for status in statuses:
        _, row, complete = client.query(f"SHOW {status.name}")
        assert row == DataRow((status.value.encode(),))
        assert complete == CommandComplete("SHOW")


@pytest.mark.parametrize(
    ("parameters", "database"),
    [((("user", "ann"), ("database", "mydb")), "mydb"), ((("user", "ann"),), "ann")],
)
def test_catalog_repeats_the_names_the_client_connected_with(connect, parameters, database):
    client = connect(start=False)
    client.start(StartupMessage(parameters))
    client.query(CREATE)
    name = database.encode()

    _, row, _ = client.query("SELECT current_database(), current_user")
    assert row == DataRow((name, b"ann"))
    _, row, _ = client.query(f"SELECT datname FROM pg_database WHERE datname = '{database}'")
    assert row == DataRow((name,))
    _, row, _ = client.query(
        f"SELECT table_name FROM information_schema.tables WHERE table_catalog = '{database}'"
    )
    assert row == DataRow((b"t",))


def test_catalog_queries_send_null(connect):
    client = connect()
    client.query(CREATE)
    _, *rows, _ = client.query(
        "SELECT column_name, numeric_precision FROM information_schema.columns"
    )
    assert rows == [
        DataRow((b"a", b"64")),
        DataRow((b"b", None)),
        DataRow((b"c", b"53")),
        DataRow((b"d", None)),
    ]


def test_encryption_requests_are_refused_then_startup_continues(connect):
    client = connect(start=False)
    for request in (GSSENCRequest(), SSLRequest()):
        client.send(request)
        assert client.socket.recv(10) == b"N"

    assert client.start()[0] == AuthenticationOk()


def test_newer_protocol_version_is_negotiated_down(connect):
    startup = StartupMessage((("user", "ada"), ("_pq_.extra", "1")), minor_version=2)

    first, second, *_ = connect(start=False).start(startup)

    assert first == NegotiateProtocolVersion(unrecognized_options=("_pq_.extra",))
    assert second == AuthenticationOk()


def test_unsupported_major_version_is_fatal(connect):
    client = connect(start=False)
    client.socket.sendall(pack("!iHH", 8, 2, 0))
    assert_fatal(client, "08P01")


def test_cancel_request_closes_the_connection(connect):
    client = connect(start=False)
    client.send(CancelRequest(1, 2))
    assert client.receive() is None


def test_create_insert_select(connect):
    client = connect()

    assert client.query(CREATE) == [CommandComplete("CREATE TABLE")]
    assert client.query(INSERT + ";") == [CommandComplete("INSERT 0 2")]
    description, *rows, complete = client.query("SELECT * FROM t")

    assert isinstance(description, RowDescription)
    assert [(field.name, field.type_oid) for field in description.fields] == [
        ("a", INT8_OID),
        ("b", TEXT_OID),
        ("c", FLOAT8_OID),
        ("d", BOOL_OID),
    ]
    assert rows == [
        DataRow((b"1", b"", b"0.5", b"t")),
        DataRow((b"2", "é".encode(), b"2", b"f")),
    ]
    assert complete == CommandComplete("SELECT 2")


def test_explain_is_a_one_column_result(connect):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)

    description, *rows, complete = client.query("EXPLAIN SELECT a FROM t")
    assert [(field.name, field.type_oid) for field in description.fields] == [
        ("QUERY PLAN", TEXT_OID)
    ]
    assert rows == [
        DataRow((b"Project (a)",)),
        DataRow((b"  ->  Scan t (parts 1) cols=[a]",)),
    ]
    assert complete == CommandComplete("EXPLAIN")

    _, root, scan, planning, execution, complete = client.query("EXPLAIN ANALYZE SELECT a FROM t")
    assert b"(actual rows=2 " in root.values[0]
    assert b" parts_read=1 " in scan.values[0]
    assert planning.values[0].startswith(b"Planning Time: ")
    assert execution.values[0].startswith(b"Execution Time: ")
    assert complete == CommandComplete("EXPLAIN")


def test_select_without_rows_still_describes_its_columns(connect):
    client = connect()
    client.query(CREATE)

    description, complete = client.query("SELECT b FROM t")

    assert [field.name for field in description.fields] == ["b"]
    assert complete == CommandComplete("SELECT 0")


def test_result_larger_than_the_send_buffer(connect):
    client = connect()
    client.query(CREATE)
    rows = ", ".join(f"({n}, '{'x' * 100}', 0.5, TRUE)" for n in range(5000))
    client.query(f"INSERT INTO t (a, b, c, d) VALUES {rows}")

    _, *rows, complete = client.query("SELECT a FROM t")
    assert [int(row.values[0]) for row in rows] == list(range(5000))
    assert complete == CommandComplete("SELECT 5000")

    assert len(client.query("SELECT * FROM t")) == 5002


@pytest.mark.parametrize("sql", ["", " ", ";", "-- comment", "/* a */ ;"])
def test_empty_query(connect, sql):
    assert connect().query(sql) == [EmptyQueryResponse()]


def test_several_statements_in_one_query(loaded):
    begin, description, *rows, complete = loaded.query("BEGIN; SELECT a FROM t")

    assert begin == CommandComplete("BEGIN")
    assert [field.name for field in description.fields] == ["a"]
    assert numbers(rows) == [0, 1, 2, 3, 4]
    assert complete == CommandComplete("SELECT 5")
    assert loaded.status == "T"
    # A second ReadyForQuery would come before this reply.
    assert loaded.query(";COMMIT;; ROLLBACK; -- end") == [
        CommandComplete("COMMIT"),
        CommandComplete("ROLLBACK"),
    ]
    assert loaded.status == "I"


@pytest.mark.parametrize(
    ("bad", "sqlstate", "position"),
    [
        ("SELECT * FORM t", "42601", 10),
        ("{", "42601", 1),
        ("~", "0A000", 1),
        ("SELECT 'open; COMMIT", "42601", 8),
        ("COMMIT /* open; COMMIT", "42601", 8),
        ("DELETE FROM t", "0A000", 1),
        ("SELECT a FROM missing", "42P01", None),
    ],
)
def test_error_skips_the_remaining_statements(connect, bad, sqlstate, position):
    client = connect()
    client.query(CREATE)
    before = f"{INSERT}; "

    inserted, error = client.query(f"{before}{bad}; CREATE TABLE u (a INT) ORDER BY (a)")

    assert inserted == CommandComplete("INSERT 0 2")
    assert error.sqlstate == sqlstate
    expected = None if position is None else str(len(before) + position)
    assert dict(error.fields).get("P") == expected
    assert numbers(client.query("SELECT a FROM t")) == [1, 2]
    assert only_error(client.query("SELECT a FROM u")).sqlstate == "42P01"


def test_semicolons_in_strings_and_comments_do_not_split(connect):
    client = connect()
    client.query(CREATE)

    assert client.query(
        "INSERT INTO t (a, b, c, d) /* ; /* ; */ ; */ VALUES -- ; '\n"
        " (1, 'x;''; y', 0.5, TRUE); COMMIT"
    ) == [CommandComplete("INSERT 0 1"), CommandComplete("COMMIT")]
    assert client.query("SELECT b FROM t")[1:-1] == [DataRow((b"x;'; y",))]


@needs_compat
def test_catalog_query_beyond_the_engine_among_several_statements(connect):
    sql = "SELECT 'a;b'::regclass FROM pg_catalog.pg_class c; COMMIT"
    description, *complete = connect().query(sql)
    assert isinstance(description, RowDescription)
    assert complete == [CommandComplete("SELECT 0"), CommandComplete("COMMIT")]


def test_parse_takes_one_statement(loaded):
    assert only_error(loaded.batch(Parse("", "BEGIN; SELECT a FROM t"))).sqlstate == "42601"


def test_portals_end_with_their_block_inside_a_query(loaded):
    loaded.query("BEGIN")
    loaded.batch(Parse("s", "SELECT a FROM t"), Bind("p", "s"), Execute("p", 1))
    loaded.query("COMMIT; BEGIN")
    assert only_error(loaded.batch(Execute("p"))).sqlstate == "34000"


def test_syntax_error_keeps_the_connection_usable(connect):
    client = connect()

    error = only_error(client.query("SELECT * FORM t"))

    assert error.sqlstate == "42601"
    assert dict(error.fields)["S"] == "ERROR"
    assert dict(error.fields)["P"] == "10"  # FORM, counting from 1
    assert "position" not in error.message
    assert client.query(CREATE) == [CommandComplete("CREATE TABLE")]


@pytest.mark.parametrize(
    ("sql", "sqlstate"),
    [
        ("SELECT 'open", "42601"),
        ("DELETE FROM t", "0A000"),
        ("SELECT a FROM missing", "42P01"),
        (CREATE, "42P07"),
        ("SELECT z FROM t", "42000"),
        ("SELECT a FROM t WHERE a = 'x'", "22000"),
        ("SELECT a FROM t WHERE a = $1", "42P02"),
    ],
)
def test_errors_map_to_sqlstates(connect, sql, sqlstate):
    client = connect()
    client.query(CREATE)

    assert only_error(client.query(sql)).sqlstate == sqlstate
    assert client.query("BEGIN") == [CommandComplete("BEGIN")]


def test_error_position_counts_from_the_start_of_the_query(connect):
    error = only_error(connect().query("/* a */ SHOW ALL"))
    assert (error.sqlstate, dict(error.fields)["P"]) == ("0A000", "9")


@python_only("closes the Database in process")
def test_closing_the_database_ends_the_connection_at_its_next_query(connect, db):
    client = connect()
    client.query(CREATE)
    db.close()
    client.send(Query("SELECT a FROM t"))
    assert_fatal(client, "57P01")


def test_every_pipedb_code_has_a_sqlstate():
    codes = {
        value.code
        for value in vars(errors).values()
        if isinstance(value, type) and issubclass(value, PipeDBError)
    }
    assert codes | {"PROTOCOL_VIOLATION"} == set(SQLSTATES)


def test_error_while_reading_rows_follows_the_rows_already_sent(connect, data_dir):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    for path in data_dir.rglob("b.col"):
        path.write_bytes(b"")

    messages = client.query("SELECT b FROM t")

    assert isinstance(messages[0], RowDescription)
    assert only_error(messages[1:]).sqlstate == "XX001"
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]


@python_only("makes the Database raise in process")
@pytest.mark.parametrize("exception", [OSError, ValueError, ConnectionError])
def test_unexpected_exception_is_logged_and_hidden(connect, db, monkeypatch, caplog, exception):
    def fail(sql, **options):
        raise exception("secret detail")

    client = connect()
    with monkeypatch.context() as patch:
        patch.setattr(db, "execute", fail)
        error = only_error(client.query("COMMIT"))

    assert error.sqlstate == "XX000"
    assert "secret" not in error.message
    assert "secret detail" in caplog.text
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]


def test_two_clients_at_once(connect):
    one, two = connect(), connect()
    one.query(CREATE)
    two.query(INSERT)
    assert one.query("SELECT a FROM t")[-1] == CommandComplete("SELECT 2")

    # Both queries are in flight before either client reads its reply.
    one.send(Query("SELECT a FROM t WHERE a = 1"))
    two.send(Query("SELECT a FROM t WHERE a = 2"))
    assert two.until_ready()[1] == DataRow((b"2",))
    assert one.until_ready()[1] == DataRow((b"1",))


def test_concurrent_inserts_all_commit(connect):
    clients = [connect() for _ in range(4)]
    clients[0].query(CREATE)

    def insert(client, start):
        for a in range(start, start + 10):
            client.query(f"INSERT INTO t (a, b, c, d) VALUES ({a}, 'x', 1, TRUE)")

    threads = [
        threading.Thread(target=insert, args=(client, index * 10))
        for index, client in enumerate(clients)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    _, *rows, _ = clients[0].query("SELECT a FROM t")
    assert [int(row.values[0]) for row in rows] == list(range(40))


def test_pipelined_and_split_messages(connect):
    client = connect()
    data = Query(CREATE).encode() + Query(INSERT).encode()
    client.socket.sendall(data[:-5])
    assert client.until_ready() == [CommandComplete("CREATE TABLE")]
    client.socket.sendall(data[-5:])
    assert client.until_ready() == [CommandComplete("INSERT 0 2")]


# -- extended query protocol


@pytest.fixture
def loaded(connect):
    """A client of a Database whose Table ``t`` has five rows, with ``a`` from 0 to 4."""
    client = connect()
    client.query(CREATE)
    rows = ", ".join(f"({n}, 'r{n}', {n}.5, {n % 2 == 0})" for n in range(5))
    client.query(f"INSERT INTO t (a, b, c, d) VALUES {rows}")
    return client


def numbers(messages):
    return [int(message.values[0]) for message in messages if isinstance(message, DataRow)]


def test_parse_bind_execute_with_params(connect):
    client = connect()
    client.query(CREATE)
    insert = "INSERT INTO t (a, b, c, d) VALUES ($1, $2, $3, $4), ($5, 'x', 1, FALSE)"

    assert client.run(insert, b"1", "é".encode(), b"2.5", b"t", b"-7") == [
        ParseComplete(),
        BindComplete(),
        CommandComplete("INSERT 0 2"),
    ]
    select = "SELECT b, c, d FROM t WHERE a = $2 AND b = $1 LIMIT $3"
    assert client.run(select, "é".encode(), b"1", b"10") == [
        ParseComplete(),
        BindComplete(),
        DataRow(("é".encode(), b"2.5", b"t")),
        CommandComplete("SELECT 1"),
    ]


def test_describe_statement_and_portal(loaded):
    sql = "SELECT d, a FROM t WHERE b = $1 AND $3 AND c < $2 LIMIT $4"
    parsed, params, columns = loaded.batch(Parse("s", sql), Describe("S", "s"))

    assert parsed == ParseComplete()
    assert params == ParameterDescription((TEXT_OID, FLOAT8_OID, BOOL_OID, INT8_OID))
    assert [(field.name, field.type_oid) for field in columns.fields] == [
        ("d", BOOL_OID),
        ("a", INT8_OID),
    ]
    bind = Bind("p", "s", (b"r2", b"9", b"on", b"1"))
    assert loaded.batch(bind, Describe("P", "p"), Execute("p")) == [
        BindComplete(),
        columns,
        DataRow((b"t", b"2")),
        CommandComplete("SELECT 1"),
    ]


@pytest.mark.parametrize(
    ("sql", "params", "oids", "rows"),
    [
        (
            "SELECT relname FROM pg_catalog.pg_class WHERE relname = $1 AND oid > $2",
            (b"t", b"0"),
            (TEXT_OID, INT8_OID),
            [(b"t",)],
        ),
        (
            "SELECT table_name, table_catalog FROM information_schema.tables "
            "WHERE table_catalog = current_database() AND current_user = $1 LIMIT $2",
            (b"ada", b"9"),
            (TEXT_OID, INT8_OID),
            [(b"t", b"db")],
        ),
        ("SELECT current_user, current_database()", (), (), [(b"ada", b"db")]),
        ("SHOW server_version_num", (), (), [(b"160000",)]),
    ],
)
def test_catalog_queries(loaded, sql, params, oids, rows):
    parsed, types, columns, bound, *data, complete = loaded.batch(
        Parse("", sql), Describe("S"), Bind("", "", params), Execute()
    )

    assert (parsed, types, bound) == (ParseComplete(), ParameterDescription(oids), BindComplete())
    assert len(columns.fields) == len(rows[0])
    assert data == [DataRow(row) for row in rows]
    assert complete == CommandComplete("SHOW" if sql.startswith("SHOW") else "SELECT 1")
    # The simple protocol describes the same columns.
    if not params:
        assert loaded.query(sql) == [columns, *data, complete]


@python_only("watches column reads in process")
def test_explain_takes_parameters_and_runs_only_at_execute(loaded, monkeypatch):
    reads = []
    read_column = scan.read_column
    monkeypatch.setattr(scan, "read_column", lambda path: reads.append(path) or read_column(path))
    sql = "EXPLAIN ANALYZE SELECT a FROM t WHERE b = $1 LIMIT $2"

    _, types, columns, _ = loaded.batch(
        Parse("s", sql), Describe("S", "s"), Bind("", "s", (b"r2", b"9"))
    )
    assert types == ParameterDescription((TEXT_OID, INT8_OID))
    assert [field.name for field in columns.fields] == ["QUERY PLAN"]
    assert reads == []

    _, root, *_, complete = loaded.batch(Bind("", "s", (b"r2", b"9")), Execute())
    assert b"(actual rows=1 " in root.values[0]
    assert complete == CommandComplete("EXPLAIN")
    assert reads


def test_catalog_parameter_declared_as_oid_and_name(loaded):
    [relation] = [m for m in loaded.query("SELECT oid FROM pg_class") if isinstance(m, DataRow)]
    sql = "SELECT attname FROM pg_attribute WHERE attrelid = $1 AND attname = $2"

    replies = loaded.run(sql, *relation.values, b"c", types=(26, 19))

    assert replies[2:] == [DataRow((b"c",)), CommandComplete("SELECT 1")]


@pytest.mark.parametrize(
    ("sql", "oids"),
    [
        ("INSERT INTO t (b, a, d, c) VALUES ($1, $2, $3, $4)", (25, 20, 16, 701)),
        ("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", (20, 25, 701, 16)),
        (CREATE.replace("TABLE t", "TABLE u"), ()),
        ("BEGIN", ()),
        ("", ()),
    ],
)
def test_describe_statement_without_rows(loaded, sql, oids):
    _, params, columns = loaded.batch(Parse("", sql), Describe("S"))
    assert (params, columns) == (ParameterDescription(oids), NoData())


def test_parse_and_describe_run_nothing(loaded):
    insert = "INSERT INTO t (a, b, c, d) VALUES (9, 'x', 1, TRUE)"
    loaded.batch(Parse("", insert), Bind("", ""), Describe("P"))
    loaded.batch(Parse("", CREATE.replace("TABLE t", "TABLE u")), Describe("S"))

    assert numbers(loaded.query("SELECT a FROM t")) == [0, 1, 2, 3, 4]
    assert only_error(loaded.query("SELECT a FROM u")).sqlstate == "42P01"


@pytest.mark.parametrize(
    ("sql", "declared", "described"),
    [
        ("SELECT a FROM t WHERE c = $1", (23,), (23,)),
        ("SELECT a FROM t WHERE c = $1", (0,), (FLOAT8_OID,)),
        ("SELECT a FROM t WHERE c = $2 AND a = $1", (705, 1700), (INT8_OID, 1700)),
        ("SELECT a FROM t WHERE a = $2 AND d = $1", (16,), (BOOL_OID, INT8_OID)),
        ("SELECT a FROM t", (0, 20), (TEXT_OID, INT8_OID)),
    ],
)
def test_declared_parameter_types(loaded, sql, declared, described):
    _, params, _ = loaded.batch(Parse("", sql, declared), Describe("S"))
    assert params == ParameterDescription(described)


def test_declared_parameters_the_sql_does_not_use_still_need_values(loaded):
    sql = "SELECT a FROM t WHERE a = $1"
    assert numbers(loaded.run(sql, b"3", b"extra", types=(20, 25))) == [3]
    assert loaded.run(sql, b"3", types=(20, 25))[-1].sqlstate == "08P01"


def test_prepared_statement_is_reused_until_closed(loaded):
    loaded.batch(Parse("s", "SELECT a FROM t WHERE a > $1"))

    for low in (1, 3):
        replies = loaded.batch(Bind("", "s", (str(low).encode(),)), Execute())
        assert numbers(replies) == list(range(low + 1, 5))
    assert only_error(loaded.batch(Parse("s", "BEGIN"))).sqlstate == "42P05"

    assert loaded.batch(Close("S", "s"), Close("P", "none")) == [CloseComplete()] * 2
    assert only_error(loaded.batch(Bind("", "s", (b"1",)))).sqlstate == "26000"


def test_simple_query_drops_the_unnamed_statement(loaded):
    loaded.batch(Parse("", "SELECT a FROM t"))
    assert numbers(loaded.batch(Bind("", ""), Execute())) == [0, 1, 2, 3, 4]
    loaded.query("COMMIT")
    assert only_error(loaded.batch(Bind("", ""))).sqlstate == "26000"


def test_two_portals_of_one_statement(loaded):
    replies = loaded.batch(
        Parse("s", "SELECT a FROM t WHERE a = $1"),
        Bind("one", "s", (b"1",)),
        Bind("two", "s", (b"2",)),
        Execute("two"),
        Execute("one"),
    )
    assert numbers(replies) == [2, 1]


def test_execute_row_limit_suspends_the_portal(loaded):
    replies = loaded.batch(
        Parse("", "SELECT a FROM t WHERE a < 4"), Bind("", ""), *[Execute("", 2)] * 3
    )
    assert [m if not isinstance(m, DataRow) else int(m.values[0]) for m in replies[2:]] == [
        0,
        1,
        PortalSuspended(),
        2,
        3,
        PortalSuspended(),
        CommandComplete("SELECT 0"),
    ]


def test_portals_end_at_sync_unless_in_a_block(loaded):
    select = Parse("s", "SELECT a FROM t")
    loaded.batch(select, Bind("p", "s"), Execute("p", 1))
    assert only_error(loaded.batch(Execute("p", 1))).sqlstate == "34000"

    loaded.run("BEGIN")
    assert numbers(loaded.batch(Bind("p", "s"), Execute("p", 1))) == [0]
    assert numbers(loaded.batch(Execute("p", 1))) == [1]
    assert only_error(loaded.batch(Bind("p", "s"))).sqlstate == "42P03"
    # That error ended the open portals.
    assert only_error(loaded.batch(Execute("p", 1))).sqlstate == "34000"

    loaded.batch(Bind("p", "s"), Execute("p", 1))
    loaded.run("COMMIT")
    assert only_error(loaded.batch(Execute("p", 1))).sqlstate == "34000"


def test_a_portal_never_inserts_twice(loaded):
    sql = "INSERT INTO t (a, b, c, d) VALUES (9, 'x', 1, TRUE)"
    *_, complete, error = loaded.batch(Parse("", sql), Bind("", ""), Execute(), Execute())

    assert (complete, error.sqlstate) == (CommandComplete("INSERT 0 1"), "55000")
    assert numbers(loaded.query("SELECT a FROM t")) == [0, 1, 2, 3, 4, 9]


def test_empty_statement(connect):
    assert connect().run(" ; ") == [ParseComplete(), BindComplete(), EmptyQueryResponse()]


def test_error_mid_batch_skips_to_sync_and_sends_one_ready(loaded):
    insert = "INSERT INTO t (a, b, c, d) VALUES (9, 'x', 1, TRUE)"
    loaded.send(
        Parse("", "SELECT a FROM t WHERE a = $1"),
        Bind("", "", (b"one",)),
        Execute(),
        Flush(),
        Query(insert),
        Parse("", insert),
        Bind("", ""),
        Execute(),
        Sync(),
        Query("COMMIT"),
    )

    parsed, error = loaded.until_ready()
    assert (parsed, error.sqlstate) == (ParseComplete(), "22P02")
    # The next reply is the COMMIT's, so the failed batch sent exactly one ReadyForQuery.
    assert loaded.until_ready() == [CommandComplete("COMMIT")]
    assert numbers(loaded.query("SELECT a FROM t")) == [0, 1, 2, 3, 4]


def test_error_is_sent_before_sync(loaded):
    loaded.send(Execute("missing"))
    assert loaded.receive().sqlstate == "34000"
    loaded.send(Sync())
    assert loaded.until_ready() == []


def test_flush_sends_the_replies_so_far(loaded):
    loaded.send(Parse("", "SELECT a FROM t"), Flush())
    assert loaded.receive() == ParseComplete()
    assert loaded.batch() == []


@pytest.mark.parametrize(
    ("sql", "sqlstate"),
    [
        ("SELECT * FORM t", "42601"),
        ("DELETE FROM t", "0A000"),
        ("SHOW x", "0A000"),
        ("INSERT INTO pg_catalog.pg_class (relname) VALUES ($1)", "0A000"),
        ("CREATE TABLE pg_catalog.x (a BIGINT) ORDER BY (a)", "0A000"),
        ("SELECT a FROM missing", "42P01"),
        ("INSERT INTO missing (a) VALUES ($1)", "42P01"),
        ("SELECT z FROM t", "42000"),
    ],
)
def test_parse_reports_errors_in_the_sql(loaded, sql, sqlstate):
    assert only_error(loaded.batch(Parse("", sql))).sqlstate == sqlstate
    assert only_error(loaded.batch(Bind("", ""))).sqlstate == "26000"


@pytest.mark.parametrize(
    ("bind", "sqlstate"),
    [
        (Bind("", "", ()), "08P01"),
        (Bind("", "", (b"1", b"2")), "08P01"),
        (Bind("", "", (None,)), "0A000"),
        (Bind("", "", (b"1.5",)), "22P02"),
        (Bind("", "", (b"9223372036854775808",)), "22003"),
        (Bind("", "", (b"1\0",)), "22021"),
        (Bind("", "", (b"\xff",)), "22021"),
        (Bind("", "", (bytes(7),), param_formats=(1,)), "22P03"),
        (Bind("", "", (b"1",), result_formats=(0, 0)), "08P01"),
    ],
)
def test_bad_bind(loaded, bind, sqlstate):
    parse = Parse("", "SELECT a FROM t WHERE a = $1")
    _, error = loaded.batch(parse, bind, Execute())
    assert error.sqlstate == sqlstate


def test_unsupported_parameter_type(loaded):
    replies = loaded.batch(Parse("", "SELECT a FROM t WHERE a = $1", (1082,)))
    assert only_error(replies).sqlstate == "0A000"


def test_parameter_declared_with_a_type_the_column_rejects(loaded):
    replies = loaded.run("SELECT a FROM t WHERE a = $1", b"1", types=(TEXT_OID,))
    assert replies[-1].sqlstate == "22000"


@pytest.mark.parametrize(
    ("data", "oid", "value"),
    [
        (b" -7 ", INT8_OID, -7),
        (b"-32768", 21, -32768),
        (b"4294967295", 26, 4294967295),
        (b"1e3", FLOAT8_OID, 1000.0),
        (b"-Infinity", FLOAT8_OID, float("-inf")),
        (b"9007199254740993", 1700, 9007199254740993),
        (b"5.00", 1700, 5),
        (b"-9223372036854775808", 1700, -(2**63)),
        (b"9223372036854775808", 1700, 2.0**63),
        (b"0.1", 1700, 0.1),
        (b"TRUE", BOOL_OID, True),
        (b"0", BOOL_OID, False),
        (b" x ", TEXT_OID, " x "),
    ],
)
def test_text_format_decode(data, oid, value):
    decoded = TextFormat.decode(data, oid)
    assert (type(decoded), decoded) == (type(value), value)


@pytest.mark.parametrize(
    ("data", "oid", "error"),
    [
        (b"", INT8_OID, ValueError),
        (b"1_0", INT8_OID, ValueError),
        ("\u0661".encode(), INT8_OID, ValueError),
        (b"x", FLOAT8_OID, ValueError),
        (b"x", 1700, ValueError),
        (b"o", BOOL_OID, ValueError),
        (b"\xff", TEXT_OID, UnicodeDecodeError),
        (b"a\0b", TEXT_OID, UnicodeDecodeError),
        (b"32768", 21, OverflowError),
        (b"2147483648", 23, OverflowError),
        (b"-1", 26, OverflowError),
        (b"9223372036854775808", INT8_OID, OverflowError),
        (b"1e400", FLOAT8_OID, OverflowError),
        (b"-1e999999999", 1700, OverflowError),
    ],
)
def test_text_format_decode_rejects_bad_values(data, oid, error):
    with pytest.raises(error):
        TextFormat.decode(data, oid)


def test_numeric_parameter_is_exact_for_large_integers(loaded):
    big = 2**53
    rows = f"({big}, 'even', 1, TRUE), ({big + 1}, 'odd', 1, TRUE)"
    loaded.query(f"INSERT INTO t (a, b, c, d) VALUES {rows}")
    replies = loaded.run("SELECT b FROM t WHERE a = $1", str(big + 1).encode(), types=(1700,))
    assert replies[2:] == [DataRow((b"odd",)), CommandComplete("SELECT 1")]


@pytest.mark.parametrize("oid", [1700, FLOAT8_OID])
def test_whole_number_of_another_type_goes_into_an_int_column(loaded, oid):
    insert = "INSERT INTO t (a, b, c, d) VALUES ($1, 'x', $2, TRUE)"
    assert loaded.run(insert, b"5", b"5", types=(oid, oid))[-1] == CommandComplete("INSERT 0 1")
    assert loaded.run(insert, b"5.5", b"5", types=(oid, oid))[-1].sqlstate == "22000"

    _, row, _ = loaded.query("SELECT a, c FROM t WHERE a = 5")
    assert row == DataRow((b"5", b"5"))


def test_ready_for_query_reports_the_block(loaded):
    assert loaded.status == "I"
    loaded.run("BEGIN")
    assert loaded.status == "T"
    loaded.batch(Execute("missing"))
    assert loaded.status == "T"
    loaded.query("ROLLBACK")
    assert loaded.status == "I"


@pytest.mark.parametrize("extended", [False, True])
def test_deallocate_drops_prepared_statements(loaded, extended):
    run = loaded.run if extended else loaded.query
    loaded.batch(*(Parse(name, "SELECT a FROM t") for name in ("one", "Two", "three")))

    assert run("DEALLOCATE one")[-1] == CommandComplete("DEALLOCATE")
    assert run('DEALLOCATE PREPARE "Two"')[-1] == CommandComplete("DEALLOCATE")
    for name in ("one", "Two"):
        assert only_error(loaded.batch(Describe("S", name))).sqlstate == "26000"
    assert run("DEALLOCATE one")[-1].sqlstate == "26000"

    assert len(loaded.batch(Describe("S", "three"))) == 2
    assert run("DEALLOCATE ALL")[-1] == CommandComplete("DEALLOCATE ALL")
    assert only_error(loaded.batch(Describe("S", "three"))).sqlstate == "26000"


@python_only("makes decoding raise in process")
def test_unexpected_exception_logs_the_sql_of_its_own_statement(loaded, monkeypatch, caplog):
    def fail(data, oid):
        raise OSError("secret detail")

    loaded.batch(Parse("one", "SELECT a FROM t WHERE a = $1"), Parse("two", "SELECT b FROM t"))
    monkeypatch.setattr(TextFormat, "decode", fail)

    assert only_error(loaded.batch(Bind("", "one", (b"1",)))).sqlstate == "XX000"
    assert "Bind failed: SELECT a FROM t WHERE a = $1" in caplog.text


def test_error_while_reading_rows_ends_the_batch(loaded, data_dir):
    for path in data_dir.rglob("b.col"):
        path.write_bytes(b"")

    *_, bound, error = loaded.run("SELECT b FROM t")

    assert (bound, error.sqlstate) == (BindComplete(), "XX001")
    assert loaded.query("COMMIT") == [CommandComplete("COMMIT")]


def test_extended_set_refuses_other_client_encodings(connect):
    client = connect()
    assert client.run("SET client_encoding TO 'LATIN1'")[-1].sqlstate == "0A000"
    assert client.run("SET client_encoding TO 'UTF8'")[-1] == CommandComplete("SET")


@python_only("closes the Database in process")
@pytest.mark.parametrize("step", [Parse("", "COMMIT"), Execute("")])
def test_closing_the_database_ends_the_connection_in_a_batch(loaded, db, step):
    loaded.run("BEGIN")
    loaded.batch(Parse("", "SELECT a FROM t"), Bind("", ""), Execute("", 1))
    db.close()
    loaded.send(step, Sync())
    assert_fatal(loaded, "57P01")


def test_malformed_query_keeps_the_connection_usable(connect):
    client = connect()
    client.socket.sendall(b"Q" + pack("!i", 6) + b"\xff\0")
    assert only_error(client.until_ready()).sqlstate == "08P01"
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]


def test_broken_framing_is_fatal(connect):
    client = connect()
    client.socket.sendall(b"!")
    assert_fatal(client, "08P01")


def test_terminate_and_disconnects_leave_the_server_running(connect, server, capfd):
    polite = connect()
    polite.send(Terminate())
    assert polite.receive() is None
    connect(start=False).socket.close()
    abrupt = connect()
    abrupt.socket.sendall(b"Q\0")
    abrupt.socket.close()

    assert connect().query("COMMIT") == [CommandComplete("COMMIT")]
    assert capfd.readouterr().err == ""
    assert_quiet(server)


def test_client_that_resets_the_connection_at_once_is_ignored(connect, server, capfd):
    for _ in range(50):
        client = socket.create_connection(server.server_address)
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, pack("ii", 1, 0))
        client.close()

    assert connect().query("COMMIT") == [CommandComplete("COMMIT")]
    assert capfd.readouterr().err == ""
    assert_quiet(server)


@python_only("shortens the startup timeout in process")
def test_client_that_never_starts_is_disconnected(connect, monkeypatch, capfd):
    monkeypatch.setattr(server_module, "_STARTUP_TIMEOUT", 0.05)
    assert connect(start=False).receive() is None

    client = connect()
    time.sleep(0.1)  # the time limit ends with the startup
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]
    assert capfd.readouterr().err == ""


def test_error_for_an_oversized_query_survives_the_rest_of_the_query(connect):
    client = connect()
    size = MAX_LARGE_MESSAGE_LENGTH + 1
    client.socket.sendall(b"Q" + pack("!i", size) + bytes(size - 4))
    assert_fatal(client, "08P01")


def test_connections_over_the_limit_are_refused(db):
    with running(Server(db, port=0, max_connections=2)) as server:
        port = server.server_address[1]
        one, two, three = Client(port), Client(port), Client(port)
        one.start()
        two.start()
        three.send(STARTUP)
        assert_fatal(three, "53300")

        one.send(Terminate())
        assert one.receive() is None
        wait_until(lambda: server.admit(None))  # its place is free again


def test_connections_that_never_start_are_limited_too(db, monkeypatch):
    monkeypatch.setattr(server_module, "_EXTRA_CONNECTIONS", 1)
    with running(Server(db, port=0, max_connections=1)) as server:
        waiting = [Client(server.server_address[1]) for _ in range(2)]
        assert Client(server.server_address[1]).receive() is None
        assert waiting[0].start()


def wait_until(condition):
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.01)


@pytest.mark.parametrize("encoding", ["UTF8", "'utf-8'", "SQL_ASCII"])
def test_utf8_client_encodings_are_accepted(connect, encoding):
    client = connect(start=False)
    client.start(StartupMessage((("user", "ada"), ("client_encoding", encoding))))
    assert client.query("SET client_encoding TO 'utf-8'") == [CommandComplete("SET")]


def test_other_client_encodings_are_refused(connect):
    client = connect(start=False)
    client.send(StartupMessage((("user", "ada"), ("client_encoding", "LATIN1"))))
    assert "LATIN1" in assert_fatal(client, "0A000").message

    client = connect()
    assert only_error(client.query("SET client_encoding TO 'LATIN1'")).sqlstate == "0A000"
    assert client.query("SET client_encoding = DEFAULT") == [CommandComplete("SET")]


def test_closing_the_server_disconnects_idle_clients(db):
    with running(Server(db, port=0)) as server:
        started, silent = Client(server.server_address[1]), Client(server.server_address[1])
        started.start()
        wait_until(lambda: len(server._open) == 2)

    assert_fatal(started, "57P01")
    assert_fatal(silent, "57P01")


@pytest.mark.parametrize("queries", [[INSERT, INSERT], [f"{INSERT}; {INSERT}"]])
def test_closing_the_server_lets_a_statement_finish_but_starts_no_other(db, monkeypatch, queries):
    entered, release = threading.Event(), threading.Event()
    execute = db.execute

    def slow_execute(sql, **options):
        entered.set()
        assert release.wait(10)
        return execute(sql, **options)

    db.execute(CREATE)
    monkeypatch.setattr(db, "execute", slow_execute)
    with running(Server(db, port=0)) as server:
        client = Client(server.server_address[1])
        client.start()
        client.send(*map(Query, queries))
        assert entered.wait(10)
        # Let the INSERT go on only once the Server is closing.
        threading.Thread(target=lambda: (wait_until(lambda: server.closing), release.set())).start()

    assert client.receive() == CommandComplete("INSERT 0 2")
    if len(queries) == 2:
        assert client.receive() == ReadyForQuery("I")
    assert_fatal(client, "57P01")
    assert len(list(db.scan("t"))) == 2


def test_closing_the_server_gives_up_on_a_client_that_does_not_read(db, monkeypatch):
    monkeypatch.setattr(server_module, "_CLOSE_TIMEOUT", 0.1)
    db.execute(CREATE)
    db.insert_from_statement("t", "abcd", [(n, "x" * 1000, 0.5, True) for n in range(20_000)])
    with running(Server(db, port=0)) as server:
        client = Client(server.server_address[1])
        client.start()
        client.send(Query("SELECT * FROM t"))
        client.socket.recv(1)
        start = time.monotonic()

    assert time.monotonic() - start < 5
    assert not server._open


@pytest.mark.parametrize(
    ("value", "text"),
    [(True, b"t"), (False, b"f"), (-7, b"-7"), (2.0, b"2"), (-0.5, b"-0.5"), (1e300, b"1e+300")],
)
def test_text_format(value, text):
    assert TextFormat.encode(value) == text


@pytest.mark.parametrize("implementation", IMPLEMENTATIONS)
def test_serve_command(data_dir, implementation):
    if implementation == "rust":
        skip_unless_rust_can_serve()
    command = [*COMMANDS[implementation], "serve", str(data_dir), "--port", "0"]
    env = {**os.environ, "PYTHONUNBUFFERED": "1"}
    with subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env
    ) as process:
        try:
            port = int(process.stdout.readline().split("127.0.0.1:")[1].split()[0])
            client = Client(port)
            client.start()
            assert client.query(CREATE) == [CommandComplete("CREATE TABLE")]

            second = subprocess.run(command, capture_output=True, text=True, check=False)
            assert second.returncode == 1
            assert "LOCKED" in second.stderr

            # An open connection does not hold up the shutdown.
            process.send_signal(signal.SIGINT)
            assert process.wait(timeout=10) == 0
            assert process.stderr.read() == ""
            client.socket.close()
        finally:
            process.kill()

    with pipedb.open(data_dir) as db:
        assert list(db.scan("t")) == []


# The Python Server, with a Ctrl-C that arrives while its accept loop runs a weakref callback, as
# the one that forgets a finished thread.
SIGINT_IN_CALLBACK = """
import signal, weakref
from pipedb.__main__ import main
from pipedb.pg.server import Server
process_request = Server.process_request
class Target:
    pass
def interrupted(server, *arguments):
    process_request(server, *arguments)
    target = Target()
    reference = weakref.ref(target, lambda _: signal.raise_signal(signal.SIGINT))
    del target
Server.process_request = interrupted
main()
"""


def test_serve_stops_on_a_ctrl_c_during_a_callback(data_dir, monkeypatch):
    monkeypatch.setitem(COMMANDS, "python", [sys.executable, "-c", SIGINT_IN_CALLBACK])
    with ServerProcess("python", data_dir) as server:
        with socket.create_connection(server.server_address, timeout=10):
            assert server.process.wait(timeout=10) == 0
        assert server.errors() == ""


# The Python Server, but stuck closing, as when a statement or a client takes long.
SLOW_CLOSE = """
import time
from pipedb.__main__ import main
from pipedb.pg.server import Server
def server_close(server):
    print("closing", flush=True)
    time.sleep(60)
Server.server_close = server_close
main()
"""


def test_a_second_ctrl_c_does_not_wait_for_the_close(data_dir, monkeypatch):
    monkeypatch.setitem(COMMANDS, "python", [sys.executable, "-c", SLOW_CLOSE])
    with ServerProcess("python", data_dir) as server:
        server.process.send_signal(signal.SIGINT)
        assert server.process.stdout.readline() == "closing\n"
        assert server.interrupt() == 0
        assert server.errors() == ""


@pytest.mark.parametrize(
    "launcher",
    [
        # SIGINT ignored, as for a background job of a shell.
        "import signal; signal.signal(signal.SIGINT, signal.SIG_IGN)\n"
        "from pipedb.__main__ import main; main()",
        # Served off the main thread, which cannot set signal handlers.
        "import threading; from pipedb.__main__ import main\n"
        "thread = threading.Thread(target=main, daemon=True); thread.start(); thread.join()",
    ],
    ids=["ignored_sigint", "off_the_main_thread"],
)
def test_serve_without_its_ctrl_c_handler(data_dir, monkeypatch, launcher):
    monkeypatch.setitem(COMMANDS, "python", [sys.executable, "-c", launcher])
    with ServerProcess("python", data_dir) as server:
        try:
            if "SIG_IGN" in launcher:
                server.process.send_signal(signal.SIGINT)
                with pytest.raises(subprocess.TimeoutExpired):
                    server.process.wait(timeout=1)
            client = Client(server.server_address[1])
            client.start()
            assert client.query(CREATE) == [CommandComplete("CREATE TABLE")]
            client.socket.close()
        finally:
            server.process.kill()
            server.process.wait()
        assert server.errors() == ""


@pytest.mark.parametrize("arguments", [[], ["serve"], ["serve", "d", "--port", "70000"]])
@pytest.mark.parametrize("implementation", IMPLEMENTATIONS)
def test_bad_command_line(implementation, arguments):
    if implementation == "rust":
        if not RUST_BINARY.is_file():
            pytest.skip(f"Rust binary not built: {RUST_BINARY}")
    result = subprocess.run(
        [*COMMANDS[implementation], *arguments], capture_output=True, text=True, check=False
    )
    assert result.returncode == 2
    assert "usage:" in result.stderr


@pytest.mark.parametrize(
    ("column", "oid", "data"),
    [
        ("a", INT8_OID, pack("!q", 2)),
        ("a", 23, pack("!i", 2)),
        ("a", 21, pack("!h", 2)),
        ("a", 26, pack("!I", 2)),
        ("b", TEXT_OID, "é".encode()),
        ("c", FLOAT8_OID, pack("!d", 2.0)),
        ("c", 700, pack("!f", 2.0)),
        ("d", BOOL_OID, b"\0"),
    ],
)
def test_binary_parameters(connect, column, oid, data):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    parse = Parse("", f"SELECT a FROM t WHERE {column} = $1", (oid,))
    bind = Bind("", "", (data,), param_formats=(1,))

    assert DataRow((b"2",)) in client.batch(parse, bind, Execute())


def test_numeric_parameter_has_no_binary_format(loaded):
    parse = Parse("", "SELECT a FROM t WHERE c = $1", (1700,))
    _, error = loaded.batch(parse, Bind("", "", (bytes(8),), param_formats=(1,)))
    assert error.sqlstate == "0A000"


def test_binary_results(connect):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    parse = Parse("", "SELECT * FROM t LIMIT 1")

    _, _, description, row, _ = client.batch(
        parse, Bind("", "", result_formats=(1,)), Describe("P", ""), Execute()
    )
    assert [field.format for field in description.fields] == [1, 1, 1, 1]
    assert row == DataRow((pack("!q", 1), b"", pack("!d", 0.5), b"\1"))

    _, _, description, row, _ = client.batch(
        parse, Bind("", "", result_formats=(1, 0, 0, 0)), Describe("P", ""), Execute()
    )
    assert [field.format for field in description.fields] == [1, 0, 0, 0]
    assert row == DataRow((pack("!q", 1), b"", b"0.5", b"t"))


@python_only("reads the in-process log")
def test_catalog_queries_beyond_the_engine(loaded, caplog):
    """Both protocols answer a known query and an unknown one, even if they do not tokenize."""
    known = (
        "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n\n"
        "LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0"
        " AND d.classoid='pg_namespace'::regclass\n ORDER BY nspname"
    )
    unknown = "SELECT 'a'::regclass FROM pg_catalog.pg_index"

    assert loaded.query(known)[-1] == CommandComplete("SELECT 3")
    assert loaded.run(known)[-1] == CommandComplete("SELECT 3")
    assert loaded.query(unknown)[-1] == CommandComplete("SELECT 0")
    assert loaded.run(unknown)[-1] == CommandComplete("SELECT 0")
    assert caplog.text.count("No answer for a catalog query") == 2


def test_null_is_sent_as_null_in_both_formats(connect):
    client = connect()
    client.query(CREATE)
    sql = "SELECT relacl FROM pg_class"
    assert DataRow((None,)) in client.query(sql)
    binary = client.batch(Parse("", sql), Bind("", "", result_formats=(1,)), Execute())
    assert DataRow((None,)) in binary


@needs_compat
def test_catalog_rules_use_the_names_of_the_connection(connect):
    """DBeaver looks for the database it connected to, whatever its name."""
    client = connect()  # as user "ada" to database "db"
    databases = client.run(
        "SELECT db.oid,db.datname FROM pg_catalog.pg_database db WHERE datname=$1", b"db"
    )
    assert databases[-1] == CommandComplete("SELECT 0")  # not DBeaver's text, so no Rule
    databases = client.run(
        "SELECT db.oid,db.* FROM pg_catalog.pg_database db WHERE datname=$1", b"db"
    )
    assert databases[-1] == CommandComplete("SELECT 1")

    roles = client.query(
        "SELECT a.oid,a.*,pd.description FROM pg_catalog.pg_roles a left join"
        " pg_catalog.pg_shdescription pd on a.oid = pd.objoid ORDER BY a.rolname"
    )
    assert roles[1].values[2] == b"ada"


@needs_compat
def test_bad_parameters_of_catalog_queries_are_the_clients_error(loaded):
    parse = Parse("", "SELECT a FROM pg_enum WHERE x = $5000000000")
    assert only_error(loaded.batch(parse)).sqlstate == "42601"

    settings = "select * from pg_catalog.pg_settings where name=$1"
    assert loaded.run(settings, b"1", types=(INT8_OID,))[-1].sqlstate == "22000"


@python_only("reads the in-process log")
def test_debug_log_has_every_run_of_a_statement(loaded, caplog):
    caplog.set_level("DEBUG", "pipedb.pg")
    sql = "SELECT a FROM t"
    loaded.query(sql)
    loaded.batch(Parse("s", sql))
    loaded.batch(Bind("", "s"), Execute("", 1), Execute())  # one run, read in two batches
    loaded.batch(Bind("", "s"), Execute())
    assert [record.getMessage() for record in caplog.records] == [
        f"Query: {sql}",
        f"Parse: {sql}",
        f"Execute: {sql}",
        f"Execute: {sql}",
    ]
