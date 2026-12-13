import os
import signal
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from struct import pack

import pytest

import pipedb
from pipedb import errors
from pipedb.errors import PipeDBError
from pipedb.pg import server as server_module
from pipedb.pg.messages import (
    BOOL_OID,
    FLOAT8_OID,
    INT8_OID,
    MAX_LARGE_MESSAGE_LENGTH,
    TEXT_OID,
    AuthenticationOk,
    CancelRequest,
    CommandComplete,
    DataRow,
    EmptyQueryResponse,
    ErrorResponse,
    Flush,
    GSSENCRequest,
    NegotiateProtocolVersion,
    ParameterStatus,
    Parse,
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
        while (message := self.receive()) != ReadyForQuery("I"):
            assert message is not None, f"connection closed after {messages}"
            messages.append(message)
        return messages

    def start(self, message=STARTUP):
        self.send(message)
        return self.until_ready()

    def query(self, sql):
        self.send(Query(sql))
        return self.until_ready()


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


@pytest.fixture
def server(db):
    with running(Server(db, port=0)) as server:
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


def test_result_larger_than_the_send_buffer(connect, db):
    client = connect()
    client.query(CREATE)
    db.insert_from_statement("t", "abcd", [(n, "x" * 100, 0.5, True) for n in range(5000)])

    _, *rows, complete = client.query("SELECT a FROM t")
    assert [int(row.values[0]) for row in rows] == list(range(5000))
    assert complete == CommandComplete("SELECT 5000")

    assert len(client.query("SELECT * FROM t")) == 5002


@pytest.mark.parametrize("sql", ["", " ", ";", "-- comment", "/* a */ ;"])
def test_empty_query(connect, sql):
    assert connect().query(sql) == [EmptyQueryResponse()]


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


def test_error_while_reading_rows_follows_the_rows_already_sent(connect, db, data_dir):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    for path in data_dir.rglob("b.col"):
        path.write_bytes(b"")

    messages = client.query("SELECT b FROM t")

    assert isinstance(messages[0], RowDescription)
    assert only_error(messages[1:]).sqlstate == "XX001"
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]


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


def test_extended_protocol_is_refused_until_sync(connect):
    client = connect()
    client.send(Parse("", "SELECT"), Flush(), Query("COMMIT"), Sync())
    assert only_error(client.until_ready()).sqlstate == "0A000"
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]


def test_malformed_query_keeps_the_connection_usable(connect):
    client = connect()
    client.socket.sendall(b"Q" + pack("!i", 6) + b"\xff\0")
    assert only_error(client.until_ready()).sqlstate == "08P01"
    assert client.query("COMMIT") == [CommandComplete("COMMIT")]


def test_broken_framing_is_fatal(connect):
    client = connect()
    client.socket.sendall(b"!")
    assert_fatal(client, "08P01")


def test_terminate_and_disconnects_leave_the_server_running(connect, capfd):
    polite = connect()
    polite.send(Terminate())
    assert polite.receive() is None
    connect(start=False).socket.close()
    abrupt = connect()
    abrupt.socket.sendall(b"Q\0")
    abrupt.socket.close()

    assert connect().query("COMMIT") == [CommandComplete("COMMIT")]
    assert capfd.readouterr().err == ""


def test_client_that_resets_the_connection_at_once_is_ignored(connect, server, capfd):
    for _ in range(50):
        client = socket.create_connection(server.server_address)
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, pack("ii", 1, 0))
        client.close()

    assert connect().query("COMMIT") == [CommandComplete("COMMIT")]
    assert capfd.readouterr().err == ""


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


def test_closing_the_server_lets_a_statement_finish_but_starts_no_other(db, monkeypatch):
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
        client.send(Query(INSERT), Query(INSERT))
        assert entered.wait(10)
        # Let the INSERT go on only once the Server is closing.
        threading.Thread(target=lambda: (wait_until(lambda: server.closing), release.set())).start()

    assert client.until_ready() == [CommandComplete("INSERT 0 2")]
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


def test_serve_command(data_dir):
    command = [sys.executable, "-m", "pipedb", "serve", str(data_dir), "--port", "0"]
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


@pytest.mark.parametrize("arguments", [[], ["serve"], ["serve", "d", "--port", "70000"]])
def test_bad_command_line(arguments):
    result = subprocess.run(
        [sys.executable, "-m", "pipedb", *arguments], capture_output=True, text=True, check=False
    )
    assert result.returncode == 2
    assert "usage:" in result.stderr
