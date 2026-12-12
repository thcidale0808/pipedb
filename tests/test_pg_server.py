import os
import signal
import socket
import subprocess
import sys
import threading
from struct import pack

import pytest

import pipedb
from pipedb import errors
from pipedb.errors import PipeDBError
from pipedb.pg.messages import (
    BOOL_OID,
    FLOAT8_OID,
    INT8_OID,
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


@pytest.fixture
def server(db):
    with Server(db, port=0) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        yield server
        server.shutdown()
        thread.join()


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

    error = client.receive()

    assert (error.sqlstate, dict(error.fields)["S"]) == ("08P01", "FATAL")
    assert client.receive() is None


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


def test_closing_the_database_stops_queries(connect, db):
    client = connect()
    client.query(CREATE)
    db.close()
    assert only_error(client.query("SELECT a FROM t")).sqlstate == "57P01"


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


def test_unexpected_exception_is_logged_and_hidden(connect, db, monkeypatch, caplog):
    def fail(sql):
        raise OSError("secret detail")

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
    error = client.receive()
    assert (error.sqlstate, dict(error.fields)["S"]) == ("08P01", "FATAL")
    assert client.receive() is None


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
