"""The same exchanges with the Python and Rust servers must give the same bytes.

Only per-run values are masked: the data directory, ports, log times and, in EXPLAIN ANALYZE,
times and compressed sizes. Everything that needs a query is skipped until the Rust storage and
SQL layers are ported.
"""

import json
import random
import re
import socket
import struct
import subprocess
import sys
import time
from contextlib import contextmanager

import pytest

from pipedb.pg.messages import (
    BOOL_OID,
    FLOAT8_OID,
    INT8_OID,
    TEXT_OID,
    Bind,
    CancelRequest,
    Close,
    DataRow,
    Describe,
    ErrorResponse,
    Execute,
    Flush,
    GSSENCRequest,
    Parse,
    Query,
    SSLRequest,
    StartupMessage,
    Sync,
    Terminate,
    decode_backend,
)
from tests.test_pg_server import (
    COMMANDS,
    CREATE,
    IMPLEMENTATIONS,
    INSERT,
    STARTUP,
    Client,
    ServerProcess,
    skip_unless_rust_can_serve,
    skip_unless_rust_has_compat,
)

TABLE = "SELECT * FROM t"

# The Python Server, but slow to get back from starting a connection's thread, as a busy machine
# can be.
SLOW_THREAD_START = """
import threading, time
from pipedb.__main__ import main
start = threading.Thread.start
threading.Thread.start = lambda thread: (start(thread), time.sleep(0.5))
main()
"""


@pytest.fixture
def engine(rust_binary):
    """Skip unless the Rust server can answer queries."""
    skip_unless_rust_can_serve()


class Recorder(Client):
    """A Client that keeps the bytes of every reply."""

    def __init__(self, port):
        super().__init__(port)
        self.frames = []

    def receive(self):
        while (decoded := decode_backend(self.buffer)) is None:
            chunk = self.socket.recv(65536)
            if not chunk:
                assert not self.buffer
                self.frames.append(b"closed")
                return None
            self.buffer += chunk
        message, consumed = decoded
        self.frames.append(bytes(self.buffer[:consumed]))
        del self.buffer[:consumed]
        return message

    def refused(self, request):
        """Send an encryption request and record the one-byte answer."""
        self.send(request)
        self.frames.append(self.socket.recv(1))

    def drain(self):
        """Read until the server closes the connection."""
        while self.receive() is not None:
            pass


@contextmanager
def clients(port):
    opened = []

    def connect(start=True, startup=STARTUP):
        client = Recorder(port)
        opened.append(client)
        if start:
            client.start(startup)
        return client

    try:
        yield connect
    finally:
        for client in opened:
            client.socket.close()


def mask(text, data_dir):
    text = text.replace(str(data_dir), "<data>")
    text = re.sub(r"\d+\.\d+ ms", "<time> ms", text)
    return re.sub(r"bytes_read=\d+", "bytes_read=<size>", text)


def masked(frame, data_dir):
    """Return a reply's bytes with its per-run values replaced."""
    if frame[:1] not in (b"D", b"E") or len(frame) < 5:
        return frame
    message, _ = decode_backend(frame)
    assert message.encode() == frame
    if isinstance(message, ErrorResponse):
        return ErrorResponse(tuple((c, mask(v, data_dir)) for c, v in message.fields)).encode()
    values = []
    for value in message.values:
        text = None if value is None else value.decode("utf-8", "surrogateescape")
        values.append(
            None if text is None else mask(text, data_dir).encode(errors="surrogateescape")
        )
    return DataRow(tuple(values)).encode()


def transcript(implementation, data_dir, exchange):
    with ServerProcess(implementation, data_dir) as server:
        with clients(server.server_address[1]) as connect:
            opened = []

            def recorded(*args, **options):
                opened.append(connect(*args, **options))
                return opened[-1]

            exchange(recorded, data_dir)
            return [masked(frame, data_dir) for client in opened for frame in client.frames]


def startup(connect, _):
    connect()
    connect(startup=StartupMessage((("user", "ann"),)))
    connect(startup=StartupMessage(()))
    connect(startup=StartupMessage((("user", "a"), ("_pq_.x", "1")), minor_version=2))
    connect(startup=StartupMessage((("user", "a"), ("client_encoding", "SQL_ASCII"))))
    encrypted = connect(start=False)
    encrypted.refused(GSSENCRequest())
    encrypted.refused(SSLRequest())
    encrypted.start()
    for message in (
        StartupMessage((("client_encoding", "LATIN1"),)),
        StartupMessage((("client_encoding", "it's\n"),)),
        CancelRequest(1, 2),
    ):
        client = connect(start=False)
        client.send(message)
        client.drain()
    for raw in (b"\0\0\0\x08\0\x02\0\0", b"GET / HTTP/1.1\r\n", b"\0\0\0\x09\0\x03\0\0x"):
        client = connect(start=False)
        client.socket.sendall(raw)
        client.drain()


def simple_queries(connect, _):
    client = connect()
    for sql in (
        CREATE,
        INSERT,
        TABLE,
        "SELECT b FROM t WHERE a = 99",
        "",
        "  ;; -- nothing",
        "BEGIN; SELECT a FROM t; COMMIT; ROLLBACK",
        "SHOW server_version",
        "SHOW session_authorization",
        "SHOW datestyle",
        "SELECT current_database(), current_user, version()",
        "SELECT oid, relname FROM pg_catalog.pg_class",
        "SELECT table_catalog, table_name FROM information_schema.tables",
        "SELECT column_name, numeric_precision FROM information_schema.columns",
        "EXPLAIN SELECT a FROM t WHERE a > 0",
        "EXPLAIN ANALYZE SELECT a, b FROM t",
        "SET client_encoding TO 'utf-8'",
        "SET client_encoding = DEFAULT",
        "DEALLOCATE ALL",
    ):
        client.query(sql)


def errors(connect, _):
    client = connect()
    client.query(CREATE)
    for bad in (
        "SELECT * FORM t",
        "{",
        "~",
        "SELECT 'open",
        "/* open",
        'SELECT "" FROM t',
        "SELECT é FROM t",
        "DELETE FROM t",
        "SHOW x",
        "SELECT a FROM missing",
        "SELECT z FROM t",
        "SELECT a FROM t WHERE a = 'x'",
        "SELECT a FROM t WHERE a = $1",
        "SELECT a FROM t LIMIT 99999999999999999999",
        CREATE,
        "INSERT INTO t (a, b, c, d) VALUES (9223372036854775808, 'it''s', 1, TRUE)",
        "INSERT INTO t (a) VALUES (1)",
        "SET client_encoding TO 'LATIN1'",
        "DEALLOCATE nothing",
    ):
        client.query(bad)
        client.query(f"SELECT a FROM t; /* é */ {bad}; SELECT b FROM t")
        client.batch(Parse("", bad), Describe("S"))


def extended_protocol(connect, _):
    client = connect()
    client.query(CREATE)
    client.run("INSERT INTO t (a, b, c, d) VALUES ($1, $2, $3, $4)", b"1", b"x", b"2.5", b"t")
    client.run("INSERT INTO t (a, b, c, d) VALUES (?, ?, ?, ?)", b"2", b"y", b"-0.0", b"f")
    select = "SELECT d, a FROM t WHERE b = $1 AND $3 AND c < $2 LIMIT $4"
    client.batch(Parse("s", select), Describe("S", "s"))
    client.batch(Bind("p", "s", (b"x", b"9", b"on", b"1")), Describe("P", "p"), Execute("p"))
    client.batch(Parse("s", "BEGIN"))
    client.batch(Close("S", "s"), Close("P", "none"), Bind("", "s"))
    client.batch(Describe("P", "it's"))
    client.batch(Execute("é"))
    client.batch(Parse("", "SELECT a FROM t"), Bind("", ""), *[Execute("", 1)] * 4, Execute(""))
    client.run("BEGIN")
    client.batch(Parse("a", "SELECT a FROM t"), Bind("p", "a"), Execute("p", 1))
    client.batch(Execute("p", 1))
    client.batch(Bind("p", "a"))
    client.run("COMMIT")
    client.batch(Parse("", "SHOW TimeZone"), Bind("", ""), Execute(), Execute())
    client.batch(Parse("", "BEGIN"), Bind("", ""), Execute(), Execute())
    client.run("ROLLBACK")
    client.batch(Parse("", " ; "), Describe("S"), Bind("", ""), Describe("P"), Execute())
    for sql in ("DEALLOCATE a", "DEALLOCATE a", "DEALLOCATE ALL"):
        client.run(sql)
    client.run("SET client_encoding TO 'LATIN1'")
    client.send(Parse("", "SELECT a FROM t"), Flush())
    client.receive()
    client.batch()
    client.send(Execute("missing"), Query("SELECT a FROM t"), Sync(), Terminate())
    client.drain()


def parameters(connect, _):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    texts = (
        *(b"", b" 2 ", b"+002", b"-7", b"1_0", b"2.0", b"1e3", b".5", b"nan", b"-Infinity"),
        *(b"1e400", b"9223372036854775808", b"9007199254740993", b"5.00", b"sNaN", b"x"),
        *(b"t", b" YES ", b"of", b"o", "é".encode(), "\u0661".encode(), b"a\0b", b"\xff"),
        *(b"\xe2\x82", b"\x1c1", b"4294967295", b"32768"),
    )
    columns = {20: "a", 21: "a", 23: "a", 26: "a", 1700: "a", 701: "c", 700: "c"}
    columns |= {16: "d", 25: "b", 19: "b", 1043: "b", 0: "a", 705: "c"}
    for oid, column in columns.items():
        sql = f"SELECT a FROM t WHERE {column} = $1"
        for data in texts:
            client.batch(Parse("", sql, (oid,)), Bind("", "", (data,)), Execute())
        for data in (bytes(1), bytes(2), bytes(4), bytes(8), b"\x3f\x80\0\0", "é".encode()):
            client.batch(Parse("", sql, (oid,)), Bind("", "", (data,), (1,)), Execute())
    client.batch(Parse("", "SELECT a FROM t WHERE a = $1", (1082,)))
    client.batch(Parse("", "SELECT a FROM t WHERE a = $1"), Bind("", "", (None,)))
    client.batch(Parse("", "SELECT a FROM t"), Bind("", "", (b"1",)))
    client.batch(Parse("", "SELECT a FROM t"), Bind("", "", result_formats=(0, 0)))
    for oid in (FLOAT8_OID, 1700):
        for data in (b"5", b"5.5"):
            insert = "INSERT INTO t (a, b, c, d) VALUES ($1, 'x', 1, TRUE)"
            client.batch(Parse("", insert, (oid,)), Bind("", "", (data,)), Execute())
    client.query(TABLE)


def values(connect, _):
    """Floats of every size, sent as binary and read back in both formats."""
    client = connect()
    client.query(CREATE)
    generator = random.Random(0)
    floats = [struct.unpack("!d", generator.randbytes(8))[0] for _ in range(2000)]
    floats += [0.0, -0.0, 1e15, 1e16, 1e-4, 1e-5, 2.0**-25, 5e-324, 1000000000000000.25]
    floats = [value for value in floats if value == value and abs(value) != float("inf")]
    params, rows = [], []
    for number, value in enumerate(floats):
        rows.append(f"(${4 * number + 1}, ${4 * number + 2}, ${4 * number + 3}, ${4 * number + 4})")
        params += [struct.pack("!q", number), "é\t'\\".encode(), struct.pack("!d", value), b"\1"]
    insert = f"INSERT INTO t (a, b, c, d) VALUES {', '.join(rows)}"
    client.batch(Parse("", insert), Bind("", "", tuple(params), (1,)), Execute())
    client.query(TABLE)
    bind = Bind("", "", result_formats=(1,))
    client.batch(Parse("", TABLE), bind, Describe("P"), Execute())
    bind = Bind("", "", result_formats=(1, 0, 1, 0))
    client.batch(Parse("", TABLE), bind, Describe("P"), Execute("", 3))


def catalog_values(connect, _):
    """NULLs and the types only the catalog has."""
    client = connect()
    client.query(CREATE)
    for sql in ("SELECT relacl, oid FROM pg_class", "SELECT * FROM pg_type"):
        client.query(sql)
        client.batch(Parse("", sql), Bind("", "", result_formats=(1,)), Describe("P"), Execute())
    sql = "SELECT attname FROM pg_attribute WHERE attrelid = $1 AND attname = $2"
    client.run(sql, b"16384", b"c", types=(26, 19))
    for sql, types in (
        ("SELECT a FROM pg_enum WHERE x = $5000000000", ()),
        ("select * from pg_catalog.pg_settings where name=$1", (INT8_OID,)),
        ("SELECT current_user", (BOOL_OID, TEXT_OID)),
    ):
        client.batch(Parse("", sql, types), Describe("S"))


def huge_float_parameters(connect, _):
    """Python turns a whole float beyond int64 into an int where the SQL needs one."""
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    insert = "INSERT INTO t (a, b, c, d) VALUES ($1, 'x', 1, TRUE)"
    for number in (1e30, -1e30, 1e300):
        for sql in ("SELECT a FROM t LIMIT $1", "SELECT a FROM t WHERE a < $1", insert):
            client.run(sql, repr(number).encode(), types=(FLOAT8_OID,))
            binary = Bind("", "", (struct.pack("!d", number),), (1,))
            client.batch(Parse("", sql, (FLOAT8_OID,)), binary, Execute())
    client.query(TABLE)


def malformed_messages(connect, _):
    client = connect()
    for raw in (
        b"Q\0\0\0\x06\xff\0",
        b"Q\0\0\0\x08abcd",
        b"D\0\0\0\x06X\0",
        b"D\0\0\0\x07\xe9a\0",
        b"B\0\0\0\x0e\0\0\0\x01\0\x02\0\0\0\0",
        b"S\0\0\0\x05x",
        b"X\0\0\0\x05x",
    ):
        client.socket.sendall(raw)
        if raw[:1] in b"QS":
            client.until_ready()
        elif raw[:1] != b"X":
            client.receive()
            client.batch()
    client.drain()
    for raw in (b"!", b"\0", b"Q\0\0\0\x03", b"S\0\0\x27\x11", b"Q\x04\0\0\x01"):
        client = connect()
        client.socket.sendall(raw)
        client.drain()


def corrupt_data(connect, data_dir):
    client = connect()
    client.query(CREATE)
    client.query(INSERT)
    for path in data_dir.rglob("b.col"):
        path.write_bytes(b"")
    client.query("SELECT b FROM t")
    client.run("SELECT b FROM t")
    client.query("COMMIT")


@pytest.mark.parametrize(
    "exchange",
    [
        startup,
        simple_queries,
        errors,
        extended_protocol,
        parameters,
        values,
        catalog_values,
        malformed_messages,
        huge_float_parameters,
        corrupt_data,
    ],
)
def test_same_replies(engine, tmp_path, exchange):
    if exchange is catalog_values:
        skip_unless_rust_has_compat()
    python, rust = (transcript(name, tmp_path / name, exchange) for name in IMPLEMENTATIONS)
    assert rust == python


def test_same_answer_beyond_the_engine(engine, tmp_path):
    skip_unless_rust_has_compat()

    def exchange(connect, _):
        client = connect()
        sql = "SELECT 'a'::regclass FROM pg_catalog.pg_index"
        client.query(sql)
        client.run(sql)

    python, rust = (transcript(name, tmp_path / name, exchange) for name in IMPLEMENTATIONS)
    assert rust == python


def test_same_connection_limit(engine, tmp_path):
    def exchange(connect, _):
        for _number in range(100):
            connect()
        refused = connect(start=False)
        refused.send(STARTUP)
        refused.drain()
        refused.socket.close()
        time.sleep(0.5)  # until the server has forgotten that connection
        for _number in range(20):
            connect(start=False).refused(SSLRequest())
        connect(start=False).drain()  # past the connections that may still be starting

    python, rust = (transcript(name, tmp_path / name, exchange) for name in IMPLEMENTATIONS)
    assert rust == python


@pytest.mark.parametrize("slow_thread_start", [False, True])
def test_same_shutdown(engine, tmp_path, monkeypatch, slow_thread_start):
    if slow_thread_start:
        monkeypatch.setitem(COMMANDS, "python", [sys.executable, "-c", SLOW_THREAD_START])

    def shut_down(implementation):
        with ServerProcess(implementation, tmp_path / implementation) as server:
            with clients(server.server_address[1]) as connect:
                started, silent = connect(), connect(start=False)
                silent.refused(SSLRequest())  # so that it is surely accepted
                # Python closes a connection outright if Ctrl-C arrives while its thread is still
                # being started. Connections are accepted in turn, so an answer to a later one
                # shows that `silent` is past that.
                connect(start=False).refused(SSLRequest())
                status = server.interrupt()
                started.drain()
                silent.drain()
                return status, server.errors(), started.frames, silent.frames

    python, rust = map(shut_down, IMPLEMENTATIONS)
    assert rust == python


@pytest.mark.parametrize("slow_thread_start", [False, True])
def test_same_log(engine, tmp_path, monkeypatch, slow_thread_start):
    if slow_thread_start:
        monkeypatch.setitem(COMMANDS, "python", [sys.executable, "-c", SLOW_THREAD_START])

    def log(implementation):
        data_dir = tmp_path / implementation
        with ServerProcess(implementation, data_dir, "--log-queries") as server:
            with clients(server.server_address[1]) as connect:
                client = connect()
                client.query(CREATE)
                client.run("SELECT a FROM t")
                client.send(Terminate())
                client.drain()
                connect().socket.close()
                deadline = time.monotonic() + 10
                while "disconnected" not in server.errors():
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
                connect().query("COMMIT")  # still connected when the server stops
                # Its thread can answer before Python is done starting it, and Ctrl-C in between
                # logs one more disconnection. A later connection is accepted only after that, and
                # a cancel request leaves no line in the log.
                probe = connect(start=False)
                probe.send(CancelRequest(1, 2))
                probe.drain()
                server.interrupt()
            text = re.sub(r"(?m)^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} ", "<time> ", server.errors())
        return re.sub(r"\('127\.0\.0\.1', \d+\)", "<client>", text).splitlines()

    python, rust = map(log, IMPLEMENTATIONS)
    assert rust == python


def test_same_serve_failures(engine, tmp_path):
    def failures(implementation):
        data_dir = tmp_path / implementation

        def serve(directory, port):
            command = [*COMMANDS[implementation], "serve", str(directory), "--port", str(port)]
            result = subprocess.run(command, capture_output=True, text=True, check=False)
            message = result.stderr.replace(str(data_dir), "<data>").replace(str(port), "<port>")
            return result.returncode, result.stdout, message

        with socket.create_server(("127.0.0.1", 0)) as taken:
            in_use = serve(data_dir, taken.getsockname()[1])
        with ServerProcess(implementation, data_dir) as server:
            banner = server.banner.replace(str(data_dir), "<data>")
            banner = re.sub(r":\d+ ", ":<port> ", banner)
            locked = serve(data_dir, 0)
        return banner, in_use, locked

    python, rust = map(failures, IMPLEMENTATIONS)
    assert rust == python


def test_same_demo(engine):
    def demo(implementation):
        result = subprocess.run(
            [*COMMANDS[implementation], "demo"], capture_output=True, text=True, check=True
        )
        lines = []
        for line in result.stdout.splitlines():
            if line.startswith("{"):
                entry = json.loads(line)  # the two write JSON differently
                if "path" in entry.get("source", {}):
                    entry["source"]["path"] = entry["source"]["path"].rsplit("/", 1)[-1]
                lines.append(entry)
            else:
                lines.append(line)
        return lines, result.stderr

    python, rust = map(demo, IMPLEMENTATIONS)
    assert rust == python


@pytest.mark.parametrize(
    "arguments",
    [
        "",
        "-h",
        "--he",
        "bogus",
        "--zz demo",
        "serve",
        "serve -h",
        "demo --help",
        "demo x",
        "serve --zz",
        "serve d e -x",
        "serve d --port",
        "serve d --port --log-queries",
        "serve d --port x",
        "serve d --port 1__0",
        "serve d --port -1",
        "serve d --port=70000",
        "serve d --p 70000",
        "serve d --log-queries=1",
        "serve d --help=1",
        "serve -- d e",
    ],
)
def test_same_command_line(rust_binary, arguments):
    def run(implementation):
        command = [*COMMANDS[implementation], *arguments.split()]
        result = subprocess.run(command, capture_output=True, text=True, check=False, timeout=20)
        # The Rust program is named differently; argparse also wraps its usage to fit.
        output = (result.stdout + "\0" + result.stderr).replace("python -m pipedb", "pipedb")
        # Whether argparse quotes the choices changes between Python patch releases.
        output = output.replace("'serve', 'demo'", "serve, demo")
        return result.returncode, " ".join(output.split())

    python, rust = map(run, IMPLEMENTATIONS)
    assert rust == python
