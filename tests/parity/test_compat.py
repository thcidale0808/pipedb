"""Replay the psql and DBeaver queries against both Servers and compare the bytes.

The comparison is skipped until the Rust binary is built and can serve.
"""

import json
import re
import shutil
import socket
import subprocess
import sys
import time
from contextlib import contextmanager

import pytest

import pipedb
from pipedb.pg.messages import (
    INT8_OID,
    TEXT_OID,
    Bind,
    Describe,
    Execute,
    Parse,
    Query,
    StartupMessage,
    Sync,
    decode_backend,
)

from . import compat_cases

STARTUP = StartupMessage((("user", "ada"), ("database", "pipedb")))
UNKNOWN = "SELECT * FROM pg_catalog.pg_enum"


def test_cases_of_the_rust_tests_are_current():
    saved = json.loads(compat_cases.PATH.read_text(encoding="utf-8"))
    assert saved == compat_cases.build(), "run python -m tests.parity.compat_cases"


class Server:
    """A ``serve`` process and one connection to it."""

    def __init__(self, process, port, log):
        self.process = process
        self.log = log
        self.socket = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.send(STARTUP)

    def send(self, *messages):
        """Send messages, and return the bytes of each reply up to ReadyForQuery."""
        self.socket.sendall(b"".join(message.encode() for message in messages))
        replies = []
        while not replies or replies[-1][:1] != b"Z":
            header = self.read(5)
            replies.append(header + self.read(int.from_bytes(header[1:], "big") - 4))
        return replies

    def read(self, length):
        data = b""
        while len(data) < length:
            chunk = self.socket.recv(length - len(data))
            assert chunk, f"connection closed: {self.log.read_text()}"
            data += chunk
        return data


@contextmanager
def serving(command, data_dir, *flags):
    log = data_dir.with_suffix(".log")
    with log.open("w") as stderr:
        process = subprocess.Popen(
            [*command, "serve", str(data_dir), "--port", "0", *flags],
            stdout=subprocess.PIPE,
            stderr=stderr,
            text=True,
        )
    try:
        line = process.stdout.readline()
        if not line:
            process.wait(10)
            pytest.fail(f"serve did not start: {log.read_text()}")
        server = Server(process, int(line.split(":")[-1].split()[0]), log)
        with server.socket:
            yield server
    finally:
        process.kill()
        process.wait()


@pytest.fixture(scope="module", params=[False, True], ids=["bare", "log-queries"])
def servers(request, rust_binary, tmp_path_factory):
    """Yield the Python and the Rust Server, each over its own copy of one data directory."""
    flags = ["--log-queries"] if request.param else []
    root = tmp_path_factory.mktemp("compat")
    with pipedb.open(root / "python") as db:
        db.create_table("events", [("ts", "int"), ("score", "float")], ["ts"])
        db.create_table("users", [("email", "str")], ["email"])
        db.create_table("Events", [("ts", "int")], ["ts"])
        db.insert_from_statement("events", ["ts", "score"], [(n, n / 2) for n in range(5)])
        db.insert_from_statement("users", ["email"], [("u.x",), ("  x",)])
    shutil.copytree(root / "python", root / "rust")
    with (
        serving([sys.executable, "-m", "pipedb"], root / "python", *flags) as python,
        serving([str(rust_binary)], root / "rust", *flags) as rust,
    ):
        python.logs_time = rust.logs_time = request.param
        yield python, rust


def comparable(reply):
    """For an invalid ``\\d`` pattern, leave out what the regex library said about it."""
    if reply[:1] != b"E":
        return reply
    message, _ = decode_backend(bytearray(reply))
    return tuple((name, value.split(" is not valid: ")[0]) for name, value in message.fields)


def requests(sql, params):
    """Return the ways a client can send a query."""
    types = tuple(INT8_OID if isinstance(value, int) else TEXT_OID for value in params)
    values = tuple(str(value).encode() for value in params)
    yield (
        Parse("", sql, types),
        Describe("S", ""),
        Bind("", "", values),
        Describe("P", ""),
        Execute(),
        Sync(),
    )
    if not params:
        yield (Query(sql),)


def test_every_query_gets_the_same_bytes(servers):
    python, rust = servers
    for sql, params in compat_cases.queries():
        for request in requests(sql, params):
            expected = [comparable(reply) for reply in python.send(*request)]
            assert [comparable(reply) for reply in rust.send(*request)] == expected, sql


TIME = re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3} ")


def test_unknown_catalog_query_is_logged_the_same(servers):
    sql = f"{UNKNOWN} WHERE oid = 1"
    warnings = []
    for server in servers:
        before = len(server.log.read_text())
        replies = server.send(Query(sql))
        assert not [reply for reply in replies if reply[:1] in (b"D", b"E")]
        for _ in range(100):
            logged = server.log.read_text()[before:]
            if sql in logged:
                break
            time.sleep(0.01)
        lines = [line for line in logged.splitlines() if sql in line and "No answer" in line]
        assert len(lines) == 1, logged
        # The time is there with --log-queries, and only then.
        assert bool(TIME.match(lines[0])) == server.logs_time, lines[0]
        warnings.append(TIME.sub("", lines[0], count=1))
    assert warnings[0] == warnings[1]
