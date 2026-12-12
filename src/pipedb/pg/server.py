"""Serve a Database to Postgres clients over TCP.

Each connection runs in its own thread, and all of them share one ``Database``, whose operation
lock serialises writes. Only the simple query protocol is supported: one ``Query`` message holds
one SQL statement, and its rows go back in text format.

There is no authentication, so the Server listens only on ``127.0.0.1``.
"""

from __future__ import annotations

import logging
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer

from pipedb.core.interface import Database
from pipedb.errors import PipeDBError
from pipedb.pg.messages import (
    PROTOCOL_VERSION,
    AuthenticationOk,
    CancelRequest,
    CommandComplete,
    DataRow,
    EmptyQueryResponse,
    ErrorResponse,
    FieldDescription,
    Flush,
    GSSENCRequest,
    NegotiateProtocolVersion,
    ParameterStatus,
    ProtocolError,
    Query,
    ReadyForQuery,
    RowDescription,
    SSLRequest,
    StartupMessage,
    Sync,
    Terminate,
    decode_frontend,
    decode_startup,
)
from pipedb.sql.lexer import TokenKind, tokenize

HOST = "127.0.0.1"
DEFAULT_PORT = 5432

# Clients read the leading number to decide which Postgres features they can use.
SERVER_VERSION = "16.0 (pipedb)"

PARAMETERS = (
    ("server_version", SERVER_VERSION),
    ("server_encoding", "UTF8"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("TimeZone", "UTC"),
    ("integer_datetimes", "on"),
    ("standard_conforming_strings", "on"),
)

# pipedb codes to Postgres SQLSTATEs. SCHEMA_INVALID and VALUE_INVALID each cover several
# Postgres errors, so they map to the general code of the matching class.
SQLSTATES = {
    "PIPEDB_ERROR": "XX000",  # internal_error
    "LOCKED": "57P01",  # admin_shutdown: a running Server only sees this once its Database closes
    "TABLE_EXISTS": "42P07",  # duplicate_table
    "TABLE_NOT_FOUND": "42P01",  # undefined_table
    "SCHEMA_INVALID": "42000",  # syntax_error_or_access_rule_violation
    "VALUE_INVALID": "22000",  # data_exception
    "DATA_CORRUPT": "XX001",  # data_corrupted
    "PART_WRITE_FAILED": "58030",  # io_error
    "SQL_SYNTAX": "42601",  # syntax_error
    "SQL_UNSUPPORTED": "0A000",  # feature_not_supported
    "PROTOCOL_VIOLATION": "08P01",  # protocol_violation
}
INTERNAL_ERROR = "XX000"
FEATURE_NOT_SUPPORTED = "0A000"
UNDEFINED_PARAMETER = "42P02"

_BUFFER_SIZE = 64 * 1024

_log = logging.getLogger(__name__)


class Server(ThreadingTCPServer):
    """A Postgres-compatible server for an open Database, which the caller must close.

    ``port`` 0 picks a free port; ``server_address`` has the one in use.
    """

    allow_reuse_address = True
    daemon_threads = True  # an idle client must not keep the process alive

    def __init__(self, db: Database, port: int = DEFAULT_PORT) -> None:
        self.db = db
        super().__init__((HOST, port), _Connection)


class _Connection(BaseRequestHandler):
    """One client connection, from its startup message until either side closes it."""

    server: Server
    request: socket.socket

    def setup(self) -> None:
        self._received = bytearray()
        self._unsent = bytearray()

    def handle(self) -> None:
        try:
            self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self._start():
                self._serve()
        except ConnectionError:
            _log.debug("Client %s disconnected", self.client_address)

    def _start(self) -> bool:
        """Run the startup phase; return False if the connection must close."""
        while True:
            try:
                message = self._read(decode_startup)
            except ProtocolError as error:
                self._send_fatal(error)
                return False
            match message:
                case SSLRequest() | GSSENCRequest():
                    self.request.sendall(b"N")
                case CancelRequest():
                    # No BackendKeyData is sent, so there is nothing a client could cancel.
                    return False
                case StartupMessage():
                    break

        options = tuple(name for name, _ in message.parameters if name.startswith("_pq_."))
        if message.minor_version > 0 or options:
            self._send(NegotiateProtocolVersion(PROTOCOL_VERSION, options))
        self._send(AuthenticationOk())
        for name, value in PARAMETERS:
            self._send(ParameterStatus(name, value))
        self._send_ready()
        return True

    def _serve(self) -> None:
        """Answer messages until the client terminates or breaks the message framing."""
        skipping = False  # after an error in the extended protocol, until the next Sync
        while True:
            error = message = None
            try:
                message = self._read(decode_frontend)
                message_type = message.TYPE
            except ProtocolError as exc:
                if exc.consumed is None:
                    self._send_fatal(exc)
                    return
                error = exc
                message_type = bytes(self._received[:1])
                del self._received[: exc.consumed]

            if message_type == Terminate.TYPE:
                return
            if skipping and message_type != Sync.TYPE:
                continue
            skipping = False

            if error is not None:
                self._send_error(error)
            elif isinstance(message, Query):
                self._run_query(message.sql)
            elif isinstance(message, Flush):
                continue  # every reply has already been flushed
            elif not isinstance(message, Sync):
                self._send(
                    ErrorResponse.of(
                        FEATURE_NOT_SUPPORTED, "The extended query protocol is not supported"
                    )
                )

            if message_type in (Query.TYPE, Sync.TYPE):
                self._send_ready()
            else:
                skipping = True
                self._flush()

    def _run_query(self, sql: str) -> None:
        """Run one statement and send its rows, or the error that stopped it."""
        try:
            if _is_empty(sql):
                self._send(EmptyQueryResponse())
                return
            try:
                result = self.server.db.execute(sql)
            except ValueError as error:
                # A simple Query has no way to carry values for its parameters.
                self._send(ErrorResponse.of(UNDEFINED_PARAMETER, str(error)))
                return
            if result.columns:
                fields = (FieldDescription.for_column(*column) for column in result.columns)
                self._send(RowDescription(tuple(fields)))
            for row in result:
                self._send(DataRow(tuple(map(encode_text, row))))
            self._send(CommandComplete(result.tag))
        except PipeDBError as error:
            self._send_error(error)
        except ConnectionError:
            raise
        except Exception:
            _log.exception("Query failed: %s", sql)
            self._send(ErrorResponse.of(INTERNAL_ERROR, "Internal error; see the server log"))

    def _read(self, decode):
        """Return the next message, or raise ConnectionError if the client has gone."""
        while (decoded := decode(self._received)) is None:
            chunk = self.request.recv(_BUFFER_SIZE)
            if not chunk:
                raise ConnectionAbortedError("Client closed the connection")
            self._received += chunk
        message, consumed = decoded
        del self._received[:consumed]
        return message

    def _send(self, message) -> None:
        """Queue a message, so that small ones share a packet."""
        self._unsent += message.encode()
        if len(self._unsent) >= _BUFFER_SIZE:
            self._flush()

    def _flush(self) -> None:
        self.request.sendall(self._unsent)
        self._unsent.clear()

    def _send_ready(self) -> None:
        # Always idle: BEGIN is a no-op, so no transaction is ever open.
        self._send(ReadyForQuery("I"))
        self._flush()

    def _send_error(self, error: PipeDBError, severity: str = "ERROR") -> None:
        self._send(error_response(error, severity))

    def _send_fatal(self, error: PipeDBError) -> None:
        self._send_error(error, "FATAL")
        self._flush()


def error_response(error: PipeDBError, severity: str = "ERROR") -> ErrorResponse:
    """Describe a pipedb error to a client, pointing at its place in the SQL if it has one."""
    sqlstate = SQLSTATES.get(error.code, INTERNAL_ERROR)
    response = ErrorResponse.of(sqlstate, error.message, severity)
    position = getattr(error, "position", None)
    if position is None:
        return response
    return ErrorResponse((*response.fields, ("P", str(position + 1))))


def encode_text(value: int | float | str | bool) -> bytes:
    """Encode a value in the Postgres text format."""
    if isinstance(value, bool):
        return b"t" if value else b"f"
    if isinstance(value, float):
        return repr(value).removesuffix(".0").encode()  # Postgres prints 2.0 as 2
    return str(value).encode()


def _is_empty(sql: str) -> bool:
    """True for SQL with no statement: only spaces, comments and semicolons."""
    return all(
        token.kind is TokenKind.EOF or (token.kind is TokenKind.OP and token.value == ";")
        for token in tokenize(sql)
    )
