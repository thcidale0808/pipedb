"""Serve a Database to Postgres clients over TCP.

Each connection runs in its own thread, and all of them share one ``Database``, whose operation
lock serialises writes. Both query protocols hold one SQL statement per message:

- Simple: a ``Query`` message runs its SQL at once.
- Extended: ``Parse`` makes a prepared statement, ``Bind`` gives it parameter values and makes a
  portal, and ``Execute`` runs the portal. The replies wait for a ``Sync`` or ``Flush``. After an
  error, every message up to the next ``Sync`` is skipped.

Parameters and rows use the text format only.

There is no authentication, so the Server listens only on ``127.0.0.1``.
"""

from __future__ import annotations

import logging
import socket
from dataclasses import dataclass
from itertools import islice
from socketserver import BaseRequestHandler, ThreadingTCPServer

from pipedb.core.interface import Database
from pipedb.core.types import ColumnType, validate
from pipedb.errors import PipeDBError
from pipedb.pg.messages import (
    BINARY_FORMAT,
    BOOL_OID,
    FLOAT8_OID,
    INT8_OID,
    PROTOCOL_VERSION,
    TEXT_OID,
    TYPE_OIDS,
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
    FieldDescription,
    Flush,
    FrontendMessage,
    GSSENCRequest,
    NegotiateProtocolVersion,
    NoData,
    ParameterDescription,
    ParameterStatus,
    Parse,
    ParseComplete,
    PortalSuspended,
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
from pipedb.sql.executor import Result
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
PROTOCOL_VIOLATION = "08P01"
INVALID_TEXT_REPRESENTATION = "22P02"
INVALID_STATEMENT_NAME = "26000"
INVALID_PORTAL_NAME = "34000"
DUPLICATE_STATEMENT = "42P05"
DUPLICATE_PORTAL = "42P03"
OBJECT_NOT_READY = "55000"  # object_not_in_prerequisite_state

# Types a client may declare for a parameter, beyond those pipedb sends.
PARAM_TYPES = {
    INT8_OID: ColumnType.INT,
    21: ColumnType.INT,  # int2
    23: ColumnType.INT,  # int4
    FLOAT8_OID: ColumnType.FLOAT,
    700: ColumnType.FLOAT,  # float4
    1700: ColumnType.FLOAT,  # numeric
    TEXT_OID: ColumnType.STR,
    1042: ColumnType.STR,  # bpchar
    1043: ColumnType.STR,  # varchar
    BOOL_OID: ColumnType.BOOL,
}
UNSPECIFIED_OIDS = (0, 705)  # 705 is the type "unknown"

# Postgres also accepts any unambiguous prefix of the words.
_BOOLS = {
    **dict.fromkeys(("t", "tr", "tru", "true", "y", "ye", "yes", "on", "1"), True),
    **dict.fromkeys(("f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0"), False),
}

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


class _RequestError(Exception):
    """A request failed for a reason that only exists in the wire protocol."""

    def __init__(self, sqlstate: str, message: str) -> None:
        super().__init__(message)
        self.response = ErrorResponse.of(sqlstate, message)


@dataclass(frozen=True)
class _Prepared:
    """A prepared statement: SQL with the types of its parameters and output columns."""

    sql: str
    param_oids: tuple[int, ...]
    param_types: tuple[ColumnType, ...]
    used_params: int  # a client may declare more parameters than the SQL uses
    columns: tuple[tuple[str, ColumnType], ...]


@dataclass
class _Portal:
    """A prepared statement with its parameter values; ``result`` is set by the first Execute."""

    prepared: _Prepared
    params: tuple[int | float | str | bool, ...]
    result: Result | None = None


class _Connection(BaseRequestHandler):
    """One client connection, from its startup message until either side closes it."""

    server: Server
    request: socket.socket

    def setup(self) -> None:
        self._received = bytearray()
        self._unsent = bytearray()
        # Both are keyed by name; the unnamed statement and portal have the name "".
        self._prepared: dict[str, _Prepared] = {}
        self._portals: dict[str, _Portal] = {}
        self._in_block = False  # between BEGIN and COMMIT or ROLLBACK
        self._sql = ""  # the SQL being handled, for the log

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

            if error is not None:
                self._fail(error_response(error))
                succeeded = False
            else:
                succeeded = self._answer(message)

            if message_type in (Query.TYPE, Sync.TYPE):
                skipping = False
                self._send_ready()
            elif not succeeded:
                skipping = True
                self._flush()

    def _answer(self, message: FrontendMessage) -> bool:
        """Queue the replies to a message; return False if they end with an error."""
        try:
            match message:
                case Query():
                    self._query(message)
                case Parse():
                    self._parse(message)
                case Bind():
                    self._bind(message)
                case Describe():
                    self._describe(message)
                case Execute():
                    self._execute(message)
                case Close():
                    self._close(message)
                case Flush():
                    self._flush()
        except _RequestError as error:
            self._fail(error.response)
        except PipeDBError as error:
            self._fail(error_response(error))
        except ConnectionError:
            raise
        except Exception:
            _log.exception("%s failed: %s", type(message).__name__, self._sql)
            self._fail(ErrorResponse.of(INTERNAL_ERROR, "Internal error; see the server log"))
        else:
            return True
        return False

    def _fail(self, response: ErrorResponse) -> None:
        # In Postgres an error aborts the transaction, and no portal outlives that.
        self._portals.clear()
        self._send(response)

    def _query(self, message: Query) -> None:
        """Run one statement and send its rows."""
        self._sql = message.sql
        self._prepared.pop("", None)
        self._portals.pop("", None)
        if _is_empty(message.sql):
            self._send(EmptyQueryResponse())
            return
        try:
            result = self.server.db.execute(message.sql)
        except ValueError as error:
            # A simple Query has no way to carry values for its parameters.
            raise _RequestError(UNDEFINED_PARAMETER, str(error)) from error
        if result.columns:
            self._send_columns(result.columns)
        self._send_result(result)

    def _parse(self, message: Parse) -> None:
        """Make a prepared statement, checking its SQL against the Tables that exist now."""
        self._sql = sql = message.query
        if message.statement == "":
            self._prepared.pop("", None)
        elif message.statement in self._prepared:
            raise _RequestError(
                DUPLICATE_STATEMENT, f"Prepared statement {message.statement!r} already exists"
            )

        inferred, columns = (), ()
        if not _is_empty(sql):
            description = self.server.db.describe(sql)
            inferred, columns = description.param_types, description.columns
        oids = [TYPE_OIDS[column_type] for column_type in inferred]
        oids += [TEXT_OID] * (len(message.param_types) - len(oids))
        for index, oid in enumerate(message.param_types):
            if oid in UNSPECIFIED_OIDS:
                continue
            if oid not in PARAM_TYPES:
                raise _RequestError(
                    FEATURE_NOT_SUPPORTED, f"Parameter ${index + 1} has unsupported type OID {oid}"
                )
            oids[index] = oid
        types = tuple(PARAM_TYPES[oid] for oid in oids)
        self._prepared[message.statement] = _Prepared(
            sql, tuple(oids), types, len(inferred), columns
        )
        self._send(ParseComplete())

    def _bind(self, message: Bind) -> None:
        """Make a portal from a prepared statement and its parameter values."""
        prepared = self._find_prepared(message.statement)
        if message.portal != "" and message.portal in self._portals:
            raise _RequestError(DUPLICATE_PORTAL, f"Portal {message.portal!r} already exists")
        if len(message.params) != len(prepared.param_types):
            raise _RequestError(
                PROTOCOL_VIOLATION,
                f"Statement takes {len(prepared.param_types)} parameters,"
                f" got {len(message.params)}",
            )
        if message.params and BINARY_FORMAT in message.param_formats:
            raise _RequestError(FEATURE_NOT_SUPPORTED, "Binary parameters are not supported")
        if prepared.columns:
            if len(message.result_formats) not in (0, 1, len(prepared.columns)):
                raise _RequestError(
                    PROTOCOL_VIOLATION,
                    f"Bind message has {len(message.result_formats)} result formats"
                    f" but the statement returns {len(prepared.columns)} columns",
                )
            if BINARY_FORMAT in message.result_formats:
                raise _RequestError(FEATURE_NOT_SUPPORTED, "Binary results are not supported")

        params = tuple(
            _decode_param(number, data, column_type)
            for number, (data, column_type) in enumerate(
                zip(message.params, prepared.param_types, strict=True), 1
            )
        )
        self._portals[message.portal] = _Portal(prepared, params[: prepared.used_params])
        self._send(BindComplete())

    def _describe(self, message: Describe) -> None:
        if message.kind == "S":
            prepared = self._find_prepared(message.name)
            self._send(ParameterDescription(prepared.param_oids))
        else:
            prepared = self._find_portal(message.name).prepared
        if prepared.columns:
            self._send_columns(prepared.columns)
        else:
            self._send(NoData())

    def _execute(self, message: Execute) -> None:
        """Run a portal, or go on with one that stopped at an earlier ``max_rows``."""
        portal = self._find_portal(message.portal)
        self._sql = sql = portal.prepared.sql
        if _is_empty(sql):
            self._send(EmptyQueryResponse())
            return
        if portal.result is None:
            portal.result = self.server.db.execute(sql, portal.params)
        elif not portal.result.columns:
            # Running it again would repeat an INSERT.
            raise _RequestError(OBJECT_NOT_READY, f"Portal {message.portal!r} has already run")
        self._send_result(portal.result, message.max_rows)

    def _close(self, message: Close) -> None:
        """Forget a statement or portal. As in Postgres, a statement's portals stay open."""
        names = self._prepared if message.kind == "S" else self._portals
        names.pop(message.name, None)
        self._send(CloseComplete())

    def _find_prepared(self, name: str) -> _Prepared:
        if name not in self._prepared:
            raise _RequestError(
                INVALID_STATEMENT_NAME, f"Prepared statement {name!r} does not exist"
            )
        return self._prepared[name]

    def _find_portal(self, name: str) -> _Portal:
        if name not in self._portals:
            raise _RequestError(INVALID_PORTAL_NAME, f"Portal {name!r} does not exist")
        return self._portals[name]

    def _send_columns(self, columns: tuple[tuple[str, ColumnType], ...]) -> None:
        fields = (FieldDescription.for_column(*column) for column in columns)
        self._send(RowDescription(tuple(fields)))

    def _send_result(self, result: Result, max_rows: int = 0) -> None:
        """Send the rows left in ``result``, at most ``max_rows`` of them unless it is 0."""
        count = 0
        for row in islice(result, max_rows) if max_rows > 0 else result:
            self._send(DataRow(tuple(map(encode_text, row))))
            count += 1
        if 0 < max_rows == count:
            self._send(PortalSuspended())
            return

        tag = result.tag
        if tag.startswith("SELECT "):
            tag = f"SELECT {count}"  # the rows of this Execute, not of the whole portal
        elif tag == "BEGIN":
            self._in_block = True
        elif tag in ("COMMIT", "ROLLBACK"):
            self._in_block = False
        self._send(CommandComplete(tag))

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
        # A client that reads a portal in several batches keeps it open with BEGIN.
        if not self._in_block:
            self._portals.clear()
        # Always idle: BEGIN is a no-op, so no transaction is ever open.
        self._send(ReadyForQuery("I"))
        self._flush()

    def _send_fatal(self, error: PipeDBError) -> None:
        self._send(error_response(error, "FATAL"))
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


def decode_text(data: bytes, column_type: ColumnType) -> int | float | str | bool:
    """Decode a value in the Postgres text format; raise ``ValueError`` if it is malformed."""
    text = data.decode("utf-8")
    if column_type is ColumnType.STR:
        return text
    if column_type is ColumnType.BOOL:
        value = _BOOLS.get(text.strip().lower())
    elif not text.isascii() or "_" in text:  # Python accepts these in numbers
        value = None
    else:
        value = int(text) if column_type is ColumnType.INT else float(text)
    if value is None:
        raise ValueError(f"Invalid {column_type} {text!r}")
    return validate(value, column_type)


def _decode_param(
    number: int, data: bytes | None, column_type: ColumnType
) -> int | float | str | bool:
    if data is None:
        raise _RequestError(FEATURE_NOT_SUPPORTED, f"Parameter ${number} is NULL: not supported")
    try:
        return decode_text(data, column_type)
    except ValueError as error:
        raise _RequestError(
            INVALID_TEXT_REPRESENTATION, f"Parameter ${number} is not a valid {column_type}"
        ) from error


def _is_empty(sql: str) -> bool:
    """True for SQL with no statement: only spaces, comments and semicolons."""
    return all(
        token.kind is TokenKind.EOF or (token.kind is TokenKind.OP and token.value == ";")
        for token in tokenize(sql)
    )
