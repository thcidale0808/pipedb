"""Serve a Database to Postgres clients over TCP.

Each connection runs in its own thread, and all of them share one ``Database``, whose operation
lock serialises writes. There are two query protocols:

- Simple: a ``Query`` message runs its SQL statements at once, in order, up to the first error.
- Extended: ``Parse`` makes a prepared statement from one SQL statement, ``Bind`` gives it
  parameter values and makes a portal, and ``Execute`` runs the portal. The replies wait for a
  ``Sync`` or ``Flush``. After an error, every message up to the next ``Sync`` is skipped.

Parameters and rows use the text format, unless the client's ``Bind`` asks for the binary one.

``compat`` answers the catalog queries that DBeaver and psql send and the SQL engine cannot
run.

There is no authentication, so the Server listens only on ``127.0.0.1``. All text is UTF-8.
"""

from __future__ import annotations

import logging
import math
import signal
import socket
from contextlib import suppress
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from itertools import islice
from socketserver import BaseRequestHandler, ThreadingTCPServer
from struct import Struct
from struct import error as StructError
from threading import Lock, Thread, current_thread, main_thread
from time import monotonic

from pipedb.core.interface import Database
from pipedb.core.types import ColumnType
from pipedb.errors import LockedError, PipeDBError, SqlSyntaxError, SqlUnsupportedError
from pipedb.pg import compat
from pipedb.pg.catalog import USER_NAME, Session, Settings
from pipedb.pg.messages import (
    BINARY_FORMAT,
    BOOL_OID,
    FLOAT8_OID,
    INT8_OID,
    PROTOCOL_VERSION,
    TEXT_FORMAT,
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
from pipedb.sql import ast
from pipedb.sql.executor import Result
from pipedb.sql.lexer import TokenKind, iter_tokens, split_statements
from pipedb.sql.parser import parse

HOST = "127.0.0.1"
DEFAULT_PORT = 5432

# The settings a client is told when it connects; SHOW gives the same values.
PARAMETERS = tuple(
    (name, Settings.VALUES[name])
    for name in (
        "server_version",
        "server_encoding",
        "client_encoding",
        "DateStyle",
        "TimeZone",
        "integer_datetimes",
        "standard_conforming_strings",
    )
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
    "PARAM_COUNT": "42P02",  # undefined_parameter: a simple Query carries no values for them
    "SQL_SYNTAX": "42601",  # syntax_error
    "SQL_UNSUPPORTED": "0A000",  # feature_not_supported
    "PROTOCOL_VIOLATION": "08P01",  # protocol_violation
}
INTERNAL_ERROR = "XX000"
FEATURE_NOT_SUPPORTED = "0A000"
TOO_MANY_CONNECTIONS = "53300"
ADMIN_SHUTDOWN = "57P01"
PROTOCOL_VIOLATION = "08P01"
INVALID_TEXT_REPRESENTATION = "22P02"
INVALID_BINARY_REPRESENTATION = "22P03"
NUMERIC_VALUE_OUT_OF_RANGE = "22003"
CHARACTER_NOT_IN_REPERTOIRE = "22021"
INVALID_STATEMENT_NAME = "26000"
INVALID_PORTAL_NAME = "34000"
DUPLICATE_STATEMENT = "42P05"
DUPLICATE_PORTAL = "42P03"
OBJECT_NOT_READY = "55000"  # object_not_in_prerequisite_state

# Types a client may declare for a parameter, beyond those pipedb sends.
INT2_OID = 21
INT4_OID = 23
OID_OID = 26  # the type of many catalog columns in Postgres
FLOAT4_OID = 700
NUMERIC_OID = 1700
PARAM_TYPES = {
    INT8_OID: ColumnType.INT,
    INT2_OID: ColumnType.INT,
    INT4_OID: ColumnType.INT,
    OID_OID: ColumnType.INT,
    FLOAT8_OID: ColumnType.FLOAT,
    FLOAT4_OID: ColumnType.FLOAT,
    NUMERIC_OID: ColumnType.FLOAT,
    TEXT_OID: ColumnType.STR,
    19: ColumnType.STR,  # name
    1042: ColumnType.STR,  # bpchar
    1043: ColumnType.STR,  # varchar
    BOOL_OID: ColumnType.BOOL,
}
UNSPECIFIED_OIDS = (0, 705)  # 705 is the type "unknown"

# Each connection uses a file descriptor, which Parts and System Tables need too, and macOS
# allows a process 256 by default.
MAX_CONNECTIONS = 100
# Connections beyond the limit that may be in the startup phase, to be told why they are refused.
_EXTRA_CONNECTIONS = 20

# Seconds.
_STARTUP_TIMEOUT = 10  # for each read while a client has not finished its startup
_CLOSE_TIMEOUT = 10  # for statements in progress when the Server closes
_DRAIN_TIMEOUT = 2  # for reading what a client still sends after a fatal error

# SQL_ASCII means "do not convert", so its clients send and receive the UTF-8 bytes as they are.
_UTF8_NAMES = frozenset({"utf8", "unicode", "sqlascii"})

_BUFFER_SIZE = 64 * 1024

_log = logging.getLogger(__name__)


class Server(ThreadingTCPServer):
    """A Postgres-compatible server for an open Database, which the caller must close.

    The standard library's ``ThreadingTCPServer`` supplies the listening socket and the accept
    loop (``serve_forever``, ``shutdown``). This class adds the connection limit and a close that
    waits for the connections; ``_Connection`` speaks the protocol.

    ``port`` 0 picks a free port; ``server_address`` has the one in use.
    """

    allow_reuse_address = True
    request_queue_size = 128  # connections that may wait for the accept loop

    def __init__(
        self, db: Database, port: int = DEFAULT_PORT, max_connections: int = MAX_CONNECTIONS
    ) -> None:
        self.db = db
        self.closing = False
        self._max_connections = max_connections
        self._connections_lock = Lock()
        self._open: dict[socket.socket, Thread] = {}  # every open connection
        self._admitted: set[socket.socket] = set()  # those past the connection limit check
        self._interrupted = False
        super().__init__((HOST, port), _Connection)

    def stop_on_sigint(self) -> None:
        """Make Ctrl-C end ``serve_forever`` with ``KeyboardInterrupt``.

        Python's own handler raises wherever the main thread is, and the exception is lost if that
        is a callback, such as the one that forgets the thread of a finished connection. Does
        nothing off the main thread, which cannot set handlers, or if ``SIGINT`` is not Python's.
        """
        if current_thread() is not main_thread():
            return
        if signal.getsignal(signal.SIGINT) is signal.default_int_handler:  # not if it is ignored
            signal.signal(signal.SIGINT, self._interrupt)

    def _interrupt(self, *_) -> None:
        signal.signal(signal.SIGINT, signal.default_int_handler)  # a second Ctrl-C does not wait
        self._interrupted = True

    def service_actions(self) -> None:
        """Raise for a Ctrl-C. ``serve_forever`` calls this at least twice a second."""
        if self._interrupted:
            raise KeyboardInterrupt

    def admit(self, request: socket.socket) -> bool:
        """Count the connection towards the limit, or return False if the limit is reached."""
        with self._connections_lock:
            if len(self._admitted) >= self._max_connections:
                return False
            self._admitted.add(request)
            return True

    def process_request(self, request: socket.socket, client_address) -> None:
        """Handle a new connection in its own thread."""
        # A daemon, so that a Query still running after the close timeout cannot keep the
        # process alive.
        thread = Thread(
            target=self.process_request_thread, args=(request, client_address), daemon=True
        )
        with self._connections_lock:
            full = len(self._open) >= self._max_connections + _EXTRA_CONNECTIONS
            if not full:
                self._open[request] = thread
        if full:
            self.shutdown_request(request)
        else:
            thread.start()

    def shutdown_request(self, request: socket.socket) -> None:
        """Close a connection and forget it."""
        super().shutdown_request(request)
        with self._connections_lock:
            self._open.pop(request, None)
            self._admitted.discard(request)

    def server_close(self) -> None:
        """Stop listening and close every connection.

        A statement in progress may finish and send its reply first, within a time limit. Call
        this after ``serve_forever`` has returned.
        """
        super().server_close()
        self.closing = True
        with self._connections_lock:
            connections = dict(self._open)
        # Ends the wait for the client's next message, but lets replies through.
        self._shut_down(connections, socket.SHUT_RD)
        self._join(connections, _CLOSE_TIMEOUT)
        # Whoever is left may be blocked sending to a client that does not read.
        late = {request: thread for request, thread in connections.items() if thread.is_alive()}
        self._shut_down(late, socket.SHUT_WR)
        self._join(late, 1)

    @staticmethod
    def _shut_down(connections: dict[socket.socket, Thread], how: int) -> None:
        for request in connections:
            with suppress(OSError):  # already closed
                request.shutdown(how)

    @staticmethod
    def _join(connections: dict[socket.socket, Thread], timeout: float) -> None:
        deadline = monotonic() + timeout
        for thread in connections.values():
            thread.join(max(0, deadline - monotonic()))


class _Disconnected(Exception):
    """The client's socket failed or reached its end.

    Not an ``OSError``, so that it is never confused with a storage error raised by a statement.
    """


class TextFormat:
    """The Postgres text format for values."""

    # Postgres also accepts any unambiguous prefix of the words.
    _BOOLS = {
        **dict.fromkeys(("t", "tr", "tru", "true", "y", "ye", "yes", "on", "1"), True),
        **dict.fromkeys(("f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0"), False),
    }

    _INT_RANGES = {
        INT8_OID: range(-(2**63), 2**63),
        INT2_OID: range(-(2**15), 2**15),
        INT4_OID: range(-(2**31), 2**31),
        OID_OID: range(2**32),
    }

    @staticmethod
    def encode(value: int | float | str | bool | None) -> bytes | None:
        if value is None:
            return None  # DataRow sends it as NULL
        if isinstance(value, bool):
            return b"t" if value else b"f"
        if isinstance(value, float):
            return repr(value).removesuffix(".0").encode()  # Postgres prints 2.0 as 2
        return str(value).encode()

    @classmethod
    def decode(cls, data: bytes, type_oid: int) -> int | float | str | bool:
        """Return a value of one of the ``PARAM_TYPES``.

        Raise ``UnicodeDecodeError`` for text Postgres cannot hold, ``OverflowError`` for a number
        its type cannot hold, and any other ``ValueError`` for malformed text.
        """
        text = data.decode("utf-8")
        if "\0" in text:  # clients read text as C strings, which end at a NUL
            position = data.index(0)
            raise UnicodeDecodeError("utf-8", data, position, position + 1, "NUL in text")
        match PARAM_TYPES[type_oid]:
            case ColumnType.STR:
                return text
            case ColumnType.BOOL:
                word = text.strip().lower()
                if word not in cls._BOOLS:
                    raise ValueError(f"Invalid bool {text!r}")
                return cls._BOOLS[word]
        if not text.isascii() or "_" in text:  # Python accepts these in numbers
            raise ValueError(f"Invalid number {text!r}")
        if type_oid == NUMERIC_OID:
            return cls._decode_numeric(text)
        if type_oid not in cls._INT_RANGES:
            return cls._decode_float(text)
        number = int(text)
        if number not in cls._INT_RANGES[type_oid]:
            raise OverflowError(f"{text} is out of range")
        return number

    @classmethod
    def _decode_numeric(cls, text: str) -> int | float:
        """Return an int for a whole number in the int64 range, which a float could round."""
        try:
            number = Decimal(text)
        except InvalidOperation as error:
            raise ValueError(f"Invalid number {text!r}") from error
        # Check the range first: a short text such as 1e999999999 is a huge int.
        int64 = cls._INT_RANGES[INT8_OID]
        if (
            number.is_finite()
            and int64.start <= number < int64.stop
            and number == number.to_integral_value()
        ):
            return int(number)
        return cls._decode_float(text)

    @staticmethod
    def _decode_float(text: str) -> float:
        number = float(text)
        if math.isinf(number) and "inf" not in text.lower():
            raise OverflowError(f"{text} is out of range")
        return number


class BinaryFormat:
    """The Postgres binary format for values."""

    # Text is the same in both formats, and numeric is not supported.
    _STRUCTS = {
        INT8_OID: Struct("!q"),
        INT2_OID: Struct("!h"),
        INT4_OID: Struct("!i"),
        OID_OID: Struct("!I"),
        FLOAT8_OID: Struct("!d"),
        FLOAT4_OID: Struct("!f"),
        BOOL_OID: Struct("!?"),
    }

    @classmethod
    def encode(cls, value: int | float | str | bool | None) -> bytes | None:
        if value is None or isinstance(value, str):
            return TextFormat.encode(value)
        return cls._STRUCTS[TYPE_OIDS[ColumnType(type(value).__name__)]].pack(value)

    @classmethod
    def supports(cls, type_oid: int) -> bool:
        return type_oid in cls._STRUCTS or PARAM_TYPES[type_oid] is ColumnType.STR

    @classmethod
    def decode(cls, data: bytes, type_oid: int) -> int | float | str | bool:
        """Return a value of a type that ``supports`` accepts.

        Raise ``UnicodeDecodeError`` for text Postgres cannot hold, and any other ``ValueError``
        for data of the wrong length.
        """
        if type_oid not in cls._STRUCTS:
            return TextFormat.decode(data, type_oid)
        try:
            [value] = cls._STRUCTS[type_oid].unpack(data)
        except StructError as error:
            raise ValueError(str(error)) from error
        return value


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
    # The types the SQL needs. A client may declare others, and more parameters than the SQL uses.
    inferred_types: tuple[ColumnType, ...]
    columns: tuple[tuple[str, ColumnType], ...]


@dataclass
class _Portal:
    """A prepared statement with its parameter values; ``result`` is set by the first Execute."""

    prepared: _Prepared
    params: tuple[int | float | str | bool, ...]
    formats: tuple[int, ...]  # one per output column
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
        self._sql_offset = 0  # where that SQL starts in its message

    def handle(self) -> None:
        try:
            try:
                self._set_up_socket()
                if self._start():
                    self._serve()
            except LockedError as error:  # the Database closed, so no statement can work again
                self._send_fatal(self._describe(error, "FATAL"))
            except _Disconnected:
                if not self.server.closing:
                    raise
                self._send_fatal(
                    ErrorResponse.of(ADMIN_SHUTDOWN, "The server is shutting down", "FATAL")
                )
        except _Disconnected as error:
            _log.debug("Client %s disconnected: %s", self.client_address, error)

    def _start(self) -> bool:
        """Run the startup phase; return False if the connection must close."""
        while True:
            try:
                message = self._read(decode_startup)
            except ProtocolError as error:
                self._send_fatal(self._describe(error, "FATAL"))
                return False
            match message:
                case SSLRequest() | GSSENCRequest():
                    self._unsent += b"N"
                    self._flush()
                case CancelRequest():
                    # No BackendKeyData is sent, so there is nothing a client could cancel.
                    return False
                case StartupMessage():
                    break

        if not self.server.admit(self.request):
            self._send_fatal(
                ErrorResponse.of(TOO_MANY_CONNECTIONS, "Too many connections", "FATAL")
            )
            return False
        names = dict(message.parameters)
        user = names.get("user") or USER_NAME
        # As in Postgres, the database name defaults to the user name.
        self._session = Session(names.get("database") or user, user)
        encoding = names.get("client_encoding", "UTF8")
        if not self._is_utf8(encoding):
            self._send_fatal(
                ErrorResponse.of(FEATURE_NOT_SUPPORTED, self._encoding_message(encoding), "FATAL")
            )
            return False

        options = tuple(name for name, _ in message.parameters if name.startswith("_pq_."))
        if message.minor_version > 0 or options:
            self._send(NegotiateProtocolVersion(PROTOCOL_VERSION, options))
        self._send(AuthenticationOk())
        for name, value in PARAMETERS:
            self._send(ParameterStatus(name, value))
        self._send_ready()
        self.request.settimeout(None)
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
                    self._send_fatal(self._describe(exc, "FATAL"))
                    return
                error = exc
                message_type = bytes(self._received[:1])
                del self._received[: exc.consumed]

            if message_type == Terminate.TYPE:
                return
            if skipping and message_type != Sync.TYPE:
                continue

            if error is not None:
                self._fail(self._describe(error))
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
        """Queue the replies to a message; return False if they end with an error.

        ``LockedError`` is raised instead of sent, because it ends the connection.
        """
        self._sql = ""
        self._sql_offset = 0
        try:
            match message:
                case Query():
                    self._handle_query(message)
                case Parse():
                    self._handle_parse(message)
                case Bind():
                    self._handle_bind(message)
                case Describe():
                    self._handle_describe(message)
                case Execute():
                    self._handle_execute(message)
                case Close():
                    self._handle_close(message)
                case Flush():
                    self._flush()
        except (LockedError, _Disconnected):
            raise
        except _RequestError as error:
            self._fail(error.response)
        except PipeDBError as error:
            self._fail(self._describe(error))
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

    def _handle_query(self, message: Query) -> None:
        """Run each statement and send its rows. An error, which is raised, skips the rest."""
        _log.debug("Query: %s", message.sql)
        self._prepared.pop("", None)
        self._portals.pop("", None)
        empty = True
        for self._sql_offset, self._sql in split_statements(message.sql):
            if self._is_empty(self._sql):
                continue
            empty = False
            if self.server.closing:
                raise _Disconnected("server is closing")  # only a started statement may finish
            result = compat.execute(self.server.db, self._sql, session=self._session)
            if result.columns:
                self._send_columns(result.columns)
            self._send_result(result)
            if not self._in_block:  # a later BEGIN must not keep the portals of an ended block
                self._portals.clear()
        if empty:
            self._send(EmptyQueryResponse())

    def _handle_parse(self, message: Parse) -> None:
        """Make a prepared statement, checking its SQL against the Tables that exist now."""
        self._sql = sql = message.query
        _log.debug("Parse: %s", sql)
        if message.statement == "":
            self._prepared.pop("", None)
        elif message.statement in self._prepared:
            raise _RequestError(
                DUPLICATE_STATEMENT, f"Prepared statement {message.statement!r} already exists"
            )

        inferred, columns = (), ()
        if not self._is_empty(sql):
            description = compat.describe(self.server.db, sql)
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
        self._prepared[message.statement] = _Prepared(sql, tuple(oids), inferred, columns)
        self._send(ParseComplete())

    def _handle_bind(self, message: Bind) -> None:
        """Make a portal from a prepared statement and its parameter values."""
        prepared = self._find_prepared(message.statement)
        self._sql = prepared.sql
        if message.portal != "" and message.portal in self._portals:
            raise _RequestError(DUPLICATE_PORTAL, f"Portal {message.portal!r} already exists")
        if len(message.params) != len(prepared.param_oids):
            raise _RequestError(
                PROTOCOL_VIOLATION,
                f"Statement takes {len(prepared.param_oids)} parameters, got {len(message.params)}",
            )
        if prepared.columns and len(message.result_formats) not in (0, 1, len(prepared.columns)):
            raise _RequestError(
                PROTOCOL_VIOLATION,
                f"Bind message has {len(message.result_formats)} result formats"
                f" but the statement returns {len(prepared.columns)} columns",
            )

        param_formats = self._expand_formats(message.param_formats, len(message.params))
        values = [
            self._decode_param(number, data, oid, param_format)
            for number, (data, oid, param_format) in enumerate(
                zip(message.params, prepared.param_oids, param_formats, strict=True), 1
            )
        ]
        # Stops at the last parameter that the SQL uses.
        params = tuple(map(self._to_needed_type, values, prepared.inferred_types))
        formats = self._expand_formats(message.result_formats, len(prepared.columns))
        self._portals[message.portal] = _Portal(prepared, params, formats)
        self._send(BindComplete())

    def _handle_describe(self, message: Describe) -> None:
        if message.kind == "S":
            prepared = self._find_prepared(message.name)
            formats = ()  # not known until Bind
            self._send(ParameterDescription(prepared.param_oids))
        else:
            portal = self._find_portal(message.name)
            prepared, formats = portal.prepared, portal.formats
        self._sql = prepared.sql
        if prepared.columns:
            self._send_columns(prepared.columns, formats)
        else:
            self._send(NoData())

    def _handle_execute(self, message: Execute) -> None:
        """Run a portal, or go on with one that stopped at an earlier ``max_rows``."""
        portal = self._find_portal(message.portal)
        self._sql = sql = portal.prepared.sql
        if self._is_empty(sql):
            self._send(EmptyQueryResponse())
            return
        if portal.result is None:
            _log.debug("Execute: %s", sql)
            portal.result = compat.execute(self.server.db, sql, portal.params, self._session)
        elif not portal.result.columns:
            # Running it again would repeat an INSERT.
            raise _RequestError(OBJECT_NOT_READY, f"Portal {message.portal!r} has already run")
        self._send_result(portal.result, portal.formats, message.max_rows)

    def _handle_close(self, message: Close) -> None:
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

    @staticmethod
    def _expand_formats(formats: tuple[int, ...], count: int) -> tuple[int, ...]:
        """Return one format code per value: none given means text, and a single one is for all."""
        if len(formats) == count:
            return formats
        return (formats or (TEXT_FORMAT,)) * count

    def _send_columns(
        self, columns: tuple[tuple[str, ColumnType], ...], formats: tuple[int, ...] = ()
    ) -> None:
        fields = (
            replace(FieldDescription.for_column(*column), format=field_format)
            for column, field_format in zip(
                columns, self._expand_formats(formats, len(columns)), strict=True
            )
        )
        self._send(RowDescription(tuple(fields)))

    def _send_result(
        self, result: Result, formats: tuple[int, ...] = (), max_rows: int = 0
    ) -> None:
        """Send the rows left in ``result``, at most ``max_rows`` of them unless it is 0."""
        encoders = [
            BinaryFormat.encode if field_format == BINARY_FORMAT else TextFormat.encode
            for field_format in self._expand_formats(formats, len(result.columns))
        ]
        count = 0
        for row in islice(result, max_rows) if max_rows > 0 else result:
            values = (encode(value) for encode, value in zip(encoders, row, strict=True))
            self._send(DataRow(tuple(values)))
            count += 1
        if 0 < max_rows == count:
            self._send(PortalSuspended())
            return

        tag = result.tag
        if tag.startswith("SELECT "):
            tag = f"SELECT {count}"  # the rows of this Execute, not of the whole portal
        elif tag == "SET":
            self._check_encoding(self._sql)
        elif tag == "BEGIN":
            self._in_block = True
        elif tag in ("COMMIT", "ROLLBACK"):
            self._in_block = False
        elif tag.startswith("DEALLOCATE"):
            self._deallocate(self._sql)
        self._send(CommandComplete(tag))

    def _deallocate(self, sql: str) -> None:
        """Drop the prepared statements that a ``DEALLOCATE`` names. ALL keeps the unnamed one."""
        name = parse(sql).name
        if name is None:
            self._prepared = {key: value for key, value in self._prepared.items() if key == ""}
        else:
            self._find_prepared(name)
            del self._prepared[name]

    @staticmethod
    def _to_needed_type(
        value: int | float | str | bool, needed: ColumnType
    ) -> int | float | str | bool:
        """Turn a whole float into an int where the SQL needs one, as an INSERT in Postgres does."""
        if needed is ColumnType.INT and isinstance(value, float) and value.is_integer():
            return int(value)
        return value

    @staticmethod
    def _decode_param(
        number: int, data: bytes | None, oid: int, param_format: int
    ) -> int | float | str | bool:
        if data is None:
            raise _RequestError(
                FEATURE_NOT_SUPPORTED, f"Parameter ${number} is NULL: not supported"
            )
        binary = param_format == BINARY_FORMAT
        if binary and not BinaryFormat.supports(oid):
            raise _RequestError(
                FEATURE_NOT_SUPPORTED,
                f"Parameter ${number} has no binary format for type OID {oid}",
            )
        try:
            return (BinaryFormat if binary else TextFormat).decode(data, oid)
        except UnicodeDecodeError as error:
            raise _RequestError(
                CHARACTER_NOT_IN_REPERTOIRE,
                f"Parameter ${number} is not valid text: {error.reason}",
            ) from error
        except OverflowError as error:
            raise _RequestError(
                NUMERIC_VALUE_OUT_OF_RANGE, f"Parameter ${number} is out of range for its type"
            ) from error
        except ValueError as error:
            raise _RequestError(
                INVALID_BINARY_REPRESENTATION if binary else INVALID_TEXT_REPRESENTATION,
                f"Parameter ${number} is not a valid {PARAM_TYPES[oid]}",
            ) from error

    @staticmethod
    def _is_empty(sql: str) -> bool:
        """True for SQL with no statement: only spaces, comments and semicolons."""
        return all(
            token.kind is TokenKind.EOF or (token.kind is TokenKind.OP and token.value == ";")
            for token in iter_tokens(sql)
        )

    @staticmethod
    def _is_utf8(encoding: str) -> bool:
        # Postgres ignores case and punctuation in encoding names.
        return "".join(filter(str.isalnum, encoding)).lower() in _UTF8_NAMES

    @staticmethod
    def _encoding_message(encoding: str) -> str:
        return f"Client encoding {encoding!r} is not supported; use UTF8"

    def _check_encoding(self, sql: str) -> None:
        """Reject a ``SET client_encoding`` that the Server would not follow."""
        match parse(sql):
            case ast.Set("client_encoding", (ast.Literal(value), *_)):
                if not self._is_utf8(str(value)) and value != "default":
                    raise SqlUnsupportedError(self._encoding_message(str(value)), position=0)

    def _set_up_socket(self) -> None:
        try:
            self.request.settimeout(_STARTUP_TIMEOUT)
            self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError as error:  # macOS refuses options on a socket the client has reset
            raise _Disconnected(str(error)) from error

    def _read(self, decode):
        """Return the next message, or raise _Disconnected if there will be none."""
        if self.server.closing:
            raise _Disconnected("server is closing")  # do not start on messages already received
        while (decoded := decode(self._received)) is None:
            try:
                chunk = self.request.recv(_BUFFER_SIZE)
            except OSError as error:
                raise _Disconnected(str(error)) from error
            if not chunk:
                raise _Disconnected("end of stream")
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
        try:
            self.request.sendall(self._unsent)
        except OSError as error:
            raise _Disconnected(str(error)) from error
        self._unsent.clear()

    def _send_ready(self) -> None:
        # BEGIN opens no transaction, but it keeps portals open so that a client can read one in
        # several batches. Report the block, or drivers would skip the COMMIT that ends it.
        if not self._in_block:
            self._portals.clear()
        self._send(ReadyForQuery("T" if self._in_block else "I"))
        self._flush()

    def _describe(self, error: PipeDBError, severity: str = "ERROR") -> ErrorResponse:
        """Describe a pipedb error, pointing at its place in the SQL if it has one."""
        sqlstate = SQLSTATES.get(error.code, INTERNAL_ERROR)
        if isinstance(error, SqlSyntaxError | SqlUnsupportedError):
            # The error's position counts from 0 in its statement, but the P field counts from 1
            # in the whole message.
            response = ErrorResponse.of(sqlstate, error.reason, severity)
            position = self._sql_offset + error.position + 1
            return ErrorResponse((*response.fields, ("P", str(position))))
        return ErrorResponse.of(sqlstate, error.message, severity)

    def _send_fatal(self, response: ErrorResponse) -> None:
        """Send an error before the connection closes, giving the client a chance to read it.

        Closing a socket with unread data resets the connection, which can discard the error, so
        first read what the client is still sending.
        """
        self._send(response)
        self._flush()
        deadline = monotonic() + _DRAIN_TIMEOUT
        with suppress(OSError):
            self.request.shutdown(socket.SHUT_WR)
            while (remaining := deadline - monotonic()) > 0:
                self.request.settimeout(remaining)
                if not self.request.recv(_BUFFER_SIZE):
                    break
