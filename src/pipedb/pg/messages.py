"""Encode and decode Postgres protocol v3 messages, with no sockets.

Every message is a frozen dataclass with an ``encode()`` method that returns its
bytes on the wire. The three ``decode_*`` functions read one message from the
front of a buffer and return ``(message, bytes_consumed)``, or ``None`` when the
buffer does not yet hold a whole frame (needs more data). A malformed message
raises ``ProtocolError``; its ``consumed`` says whether the stream can continue.
Encoding a value that does not fit the wire format also raises ``ProtocolError``.

Frontend and backend messages reuse type bytes with different meanings (``D`` is
Describe from the client and DataRow from the server), so each direction has its
own decoder. The first client message has no type byte and uses
``decode_startup``.

Format reference: https://www.postgresql.org/docs/current/protocol-message-formats.html
"""

from __future__ import annotations

from dataclasses import dataclass
from struct import Struct
from struct import error as StructError
from typing import ClassVar, Literal

from pipedb.core.types import ColumnType
from pipedb.errors import PipeDBError

PROTOCOL_MAJOR = 3
PROTOCOL_VERSION = PROTOCOL_MAJOR << 16  # 3.0
SSL_REQUEST_CODE = 80877103
GSSENC_REQUEST_CODE = 80877104
CANCEL_REQUEST_CODE = 80877102

INT8_OID = 20
BOOL_OID = 16
TEXT_OID = 25
FLOAT8_OID = 701

TYPE_OIDS = {
    ColumnType.INT: INT8_OID,
    ColumnType.FLOAT: FLOAT8_OID,
    ColumnType.STR: TEXT_OID,
    ColumnType.BOOL: BOOL_OID,
}
TYPE_SIZES = {INT8_OID: 8, FLOAT8_OID: 8, TEXT_OID: -1, BOOL_OID: 1}

TEXT_FORMAT = 0
BINARY_FORMAT = 1

# Limits on a frame's length field, so a bad length cannot make the caller buffer forever.
# The first two match Postgres; it allows 1 GB for the messages that carry SQL or values.
MAX_STARTUP_LENGTH = 10_004
MAX_SMALL_MESSAGE_LENGTH = 10_000
MAX_LARGE_MESSAGE_LENGTH = 64 * 1024 * 1024
_MAX_INT32 = 2**31 - 1

_INT16 = Struct("!h")
_INT32 = Struct("!i")
_UINT16 = Struct("!H")  # counts
_UINT32 = Struct("!I")  # OIDs, process ids, secret keys and protocol versions
_HEADER = Struct("!ci")
_FIELD = Struct("!IhIhih")


class ProtocolError(PipeDBError):
    """A message does not follow the protocol.

    ``consumed`` is the size of the bad frame when the whole frame was read, so the
    caller can report the error, skip the frame and go on. It is ``None`` when the
    frame's end is unknown (bad length or message type) and the connection must close.
    """

    code = "PROTOCOL_VIOLATION"

    def __init__(self, message: str, *, consumed: int | None = None) -> None:
        super().__init__(message)
        self.consumed = consumed


class _Reader:
    """Read fields from one complete message body."""

    def __init__(self, body: bytes, name: str) -> None:
        self._body = body
        self._pos = 0
        self._name = name

    def _take(self, size: int) -> bytes:
        if size < 0 or self._pos + size > len(self._body):
            raise ProtocolError(f"{self._name} message is shorter than its fields")
        chunk = self._body[self._pos : self._pos + size]
        self._pos += size
        return chunk

    def int16(self) -> int:
        return _INT16.unpack(self._take(2))[0]

    def int32(self) -> int:
        return _INT32.unpack(self._take(4))[0]

    def uint16(self) -> int:
        return _UINT16.unpack(self._take(2))[0]

    def uint32(self) -> int:
        return _UINT32.unpack(self._take(4))[0]

    def char(self) -> str:
        value = self._take(1)
        if not value.isascii():
            raise ProtocolError(f"{self._name} message has a non-ASCII code {value!r}")
        return value.decode("ascii")

    def bytes(self, size: int) -> bytes:
        return self._take(size)

    def cstring(self) -> str:
        end = self._body.find(b"\0", self._pos)
        if end < 0:
            raise ProtocolError(f"{self._name} message has an unterminated string")
        raw = self._take(end - self._pos)
        self._pos += 1
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as error:
            raise ProtocolError(f"{self._name} message has a string that is not UTF-8") from error

    def at_end(self) -> bool:
        return self._pos == len(self._body)

    def done(self) -> None:
        if not self.at_end():
            raise ProtocolError(f"{self._name} message has trailing bytes")


def _pack(layout: Struct, *values: object) -> bytes:
    try:
        return layout.pack(*values)
    except StructError as error:
        raise ProtocolError(f"Value does not fit its protocol field: {error}") from error


def _cstring(value: str) -> bytes:
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ProtocolError("Protocol strings must be valid UTF-8") from error
    if b"\0" in encoded:
        raise ProtocolError("Protocol strings cannot contain NUL")
    return encoded + b"\0"


def _char(value: str) -> bytes:
    if len(value) != 1 or not value.isascii() or value == "\0":
        raise ProtocolError(f"Invalid one-letter code {value!r}")
    return value.encode("ascii")


def _frame(type_byte: bytes, body: bytes = b"") -> bytes:
    return _pack(_HEADER, type_byte, len(body) + 4) + body


def _untyped_frame(body: bytes) -> bytes:
    return _pack(_INT32, len(body) + 4) + body


def _int_list(layout: Struct, values: tuple[int, ...]) -> bytes:
    return _pack(_UINT16, len(values)) + b"".join(_pack(layout, v) for v in values)


def _values(values: tuple[bytes | None, ...]) -> bytes:
    parts = [_pack(_UINT16, len(values))]
    for value in values:
        if value is None:
            parts.append(_pack(_INT32, -1))
        else:
            parts.append(_pack(_INT32, len(value)) + value)
    return b"".join(parts)


def _read_values(reader: _Reader) -> tuple[bytes | None, ...]:
    values: list[bytes | None] = []
    for _ in range(reader.uint16()):
        size = reader.int32()
        if size == -1:
            values.append(None)
        elif size < 0:
            raise ProtocolError(f"Invalid value length {size}")
        else:
            values.append(reader.bytes(size))
    return tuple(values)


def _read_formats(reader: _Reader) -> tuple[int, ...]:
    formats = tuple(reader.int16() for _ in range(reader.uint16()))
    for code in formats:
        if code not in (TEXT_FORMAT, BINARY_FORMAT):
            raise ProtocolError(f"Unknown format code {code}")
    return formats


def _read_oids(reader: _Reader) -> tuple[int, ...]:
    return tuple(reader.uint32() for _ in range(reader.uint16()))


def _read_kind(reader: _Reader) -> Literal["S", "P"]:
    kind = reader.char()
    if kind not in ("S", "P"):
        raise ProtocolError(f"Unknown target kind {kind!r}; expected 'S' or 'P'")
    return kind


# Startup-phase messages (no type byte).


@dataclass(frozen=True)
class StartupMessage:
    """Connection parameters as ``(name, value)`` pairs, and the 3.x minor version asked for.

    A server that gets a minor version above its own replies NegotiateProtocolVersion.
    """

    parameters: tuple[tuple[str, str], ...] = ()
    minor_version: int = 0

    def encode(self) -> bytes:
        body = _pack(_UINT16, PROTOCOL_MAJOR) + _pack(_UINT16, self.minor_version)
        for name, value in self.parameters:
            body += _cstring(name) + _cstring(value)
        return _untyped_frame(body + b"\0")


@dataclass(frozen=True)
class SSLRequest:
    def encode(self) -> bytes:
        return _untyped_frame(_pack(_UINT32, SSL_REQUEST_CODE))


@dataclass(frozen=True)
class GSSENCRequest:
    def encode(self) -> bytes:
        return _untyped_frame(_pack(_UINT32, GSSENC_REQUEST_CODE))


@dataclass(frozen=True)
class CancelRequest:
    process_id: int
    secret_key: int

    def encode(self) -> bytes:
        body = _pack(_UINT32, CANCEL_REQUEST_CODE)
        return _untyped_frame(
            body + _pack(_UINT32, self.process_id) + _pack(_UINT32, self.secret_key)
        )


# Frontend messages.


@dataclass(frozen=True)
class Query:
    TYPE: ClassVar[bytes] = b"Q"
    sql: str

    def encode(self) -> bytes:
        return _frame(self.TYPE, _cstring(self.sql))

    @classmethod
    def _read(cls, reader: _Reader) -> Query:
        return cls(reader.cstring())


@dataclass(frozen=True)
class Parse:
    TYPE: ClassVar[bytes] = b"P"
    statement: str
    query: str
    param_types: tuple[int, ...] = ()

    def encode(self) -> bytes:
        body = (
            _cstring(self.statement) + _cstring(self.query) + _int_list(_UINT32, self.param_types)
        )
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> Parse:
        return cls(reader.cstring(), reader.cstring(), _read_oids(reader))


@dataclass(frozen=True)
class Bind:
    TYPE: ClassVar[bytes] = b"B"
    portal: str
    statement: str
    params: tuple[bytes | None, ...] = ()
    param_formats: tuple[int, ...] = ()
    result_formats: tuple[int, ...] = ()

    def encode(self) -> bytes:
        body = (
            _cstring(self.portal)
            + _cstring(self.statement)
            + _int_list(_INT16, self.param_formats)
            + _values(self.params)
            + _int_list(_INT16, self.result_formats)
        )
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> Bind:
        portal = reader.cstring()
        statement = reader.cstring()
        param_formats = _read_formats(reader)
        params = _read_values(reader)
        if len(param_formats) not in (0, 1, len(params)):
            raise ProtocolError(
                f"Bind message has {len(param_formats)} parameter formats"
                f" but {len(params)} parameters"
            )
        result_formats = _read_formats(reader)
        return cls(portal, statement, params, param_formats, result_formats)


@dataclass(frozen=True)
class Describe:
    TYPE: ClassVar[bytes] = b"D"
    kind: Literal["S", "P"]
    name: str = ""

    def encode(self) -> bytes:
        return _frame(self.TYPE, _char(self.kind) + _cstring(self.name))

    @classmethod
    def _read(cls, reader: _Reader) -> Describe:
        return cls(_read_kind(reader), reader.cstring())


@dataclass(frozen=True)
class Execute:
    TYPE: ClassVar[bytes] = b"E"
    portal: str = ""
    max_rows: int = 0

    def encode(self) -> bytes:
        return _frame(self.TYPE, _cstring(self.portal) + _pack(_INT32, self.max_rows))

    @classmethod
    def _read(cls, reader: _Reader) -> Execute:
        return cls(reader.cstring(), reader.int32())


@dataclass(frozen=True)
class Close:
    TYPE: ClassVar[bytes] = b"C"
    kind: Literal["S", "P"]
    name: str = ""

    def encode(self) -> bytes:
        return _frame(self.TYPE, _char(self.kind) + _cstring(self.name))

    @classmethod
    def _read(cls, reader: _Reader) -> Close:
        return cls(_read_kind(reader), reader.cstring())


@dataclass(frozen=True)
class _Empty:
    """A message with a type byte and no body."""

    TYPE: ClassVar[bytes]

    def encode(self) -> bytes:
        return _frame(self.TYPE)

    @classmethod
    def _read(cls, _reader: _Reader):
        return cls()


@dataclass(frozen=True)
class Sync(_Empty):
    TYPE: ClassVar[bytes] = b"S"


@dataclass(frozen=True)
class Flush(_Empty):
    TYPE: ClassVar[bytes] = b"H"


@dataclass(frozen=True)
class Terminate(_Empty):
    TYPE: ClassVar[bytes] = b"X"


# Backend messages.


@dataclass(frozen=True)
class AuthenticationOk:
    TYPE: ClassVar[bytes] = b"R"

    def encode(self) -> bytes:
        return _frame(self.TYPE, _pack(_INT32, 0))

    @classmethod
    def _read(cls, reader: _Reader) -> AuthenticationOk:
        method = reader.int32()
        if method != 0:
            raise ProtocolError(f"Unsupported authentication request {method}")
        return cls()


@dataclass(frozen=True)
class NegotiateProtocolVersion:
    """Tell a client which version and ``_pq_.`` startup options the server cannot accept.

    ``version`` is the whole version number (196608 for 3.0). The docs call it the minor
    version, but Postgres sends, and libpq requires, the major version in the high bits.
    """

    TYPE: ClassVar[bytes] = b"v"
    version: int = PROTOCOL_VERSION
    unrecognized_options: tuple[str, ...] = ()

    def encode(self) -> bytes:
        body = _pack(_UINT32, self.version) + _pack(_UINT32, len(self.unrecognized_options))
        return _frame(self.TYPE, body + b"".join(map(_cstring, self.unrecognized_options)))

    @classmethod
    def _read(cls, reader: _Reader) -> NegotiateProtocolVersion:
        version = reader.uint32()
        return cls(version, tuple(reader.cstring() for _ in range(reader.uint32())))


@dataclass(frozen=True)
class ParameterStatus:
    TYPE: ClassVar[bytes] = b"S"
    name: str
    value: str

    def encode(self) -> bytes:
        return _frame(self.TYPE, _cstring(self.name) + _cstring(self.value))

    @classmethod
    def _read(cls, reader: _Reader) -> ParameterStatus:
        return cls(reader.cstring(), reader.cstring())


@dataclass(frozen=True)
class BackendKeyData:
    TYPE: ClassVar[bytes] = b"K"
    process_id: int
    secret_key: int

    def encode(self) -> bytes:
        body = _pack(_UINT32, self.process_id) + _pack(_UINT32, self.secret_key)
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> BackendKeyData:
        return cls(reader.uint32(), reader.uint32())


@dataclass(frozen=True)
class ReadyForQuery:
    TYPE: ClassVar[bytes] = b"Z"
    status: Literal["I", "T", "E"] = "I"

    def encode(self) -> bytes:
        return _frame(self.TYPE, _char(self.status))

    @classmethod
    def _read(cls, reader: _Reader) -> ReadyForQuery:
        status = reader.char()
        if status not in ("I", "T", "E"):
            raise ProtocolError(f"Unknown transaction status {status!r}")
        return cls(status)


@dataclass(frozen=True)
class FieldDescription:
    name: str
    type_oid: int
    type_size: int = -1
    type_modifier: int = -1
    format: int = TEXT_FORMAT
    table_oid: int = 0
    column_number: int = 0

    @classmethod
    def for_column(cls, name: str, column_type: ColumnType) -> FieldDescription:
        """Describe a pipedb column in text format."""
        oid = TYPE_OIDS[column_type]
        return cls(name, oid, TYPE_SIZES[oid])


@dataclass(frozen=True)
class RowDescription:
    TYPE: ClassVar[bytes] = b"T"
    fields: tuple[FieldDescription, ...]

    def encode(self) -> bytes:
        body = _pack(_UINT16, len(self.fields))
        for f in self.fields:
            body += _cstring(f.name) + _pack(
                _FIELD,
                f.table_oid,
                f.column_number,
                f.type_oid,
                f.type_size,
                f.type_modifier,
                f.format,
            )
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> RowDescription:
        fields = []
        for _ in range(reader.uint16()):
            name = reader.cstring()
            table_oid, column, type_oid, size, modifier, fmt = _FIELD.unpack(reader.bytes(18))
            fields.append(FieldDescription(name, type_oid, size, modifier, fmt, table_oid, column))
        return cls(tuple(fields))


@dataclass(frozen=True)
class DataRow:
    """One row; each value is its encoded bytes, or ``None`` for NULL (length -1)."""

    TYPE: ClassVar[bytes] = b"D"
    values: tuple[bytes | None, ...]

    def encode(self) -> bytes:
        return _frame(self.TYPE, _values(self.values))

    @classmethod
    def _read(cls, reader: _Reader) -> DataRow:
        return cls(_read_values(reader))


@dataclass(frozen=True)
class CommandComplete:
    TYPE: ClassVar[bytes] = b"C"
    tag: str

    def encode(self) -> bytes:
        return _frame(self.TYPE, _cstring(self.tag))

    @classmethod
    def _read(cls, reader: _Reader) -> CommandComplete:
        return cls(reader.cstring())


@dataclass(frozen=True)
class ErrorResponse:
    """Error fields as ``(code, text)`` pairs: ``S`` severity, ``C`` SQLSTATE, ``M`` message."""

    TYPE: ClassVar[bytes] = b"E"
    fields: tuple[tuple[str, str], ...]

    @classmethod
    def of(cls, sqlstate: str, message: str, severity: str = "ERROR") -> ErrorResponse:
        return cls((("S", severity), ("V", severity), ("C", sqlstate), ("M", message)))

    @property
    def sqlstate(self) -> str | None:
        return dict(self.fields).get("C")

    @property
    def message(self) -> str | None:
        return dict(self.fields).get("M")

    def encode(self) -> bytes:
        body = b""
        for code, value in self.fields:
            body += _char(code) + _cstring(value)
        return _frame(self.TYPE, body + b"\0")

    @classmethod
    def _read(cls, reader: _Reader) -> ErrorResponse:
        fields = []
        while (code := reader.char()) != "\0":
            fields.append((code, reader.cstring()))
        return cls(tuple(fields))


@dataclass(frozen=True)
class EmptyQueryResponse(_Empty):
    TYPE: ClassVar[bytes] = b"I"


@dataclass(frozen=True)
class ParseComplete(_Empty):
    TYPE: ClassVar[bytes] = b"1"


@dataclass(frozen=True)
class BindComplete(_Empty):
    TYPE: ClassVar[bytes] = b"2"


@dataclass(frozen=True)
class CloseComplete(_Empty):
    TYPE: ClassVar[bytes] = b"3"


@dataclass(frozen=True)
class PortalSuspended(_Empty):
    """Execute stopped at its ``max_rows``; the portal has more rows."""

    TYPE: ClassVar[bytes] = b"s"


@dataclass(frozen=True)
class NoData(_Empty):
    TYPE: ClassVar[bytes] = b"n"


@dataclass(frozen=True)
class ParameterDescription:
    TYPE: ClassVar[bytes] = b"t"
    type_oids: tuple[int, ...]

    def encode(self) -> bytes:
        return _frame(self.TYPE, _int_list(_UINT32, self.type_oids))

    @classmethod
    def _read(cls, reader: _Reader) -> ParameterDescription:
        return cls(_read_oids(reader))


StartupPhaseMessage = StartupMessage | SSLRequest | GSSENCRequest | CancelRequest
FrontendMessage = Query | Parse | Bind | Describe | Execute | Close | Sync | Flush | Terminate
BackendMessage = (
    AuthenticationOk
    | NegotiateProtocolVersion
    | ParameterStatus
    | BackendKeyData
    | ReadyForQuery
    | RowDescription
    | DataRow
    | CommandComplete
    | ErrorResponse
    | EmptyQueryResponse
    | ParseComplete
    | BindComplete
    | CloseComplete
    | PortalSuspended
    | NoData
    | ParameterDescription
)

_FRONTEND = {
    m.TYPE: m for m in (Query, Parse, Bind, Describe, Execute, Close, Sync, Flush, Terminate)
}
_BACKEND = {
    m.TYPE: m
    for m in (
        AuthenticationOk,
        NegotiateProtocolVersion,
        ParameterStatus,
        BackendKeyData,
        ReadyForQuery,
        RowDescription,
        DataRow,
        CommandComplete,
        ErrorResponse,
        EmptyQueryResponse,
        ParseComplete,
        BindComplete,
        CloseComplete,
        PortalSuspended,
        NoData,
        ParameterDescription,
    )
}


def _complete_length(buffer: bytes | bytearray | memoryview, offset: int, limit: int) -> int | None:
    """Return the frame's length field, or ``None`` if the frame is not all in the buffer."""
    if len(buffer) < offset + 4:
        return None
    length = _INT32.unpack_from(buffer, offset)[0]
    if not 4 <= length <= limit:
        raise ProtocolError(f"Invalid message length {length}")
    if len(buffer) < offset + length:
        return None
    return length


def _read_startup(reader: _Reader) -> StartupPhaseMessage:
    code = reader.uint32()
    if code == SSL_REQUEST_CODE:
        return SSLRequest()
    if code == GSSENC_REQUEST_CODE:
        return GSSENCRequest()
    if code == CANCEL_REQUEST_CODE:
        return CancelRequest(reader.uint32(), reader.uint32())
    major, minor = code >> 16, code & 0xFFFF
    if major != PROTOCOL_MAJOR:
        raise ProtocolError(f"Unsupported protocol version {major}.{minor}")
    parameters = []
    while (name := reader.cstring()) != "":
        parameters.append((name, reader.cstring()))
    return StartupMessage(tuple(parameters), minor)


def _read_body(read, body: bytes, name: str, consumed: int):
    """Read a whole frame's body, recording the frame size on any error."""
    reader = _Reader(body, name)
    try:
        message = read(reader)
        reader.done()
    except ProtocolError as error:
        error.consumed = consumed
        raise
    return message


def decode_startup(
    buffer: bytes | bytearray | memoryview,
) -> tuple[StartupPhaseMessage, int] | None:
    """Decode the first message a client sends, which has no type byte."""
    length = _complete_length(buffer, 0, MAX_STARTUP_LENGTH)
    if length is None:
        return None
    return _read_body(_read_startup, bytes(buffer[4:length]), "Startup", length), length


def _decode_typed(buffer, table: dict, direction: str):
    if not buffer:
        return None
    type_byte = bytes(buffer[:1])
    message_type = table.get(type_byte)
    if message_type is None:
        raise ProtocolError(f"Unknown {direction} message type {type_byte!r}")
    if table is _BACKEND:
        limit = _MAX_INT32  # a client trusts its server, and a row can be any size
    elif message_type in (Query, Parse, Bind):
        limit = MAX_LARGE_MESSAGE_LENGTH
    else:
        limit = MAX_SMALL_MESSAGE_LENGTH
    length = _complete_length(buffer, 1, limit)
    if length is None:
        return None
    consumed = 1 + length
    body = bytes(buffer[5:consumed])
    return _read_body(message_type._read, body, message_type.__name__, consumed), consumed


def decode_frontend(buffer: bytes | bytearray | memoryview) -> tuple[FrontendMessage, int] | None:
    """Decode one client message after startup, or ``None`` if more data is needed."""
    return _decode_typed(buffer, _FRONTEND, "frontend")


def decode_backend(buffer: bytes | bytearray | memoryview) -> tuple[BackendMessage, int] | None:
    """Decode one server message, or ``None`` if more data is needed."""
    return _decode_typed(buffer, _BACKEND, "backend")
