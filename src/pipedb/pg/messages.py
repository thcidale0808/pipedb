"""Encode and decode Postgres protocol v3 messages, with no sockets.

Every message is a frozen dataclass with an ``encode()`` method that returns its
bytes on the wire. The three ``decode_*`` functions read one message from the
front of a buffer and return ``(message, bytes_consumed)``, or ``None`` when the
buffer does not yet hold a whole frame (needs more data). A complete frame that
is malformed raises ``ProtocolError``.

Frontend and backend messages reuse type bytes with different meanings (``D`` is
Describe from the client and DataRow from the server), so each direction has its
own decoder. The first client message has no type byte and uses
``decode_startup``.

Format reference: https://www.postgresql.org/docs/current/protocol-message-formats.html
"""

from __future__ import annotations

from dataclasses import dataclass, field
from struct import Struct
from typing import ClassVar, Literal

from pipedb.core.types import ColumnType
from pipedb.errors import PipeDBError

PROTOCOL_VERSION = 196608  # 3.0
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

_INT16 = Struct("!h")
_INT32 = Struct("!i")
_HEADER = Struct("!ci")
_FIELD = Struct("!ihihih")


class ProtocolError(PipeDBError):
    """A complete frame does not follow the protocol."""

    code = "PROTOCOL_VIOLATION"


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

    def byte(self) -> str:
        return chr(self._take(1)[0])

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


def _cstring(value: str) -> bytes:
    encoded = value.encode("utf-8")
    if b"\0" in encoded:
        raise ProtocolError("Protocol strings cannot contain NUL")
    return encoded + b"\0"


def _frame(type_byte: bytes, body: bytes = b"") -> bytes:
    return _HEADER.pack(type_byte, len(body) + 4) + body


def _untyped_frame(body: bytes) -> bytes:
    return _INT32.pack(len(body) + 4) + body


def _int16_list(values: tuple[int, ...]) -> bytes:
    return _INT16.pack(len(values)) + b"".join(_INT16.pack(v) for v in values)


def _int32_list(values: tuple[int, ...]) -> bytes:
    return _INT16.pack(len(values)) + b"".join(_INT32.pack(v) for v in values)


def _values(values: tuple[bytes | None, ...]) -> bytes:
    parts = [_INT16.pack(len(values))]
    for value in values:
        if value is None:
            parts.append(_INT32.pack(-1))
        else:
            parts.append(_INT32.pack(len(value)) + value)
    return b"".join(parts)


def _read_values(reader: _Reader) -> tuple[bytes | None, ...]:
    values: list[bytes | None] = []
    for _ in range(reader.int16()):
        size = reader.int32()
        if size == -1:
            values.append(None)
        elif size < 0:
            raise ProtocolError(f"Invalid value length {size}")
        else:
            values.append(reader.bytes(size))
    return tuple(values)


def _read_int16_list(reader: _Reader) -> tuple[int, ...]:
    return tuple(reader.int16() for _ in range(reader.int16()))


def _read_int32_list(reader: _Reader) -> tuple[int, ...]:
    return tuple(reader.int32() for _ in range(reader.int16()))


def _read_kind(reader: _Reader) -> Literal["S", "P"]:
    kind = reader.byte()
    if kind not in ("S", "P"):
        raise ProtocolError(f"Unknown target kind {kind!r}; expected 'S' or 'P'")
    return kind


# Startup-phase messages (no type byte).


@dataclass(frozen=True)
class StartupMessage:
    parameters: dict[str, str] = field(default_factory=dict)

    def encode(self) -> bytes:
        body = _INT32.pack(PROTOCOL_VERSION)
        for name, value in self.parameters.items():
            body += _cstring(name) + _cstring(value)
        return _untyped_frame(body + b"\0")


@dataclass(frozen=True)
class SSLRequest:
    def encode(self) -> bytes:
        return _untyped_frame(_INT32.pack(SSL_REQUEST_CODE))


@dataclass(frozen=True)
class GSSENCRequest:
    def encode(self) -> bytes:
        return _untyped_frame(_INT32.pack(GSSENC_REQUEST_CODE))


@dataclass(frozen=True)
class CancelRequest:
    process_id: int
    secret_key: int

    def encode(self) -> bytes:
        body = _INT32.pack(CANCEL_REQUEST_CODE)
        return _untyped_frame(body + _INT32.pack(self.process_id) + _INT32.pack(self.secret_key))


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
        body = _cstring(self.statement) + _cstring(self.query) + _int32_list(self.param_types)
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> Parse:
        return cls(reader.cstring(), reader.cstring(), _read_int32_list(reader))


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
            + _int16_list(self.param_formats)
            + _values(self.params)
            + _int16_list(self.result_formats)
        )
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> Bind:
        portal = reader.cstring()
        statement = reader.cstring()
        param_formats = _read_int16_list(reader)
        params = _read_values(reader)
        result_formats = _read_int16_list(reader)
        return cls(portal, statement, params, param_formats, result_formats)


@dataclass(frozen=True)
class Describe:
    TYPE: ClassVar[bytes] = b"D"
    kind: Literal["S", "P"]
    name: str = ""

    def encode(self) -> bytes:
        return _frame(self.TYPE, self.kind.encode("ascii") + _cstring(self.name))

    @classmethod
    def _read(cls, reader: _Reader) -> Describe:
        return cls(_read_kind(reader), reader.cstring())


@dataclass(frozen=True)
class Execute:
    TYPE: ClassVar[bytes] = b"E"
    portal: str = ""
    max_rows: int = 0

    def encode(self) -> bytes:
        return _frame(self.TYPE, _cstring(self.portal) + _INT32.pack(self.max_rows))

    @classmethod
    def _read(cls, reader: _Reader) -> Execute:
        return cls(reader.cstring(), reader.int32())


@dataclass(frozen=True)
class Close:
    TYPE: ClassVar[bytes] = b"C"
    kind: Literal["S", "P"]
    name: str = ""

    def encode(self) -> bytes:
        return _frame(self.TYPE, self.kind.encode("ascii") + _cstring(self.name))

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
        return _frame(self.TYPE, _INT32.pack(0))

    @classmethod
    def _read(cls, reader: _Reader) -> AuthenticationOk:
        method = reader.int32()
        if method != 0:
            raise ProtocolError(f"Unsupported authentication request {method}")
        return cls()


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
        return _frame(self.TYPE, _INT32.pack(self.process_id) + _INT32.pack(self.secret_key))

    @classmethod
    def _read(cls, reader: _Reader) -> BackendKeyData:
        return cls(reader.int32(), reader.int32())


@dataclass(frozen=True)
class ReadyForQuery:
    TYPE: ClassVar[bytes] = b"Z"
    status: Literal["I", "T", "E"] = "I"

    def encode(self) -> bytes:
        return _frame(self.TYPE, self.status.encode("ascii"))

    @classmethod
    def _read(cls, reader: _Reader) -> ReadyForQuery:
        status = reader.byte()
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
        body = _INT16.pack(len(self.fields))
        for f in self.fields:
            body += _cstring(f.name) + _FIELD.pack(
                f.table_oid, f.column_number, f.type_oid, f.type_size, f.type_modifier, f.format
            )
        return _frame(self.TYPE, body)

    @classmethod
    def _read(cls, reader: _Reader) -> RowDescription:
        fields = []
        for _ in range(reader.int16()):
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
    """Error fields keyed by their one-letter code: ``S`` severity, ``C`` SQLSTATE, ``M`` text."""

    TYPE: ClassVar[bytes] = b"E"
    fields: dict[str, str]

    @classmethod
    def of(cls, sqlstate: str, message: str, severity: str = "ERROR") -> ErrorResponse:
        return cls({"S": severity, "V": severity, "C": sqlstate, "M": message})

    @property
    def sqlstate(self) -> str | None:
        return self.fields.get("C")

    @property
    def message(self) -> str | None:
        return self.fields.get("M")

    def encode(self) -> bytes:
        body = b""
        for code, value in self.fields.items():
            if len(code) != 1 or code == "\0":
                raise ProtocolError(f"Invalid error field code {code!r}")
            body += code.encode("ascii") + _cstring(value)
        return _frame(self.TYPE, body + b"\0")

    @classmethod
    def _read(cls, reader: _Reader) -> ErrorResponse:
        fields = {}
        while (code := reader.byte()) != "\0":
            fields[code] = reader.cstring()
        return cls(fields)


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
class NoData(_Empty):
    TYPE: ClassVar[bytes] = b"n"


@dataclass(frozen=True)
class ParameterDescription:
    TYPE: ClassVar[bytes] = b"t"
    type_oids: tuple[int, ...]

    def encode(self) -> bytes:
        return _frame(self.TYPE, _int32_list(self.type_oids))

    @classmethod
    def _read(cls, reader: _Reader) -> ParameterDescription:
        return cls(_read_int32_list(reader))


StartupPhaseMessage = StartupMessage | SSLRequest | GSSENCRequest | CancelRequest
FrontendMessage = Query | Parse | Bind | Describe | Execute | Close | Sync | Flush | Terminate
BackendMessage = (
    AuthenticationOk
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
        NoData,
        ParameterDescription,
    )
}


def _complete_length(buffer: bytes | bytearray | memoryview, offset: int) -> int | None:
    """Return the frame's length field, or ``None`` if the frame is not all in the buffer."""
    if len(buffer) < offset + 4:
        return None
    length = _INT32.unpack_from(buffer, offset)[0]
    if length < 4:
        raise ProtocolError(f"Invalid message length {length}")
    if len(buffer) < offset + length:
        return None
    return length


def decode_startup(
    buffer: bytes | bytearray | memoryview,
) -> tuple[StartupPhaseMessage, int] | None:
    """Decode the first message a client sends, which has no type byte."""
    length = _complete_length(buffer, 0)
    if length is None:
        return None
    reader = _Reader(bytes(buffer[4:length]), "Startup")
    code = reader.int32()
    if code == SSL_REQUEST_CODE:
        message: StartupPhaseMessage = SSLRequest()
    elif code == GSSENC_REQUEST_CODE:
        message = GSSENCRequest()
    elif code == CANCEL_REQUEST_CODE:
        message = CancelRequest(reader.int32(), reader.int32())
    elif code == PROTOCOL_VERSION:
        parameters = {}
        while (name := reader.cstring()) != "":
            parameters[name] = reader.cstring()
        message = StartupMessage(parameters)
    else:
        raise ProtocolError(f"Unsupported protocol version {code >> 16}.{code & 0xFFFF}")
    reader.done()
    return message, length


def _decode_typed(buffer, table: dict, direction: str):
    if not buffer:
        return None
    length = _complete_length(buffer, 1)
    if length is None:
        return None
    type_byte = bytes(buffer[:1])
    message_type = table.get(type_byte)
    if message_type is None:
        raise ProtocolError(f"Unknown {direction} message type {type_byte!r}")
    reader = _Reader(bytes(buffer[5 : 1 + length]), message_type.__name__)
    message = message_type._read(reader)
    reader.done()
    return message, 1 + length


def decode_frontend(buffer: bytes | bytearray | memoryview) -> tuple[FrontendMessage, int] | None:
    """Decode one client message after startup, or ``None`` if more data is needed."""
    return _decode_typed(buffer, _FRONTEND, "frontend")


def decode_backend(buffer: bytes | bytearray | memoryview) -> tuple[BackendMessage, int] | None:
    """Decode one server message, or ``None`` if more data is needed."""
    return _decode_typed(buffer, _BACKEND, "backend")
