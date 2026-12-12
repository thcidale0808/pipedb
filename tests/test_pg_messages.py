"""Byte fixtures are written out by hand from the Postgres docs' "Message Formats" page."""

import pytest

from pipedb.core.types import ColumnType
from pipedb.pg.messages import (
    AuthenticationOk,
    BackendKeyData,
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
    decode_backend,
    decode_frontend,
    decode_startup,
)

STARTUP = [
    (
        StartupMessage((("user", "pg"), ("database", "db"))),
        b"\x00\x00\x00\x1d"  # length 29
        b"\x00\x03\x00\x00"  # protocol 3.0
        b"user\x00pg\x00database\x00db\x00\x00",
    ),
    (
        StartupMessage((("user", "pg"),), minor_version=2),
        b"\x00\x00\x00\x11\x00\x03\x00\x02user\x00pg\x00\x00",
    ),
    (SSLRequest(), b"\x00\x00\x00\x08\x04\xd2\x16\x2f"),
    (GSSENCRequest(), b"\x00\x00\x00\x08\x04\xd2\x16\x30"),
    (
        CancelRequest(7, 9),
        b"\x00\x00\x00\x10\x04\xd2\x16\x2e\x00\x00\x00\x07\x00\x00\x00\x09",
    ),
    (
        CancelRequest(7, 2**32 - 1),
        b"\x00\x00\x00\x10\x04\xd2\x16\x2e\x00\x00\x00\x07\xff\xff\xff\xff",
    ),
]

FRONTEND = [
    (Query("SELECT 1"), b"Q\x00\x00\x00\x0dSELECT 1\x00"),
    (
        Parse("s1", "SELECT $1", (20,)),
        b"P\x00\x00\x00\x17s1\x00SELECT $1\x00\x00\x01\x00\x00\x00\x14",
    ),
    (Parse("", "SELECT 1"), b"P\x00\x00\x00\x10\x00SELECT 1\x00\x00\x00"),
    (
        Bind("p1", "s1", (b"42", None), (0,), (0,)),
        b"B\x00\x00\x00\x1e"
        b"p1\x00s1\x00"
        b"\x00\x01\x00\x00"  # one parameter format: text
        b"\x00\x02"  # two parameter values
        b"\x00\x00\x00\x0242"
        b"\xff\xff\xff\xff"  # NULL
        b"\x00\x01\x00\x00",  # one result format: text
    ),
    (Describe("S", "s1"), b"D\x00\x00\x00\x08Ss1\x00"),
    (Describe("P"), b"D\x00\x00\x00\x06P\x00"),
    (Execute("", 0), b"E\x00\x00\x00\x09\x00\x00\x00\x00\x00"),
    (Execute("p1", 10), b"E\x00\x00\x00\x0bp1\x00\x00\x00\x00\x0a"),
    (Close("P", "p1"), b"C\x00\x00\x00\x08Pp1\x00"),
    (Sync(), b"S\x00\x00\x00\x04"),
    (Flush(), b"H\x00\x00\x00\x04"),
    (Terminate(), b"X\x00\x00\x00\x04"),
]

BACKEND = [
    (AuthenticationOk(), b"R\x00\x00\x00\x08\x00\x00\x00\x00"),
    (
        ParameterStatus("client_encoding", "UTF8"),
        b"S\x00\x00\x00\x19client_encoding\x00UTF8\x00",
    ),
    (BackendKeyData(1234, 5678), b"K\x00\x00\x00\x0c\x00\x00\x04\xd2\x00\x00\x16\x2e"),
    (BackendKeyData(1, 2**31), b"K\x00\x00\x00\x0c\x00\x00\x00\x01\x80\x00\x00\x00"),
    (
        NegotiateProtocolVersion(196608, ("_pq_.x",)),
        b"v\x00\x00\x00\x13\x00\x03\x00\x00\x00\x00\x00\x01_pq_.x\x00",
    ),
    (ReadyForQuery("I"), b"Z\x00\x00\x00\x05I"),
    (ReadyForQuery("E"), b"Z\x00\x00\x00\x05E"),
    (
        RowDescription(
            (
                FieldDescription("id", 20, 8),
                FieldDescription("name", 25, -1, -1, 0, 16384, 2),
            )
        ),
        b"T\x00\x00\x00\x32\x00\x02"
        b"id\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x14\x00\x08\xff\xff\xff\xff\x00\x00"
        b"name\x00\x00\x00\x40\x00\x00\x02\x00\x00\x00\x19\xff\xff\xff\xff\xff\xff\x00\x00",
    ),
    (
        DataRow((b"1", None, b"")),
        b"D\x00\x00\x00\x13\x00\x03"
        b"\x00\x00\x00\x011"
        b"\xff\xff\xff\xff"  # NULL is length -1
        b"\x00\x00\x00\x00",  # empty string is length 0
    ),
    (CommandComplete("SELECT 3"), b"C\x00\x00\x00\x0dSELECT 3\x00"),
    (CommandComplete("INSERT 0 2"), b"C\x00\x00\x00\x0fINSERT 0 2\x00"),
    (
        ErrorResponse((("S", "ERROR"), ("C", "42601"), ("M", "syntax error"))),
        b"E\x00\x00\x00\x21SERROR\x00C42601\x00Msyntax error\x00\x00",
    ),
    (EmptyQueryResponse(), b"I\x00\x00\x00\x04"),
    (ParseComplete(), b"1\x00\x00\x00\x04"),
    (BindComplete(), b"2\x00\x00\x00\x04"),
    (CloseComplete(), b"3\x00\x00\x00\x04"),
    (PortalSuspended(), b"s\x00\x00\x00\x04"),
    (NoData(), b"n\x00\x00\x00\x04"),
    (
        ParameterDescription((20, 701)),
        b"t\x00\x00\x00\x0e\x00\x02\x00\x00\x00\x14\x00\x00\x02\xbd",
    ),
    (ParameterDescription((2**32 - 1,)), b"t\x00\x00\x00\x0a\x00\x01\xff\xff\xff\xff"),
]

CASES = (
    [(decode_startup, m, raw) for m, raw in STARTUP]
    + [(decode_frontend, m, raw) for m, raw in FRONTEND]
    + [(decode_backend, m, raw) for m, raw in BACKEND]
)
IDS = [f"{type(m).__name__}-{i}" for i, (_, m, _) in enumerate(CASES)]


@pytest.mark.parametrize(("decode", "message", "raw"), CASES, ids=IDS)
def test_round_trip(decode, message, raw):
    assert message.encode() == raw
    assert decode(raw) == (message, len(raw))


@pytest.mark.parametrize(("decode", "message", "raw"), CASES, ids=IDS)
def test_truncated_frame_needs_more_data(decode, message, raw):
    for size in range(len(raw)):
        assert decode(raw[:size]) is None
        assert decode(bytearray(raw[:size])) is None


@pytest.mark.parametrize(("decode", "message", "raw"), CASES, ids=IDS)
def test_decode_consumes_one_frame(decode, message, raw):
    assert decode(memoryview(raw + raw)) == (message, len(raw))


def test_null_encodes_as_minus_one():
    assert DataRow((None,)).encode() == b"D\x00\x00\x00\x0a\x00\x01\xff\xff\xff\xff"


def test_field_for_column_uses_postgres_oids():
    assert [FieldDescription.for_column("c", t).type_oid for t in ColumnType] == [20, 701, 25, 16]
    assert FieldDescription.for_column("x", ColumnType.INT) == FieldDescription("x", 20, 8)
    assert FieldDescription.for_column("x", ColumnType.STR).type_size == -1
    assert FieldDescription.for_column("x", ColumnType.BOOL).type_size == 1


def test_error_response_helpers():
    error = ErrorResponse.of("42601", "syntax error")
    assert error.sqlstate == "42601"
    assert error.message == "syntax error"
    assert decode_backend(error.encode()) == (error, len(error.encode()))


def test_frontend_and_backend_share_type_bytes():
    assert decode_frontend(b"D\x00\x00\x00\x06P\x00")[0] == Describe("P")
    assert decode_backend(b"D\x00\x00\x00\x06\x00\x00")[0] == DataRow(())


def test_messages_are_hashable():
    assert len({message for _, message, _ in CASES}) == len(CASES)


@pytest.mark.parametrize(
    ("decode", "raw"),
    [
        (decode_frontend, b"Q\x00\x00\x00\x08abcd"),  # unterminated string
        (decode_frontend, b"S\x00\x00\x00\x05x"),  # trailing bytes
        (decode_frontend, b"D\x00\x00\x00\x06X\x00"),  # unknown describe kind
        (decode_frontend, b"Q\x00\x00\x00\x06\xff\x00"),  # not UTF-8
        # Bind: 2 parameter formats for 3 parameters
        (
            decode_frontend,
            b"B\x00\x00\x00\x1c\x00\x00\x00\x02\x00\x00\x00\x00\x00\x03"
            + b"\xff" * 12
            + b"\x00\x00",
        ),
        # Bind: parameter format 2, then result format 2
        (decode_frontend, b"B\x00\x00\x00\x0e\x00\x00\x00\x01\x00\x02\x00\x00\x00\x00"),
        (decode_frontend, b"B\x00\x00\x00\x0e\x00\x00\x00\x00\x00\x00\x00\x01\x00\x02"),
        (decode_backend, b"R\x00\x00\x00\x08\x00\x00\x00\x03"),  # cleartext password
        (decode_backend, b"Z\x00\x00\x00\x05Q"),  # unknown status
        (decode_backend, b"D\x00\x00\x00\x0a\x00\x01\xff\xff\xff\xfe"),  # length -2
        (decode_backend, b"D\x00\x00\x00\x0a\x00\x01\x00\x00\x00\x05"),  # value past end
        (decode_backend, b"D\x00\x00\x00\x06\xff\xff"),  # 65535 values, none present
        (decode_backend, b"T\x00\x00\x00\x06\xff\xff"),  # 65535 fields, none present
        (decode_backend, b"E\x00\x00\x00\x08\xe9x\x00\x00"),  # non-ASCII field code
        (decode_startup, b"\x00\x00\x00\x08\x00\x02\x00\x00"),  # protocol 2.0
    ],
)
def test_malformed_complete_frame_reports_its_size(decode, raw):
    with pytest.raises(ProtocolError) as caught:
        decode(raw + b"next")
    assert caught.value.consumed == len(raw)


def test_decoding_continues_after_a_bad_frame():
    buffer = b"Q\x00\x00\x00\x06\xff\x00" + Sync().encode()
    with pytest.raises(ProtocolError) as caught:
        decode_frontend(buffer)
    assert decode_frontend(buffer[caught.value.consumed :]) == (Sync(), 5)


@pytest.mark.parametrize(
    ("decode", "raw"),
    [
        (decode_frontend, b"?"),  # unknown type, before its length arrives
        (decode_backend, b"?"),
        (decode_frontend, b"Q\x00\x00\x00\x03"),  # length below 4
        (decode_frontend, b"Q\x04\x00\x00\x01"),  # one above 64 MiB
        (decode_frontend, b"S\x00\x00\x27\x11"),  # 10001 for a small message
        (decode_startup, b"\x00\x00\x27\x15"),  # 10005
        (decode_startup, b"GET / HTTP/1.1\r\n"),
    ],
)
def test_unframeable_input_is_fatal_at_once(decode, raw):
    with pytest.raises(ProtocolError) as caught:
        decode(raw)
    assert caught.value.consumed is None


def test_largest_allowed_lengths_need_more_data():
    assert decode_frontend(b"Q\x04\x00\x00\x00") is None
    assert decode_frontend(b"S\x00\x00\x27\x10") is None
    assert decode_startup(b"\x00\x00\x27\x14") is None
    assert decode_backend(b"D\x7f\xff\xff\xff") is None


@pytest.mark.parametrize(
    ("decode", "message"),
    [
        (decode_frontend, Bind("", "", (None,) * 65535, (0,) * 65535, (1,) * 65535)),
        (decode_frontend, Parse("", "", (2**32 - 1,) * 65535)),
        (decode_backend, DataRow((b"x",) * 65535)),
        (decode_backend, RowDescription((FieldDescription("c", 2**31, table_oid=2**31),) * 40000)),
    ],
    ids=["Bind", "Parse", "DataRow", "RowDescription"],
)
def test_large_counts_and_oids_round_trip(decode, message):
    raw = message.encode()
    assert decode(raw) == (message, len(raw))


@pytest.mark.parametrize(
    "message",
    [
        Query("a\0b"),
        Query("\ud800"),  # lone surrogate
        DataRow((None,) * 65536),
        RowDescription((FieldDescription("c", 25),) * 65536),
        ParameterDescription((2**32,)),
        ParameterDescription((-1,)),
        BackendKeyData(1, 2**100),
        StartupMessage(minor_version=2**16),
        ErrorResponse((("é", "x"),)),
        ErrorResponse((("", "x"),)),
        Describe("é"),
        ReadyForQuery("é"),
    ],
    ids=lambda message: type(message).__name__,
)
def test_encode_rejects_values_that_do_not_fit(message):
    with pytest.raises(ProtocolError):
        message.encode()
