//! Encoding and decoding the wire protocol's messages, byte for byte.

use std::collections::HashSet;

use pipedb::core::python::PyRepr;
use pipedb::pg::messages::{
    BackendMessage as B, Bind, ErrorResponse, FieldDescription, FrontendMessage as F, Parse,
    ProtocolError, Repr, StartupPhaseMessage as S, Status, Target,
};
use pipedb::types::ColumnType;

#[derive(Debug, Clone, Copy)]
enum Direction {
    Startup,
    Frontend,
    Backend,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Message {
    Startup(S),
    Frontend(F),
    Backend(B),
}

impl Message {
    fn encode(&self) -> Result<Vec<u8>, ProtocolError> {
        match self {
            Self::Startup(m) => m.encode(),
            Self::Frontend(m) => m.encode(),
            Self::Backend(m) => m.encode(),
        }
    }

    fn direction(&self) -> Direction {
        match self {
            Self::Startup(_) => Direction::Startup,
            Self::Frontend(_) => Direction::Frontend,
            Self::Backend(_) => Direction::Backend,
        }
    }
}

impl Direction {
    fn decode(self, raw: &[u8]) -> Result<Option<(Message, usize)>, ProtocolError> {
        Ok(match self {
            Self::Startup => S::decode(raw)?.map(|(m, n)| (Message::Startup(m), n)),
            Self::Frontend => F::decode(raw)?.map(|(m, n)| (Message::Frontend(m), n)),
            Self::Backend => B::decode(raw)?.map(|(m, n)| (Message::Backend(m), n)),
        })
    }
}

fn text(value: &str) -> String {
    value.to_owned()
}

fn value(value: &[u8]) -> Option<Vec<u8>> {
    Some(value.to_vec())
}

fn startup(parameters: &[(&str, &str)], minor_version: u16) -> Message {
    let parameters = parameters.iter().map(|(n, v)| (text(n), text(v))).collect();
    Message::Startup(S::Startup {
        parameters,
        minor_version,
    })
}

fn cases() -> Vec<(Message, &'static [u8])> {
    use Message::{Backend, Frontend, Startup};

    let cancel = |secret_key| {
        Startup(S::CancelRequest {
            process_id: 7,
            secret_key,
        })
    };
    let parse = |statement, query, param_types: &[u32]| {
        Frontend(F::Parse(Parse {
            statement: text(statement),
            query: text(query),
            param_types: param_types.to_vec(),
        }))
    };
    let execute = |portal, max_rows| {
        Frontend(F::Execute {
            portal: text(portal),
            max_rows,
        })
    };
    let status = |name, v| {
        Backend(B::ParameterStatus {
            name: text(name),
            value: text(v),
        })
    };
    let key = |process_id, secret_key| {
        Backend(B::BackendKeyData {
            process_id,
            secret_key,
        })
    };
    let complete = |tag| Backend(B::CommandComplete(text(tag)));
    let mut name = FieldDescription::new("name", 25, -1);
    (name.table_oid, name.column_number) = (16384, 2);

    vec![
        (
            startup(&[("user", "pg"), ("database", "db")], 0),
            b"\x00\x00\x00\x1d\x00\x03\x00\x00user\x00pg\x00database\x00db\x00\x00",
        ),
        (
            startup(&[("user", "pg")], 2),
            b"\x00\x00\x00\x11\x00\x03\x00\x02user\x00pg\x00\x00",
        ),
        (Startup(S::SslRequest), b"\x00\x00\x00\x08\x04\xd2\x16\x2f"),
        (
            Startup(S::GssEncRequest),
            b"\x00\x00\x00\x08\x04\xd2\x16\x30",
        ),
        (
            cancel(9),
            b"\x00\x00\x00\x10\x04\xd2\x16\x2e\x00\x00\x00\x07\x00\x00\x00\x09",
        ),
        (
            cancel(u32::MAX),
            b"\x00\x00\x00\x10\x04\xd2\x16\x2e\x00\x00\x00\x07\xff\xff\xff\xff",
        ),
        (
            Frontend(F::Query {
                sql: text("SELECT 1"),
            }),
            b"Q\x00\x00\x00\x0dSELECT 1\x00",
        ),
        (
            parse("s1", "SELECT $1", &[20]),
            b"P\x00\x00\x00\x17s1\x00SELECT $1\x00\x00\x01\x00\x00\x00\x14",
        ),
        (
            parse("", "SELECT 1", &[]),
            b"P\x00\x00\x00\x10\x00SELECT 1\x00\x00\x00",
        ),
        (
            Frontend(F::Bind(Bind {
                portal: text("p1"),
                statement: text("s1"),
                params: vec![value(b"42"), None],
                param_formats: vec![0],
                result_formats: vec![0],
            })),
            b"B\x00\x00\x00\x1ep1\x00s1\x00\x00\x01\x00\x00\x00\x02\x00\x00\x00\x0242\
              \xff\xff\xff\xff\x00\x01\x00\x00",
        ),
        (
            Frontend(F::Describe {
                kind: Target::Statement,
                name: text("s1"),
            }),
            b"D\x00\x00\x00\x08Ss1\x00",
        ),
        (
            Frontend(F::Describe {
                kind: Target::Portal,
                name: text(""),
            }),
            b"D\x00\x00\x00\x06P\x00",
        ),
        (execute("", 0), b"E\x00\x00\x00\x09\x00\x00\x00\x00\x00"),
        (
            execute("p1", 10),
            b"E\x00\x00\x00\x0bp1\x00\x00\x00\x00\x0a",
        ),
        (
            Frontend(F::Close {
                kind: Target::Portal,
                name: text("p1"),
            }),
            b"C\x00\x00\x00\x08Pp1\x00",
        ),
        (Frontend(F::Sync), b"S\x00\x00\x00\x04"),
        (Frontend(F::Flush), b"H\x00\x00\x00\x04"),
        (Frontend(F::Terminate), b"X\x00\x00\x00\x04"),
        (
            Backend(B::AuthenticationOk),
            b"R\x00\x00\x00\x08\x00\x00\x00\x00",
        ),
        (
            status("client_encoding", "UTF8"),
            b"S\x00\x00\x00\x19client_encoding\x00UTF8\x00",
        ),
        (
            key(1234, 5678),
            b"K\x00\x00\x00\x0c\x00\x00\x04\xd2\x00\x00\x16\x2e",
        ),
        (
            key(1, 1 << 31),
            b"K\x00\x00\x00\x0c\x00\x00\x00\x01\x80\x00\x00\x00",
        ),
        (
            Backend(B::NegotiateProtocolVersion {
                version: 196608,
                unrecognized_options: vec![text("_pq_.x")],
            }),
            b"v\x00\x00\x00\x13\x00\x03\x00\x00\x00\x00\x00\x01_pq_.x\x00",
        ),
        (
            Backend(B::ReadyForQuery(Status::Idle)),
            b"Z\x00\x00\x00\x05I",
        ),
        (
            Backend(B::ReadyForQuery(Status::Failed)),
            b"Z\x00\x00\x00\x05E",
        ),
        (
            Backend(B::RowDescription(vec![
                FieldDescription::new("id", 20, 8),
                name,
            ])),
            b"T\x00\x00\x00\x32\x00\x02\
              id\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x14\x00\x08\xff\xff\xff\xff\x00\x00\
              name\x00\x00\x00\x40\x00\x00\x02\x00\x00\x00\x19\xff\xff\xff\xff\xff\xff\x00\x00",
        ),
        (
            Backend(B::DataRow(vec![value(b"1"), None, value(b"")])),
            b"D\x00\x00\x00\x13\x00\x03\x00\x00\x00\x011\xff\xff\xff\xff\x00\x00\x00\x00",
        ),
        (complete("SELECT 3"), b"C\x00\x00\x00\x0dSELECT 3\x00"),
        (complete("INSERT 0 2"), b"C\x00\x00\x00\x0fINSERT 0 2\x00"),
        (
            Backend(B::ErrorResponse(ErrorResponse {
                fields: vec![
                    ('S', text("ERROR")),
                    ('C', text("42601")),
                    ('M', text("syntax error")),
                ],
            })),
            b"E\x00\x00\x00\x21SERROR\x00C42601\x00Msyntax error\x00\x00",
        ),
        (Backend(B::EmptyQueryResponse), b"I\x00\x00\x00\x04"),
        (Backend(B::ParseComplete), b"1\x00\x00\x00\x04"),
        (Backend(B::BindComplete), b"2\x00\x00\x00\x04"),
        (Backend(B::CloseComplete), b"3\x00\x00\x00\x04"),
        (Backend(B::PortalSuspended), b"s\x00\x00\x00\x04"),
        (Backend(B::NoData), b"n\x00\x00\x00\x04"),
        (
            Backend(B::ParameterDescription(vec![20, 701])),
            b"t\x00\x00\x00\x0e\x00\x02\x00\x00\x00\x14\x00\x00\x02\xbd",
        ),
        (
            Backend(B::ParameterDescription(vec![u32::MAX])),
            b"t\x00\x00\x00\x0a\x00\x01\xff\xff\xff\xff",
        ),
    ]
}

#[test]
fn round_trip() {
    for (message, raw) in cases() {
        assert_eq!(message.encode().unwrap(), raw, "{message:?}");
        assert_eq!(
            message.direction().decode(raw).unwrap(),
            Some((message, raw.len()))
        );
    }
}

#[test]
fn truncated_frame_needs_more_data() {
    for (message, raw) in cases() {
        for size in 0..raw.len() {
            assert_eq!(
                message.direction().decode(&raw[..size]).unwrap(),
                None,
                "{message:?}"
            );
        }
    }
}

#[test]
fn decode_consumes_one_frame() {
    for (message, raw) in cases() {
        let twice = [raw, raw].concat();
        assert_eq!(
            message.direction().decode(&twice).unwrap(),
            Some((message, raw.len()))
        );
    }
}

#[test]
fn messages_are_hashable() {
    let cases = cases();
    assert_eq!(
        cases.iter().map(|(m, _)| m).collect::<HashSet<_>>().len(),
        cases.len()
    );
}

#[test]
fn field_for_column_uses_postgres_oids() {
    use ColumnType::{Bool, Float, Int, Str};

    let oids = [Int, Float, Str, Bool].map(|t| FieldDescription::for_column("c", t).type_oid);
    assert_eq!(oids, [20, 701, 25, 16]);
    assert_eq!(
        FieldDescription::for_column("x", Int),
        FieldDescription::new("x", 20, 8)
    );
    assert_eq!(FieldDescription::for_column("x", Str).type_size, -1);
    assert_eq!(FieldDescription::for_column("x", Bool).type_size, 1);
}

#[test]
fn error_response_helpers() {
    let error = ErrorResponse::of("42601", "syntax error", "ERROR");
    assert_eq!(error.sqlstate(), Some("42601"));
    assert_eq!(error.message(), Some("syntax error"));
    let message = B::ErrorResponse(error);
    let raw = message.encode().unwrap();
    assert_eq!(B::decode(&raw).unwrap(), Some((message, raw.len())));
}

#[test]
fn frontend_and_backend_share_type_bytes() {
    let (frontend, _) = F::decode(b"D\x00\x00\x00\x06P\x00").unwrap().unwrap();
    assert_eq!(
        frontend,
        F::Describe {
            kind: Target::Portal,
            name: text("")
        }
    );
    let (backend, _) = B::decode(b"D\x00\x00\x00\x06\x00\x00").unwrap().unwrap();
    assert_eq!(backend, B::DataRow(vec![]));
}

#[test]
fn malformed_complete_frame_reports_its_size() {
    use Direction::{Backend, Frontend, Startup};

    let many_formats = [
        &b"B\x00\x00\x00\x1c\x00\x00\x00\x02\x00\x00\x00\x00\x00\x03"[..],
        &[0xff; 12],
        b"\x00\x00",
    ]
    .concat();
    let cases: [(Direction, &[u8], &str); 15] = [
        (
            Frontend,
            b"Q\x00\x00\x00\x08abcd",
            "Query message has an unterminated string",
        ),
        (
            Frontend,
            b"S\x00\x00\x00\x05x",
            "Sync message has trailing bytes",
        ),
        (
            Frontend,
            b"D\x00\x00\x00\x06X\x00",
            "Unknown target kind 'X'; expected 'S' or 'P'",
        ),
        (
            Frontend,
            b"Q\x00\x00\x00\x06\xff\x00",
            "Query message has a string that is not UTF-8",
        ),
        (
            Frontend,
            &many_formats,
            "Bind message has 2 parameter formats but 3 parameters",
        ),
        (
            Frontend,
            b"B\x00\x00\x00\x0e\x00\x00\x00\x01\x00\x02\x00\x00\x00\x00",
            "Unknown format code 2",
        ),
        (
            Frontend,
            b"B\x00\x00\x00\x0e\x00\x00\x00\x00\x00\x00\x00\x01\x00\x02",
            "Unknown format code 2",
        ),
        (
            Backend,
            b"R\x00\x00\x00\x08\x00\x00\x00\x03",
            "Unsupported authentication request 3",
        ),
        (
            Backend,
            b"Z\x00\x00\x00\x05Q",
            "Unknown transaction status 'Q'",
        ),
        (
            Backend,
            b"D\x00\x00\x00\x0a\x00\x01\xff\xff\xff\xfe",
            "Invalid value length -2",
        ),
        (
            Backend,
            b"D\x00\x00\x00\x0a\x00\x01\x00\x00\x00\x05",
            "DataRow message is shorter than its fields",
        ),
        (
            Backend,
            b"D\x00\x00\x00\x06\xff\xff",
            "DataRow message is shorter than its fields",
        ),
        (
            Backend,
            b"T\x00\x00\x00\x06\xff\xff",
            "RowDescription message has an unterminated string",
        ),
        (
            Backend,
            b"E\x00\x00\x00\x08\xe9x\x00\x00",
            r"ErrorResponse message has a non-ASCII code b'\xe9'",
        ),
        (
            Startup,
            b"\x00\x00\x00\x08\x00\x02\x00\x00",
            "Unsupported protocol version 2.0",
        ),
    ];
    for (direction, raw, message) in cases {
        let error = direction.decode(&[raw, b"next"].concat()).unwrap_err();
        assert_eq!(
            (error.consumed, error.message.as_str()),
            (Some(raw.len()), message)
        );
    }
}

#[test]
fn decoding_continues_after_a_bad_frame() {
    let buffer = [
        &b"Q\x00\x00\x00\x06\xff\x00"[..],
        &F::Sync.encode().unwrap(),
    ]
    .concat();
    let consumed = F::decode(&buffer).unwrap_err().consumed.unwrap();
    assert_eq!(F::decode(&buffer[consumed..]).unwrap(), Some((F::Sync, 5)));
}

#[test]
fn unframeable_input_is_fatal_at_once() {
    use Direction::{Backend, Frontend, Startup};

    let cases: [(Direction, &[u8], &str); 8] = [
        (Frontend, b"?", "Unknown frontend message type b'?'"),
        (Backend, b"?", "Unknown backend message type b'?'"),
        (Frontend, b"Q\x00\x00\x00\x03", "Invalid message length 3"),
        (
            Frontend,
            b"Q\x04\x00\x00\x01",
            "Invalid message length 67108865",
        ),
        (Frontend, b"Q\xff\xff\xff\xff", "Invalid message length -1"),
        (
            Frontend,
            b"S\x00\x00\x27\x11",
            "Invalid message length 10001",
        ),
        (Startup, b"\x00\x00\x27\x15", "Invalid message length 10005"),
        (
            Startup,
            b"GET / HTTP/1.1\r\n",
            "Invalid message length 1195725856",
        ),
    ];
    for (direction, raw, message) in cases {
        let error = direction.decode(raw).unwrap_err();
        assert_eq!((error.consumed, error.message.as_str()), (None, message));
    }
}

#[test]
fn largest_allowed_lengths_need_more_data() {
    assert_eq!(F::decode(b"Q\x04\x00\x00\x00").unwrap(), None);
    assert_eq!(F::decode(b"S\x00\x00\x27\x10").unwrap(), None);
    assert_eq!(S::decode(b"\x00\x00\x27\x14").unwrap(), None);
    assert_eq!(B::decode(b"D\x7f\xff\xff\xff").unwrap(), None);
}

#[test]
fn large_counts_and_oids_round_trip() {
    let mut field = FieldDescription::new("c", 1 << 31, -1);
    field.table_oid = 1 << 31;
    let bind = Bind {
        params: vec![None; 65535],
        param_formats: vec![0; 65535],
        result_formats: vec![1; 65535],
        ..Bind::default()
    };
    let parse = Parse {
        statement: text(""),
        query: text(""),
        param_types: vec![u32::MAX; 65535],
    };
    for message in [
        Message::Frontend(F::Bind(bind)),
        Message::Frontend(F::Parse(parse)),
        Message::Backend(B::DataRow(vec![value(b"x"); 65535])),
        Message::Backend(B::RowDescription(vec![field; 40000])),
    ] {
        let raw = message.encode().unwrap();
        assert_eq!(
            message.direction().decode(&raw).unwrap(),
            Some((message, raw.len()))
        );
    }
}

/// The other cases Python rejects (surrogates, out-of-range numbers, bad target or status codes)
/// cannot be built with these types.
#[test]
fn encode_rejects_values_that_do_not_fit() {
    let error_field = |code| {
        Message::Backend(B::ErrorResponse(ErrorResponse {
            fields: vec![(code, text("x"))],
        }))
    };
    for message in [
        Message::Frontend(F::Query { sql: text("a\0b") }),
        Message::Backend(B::DataRow(vec![None; 65536])),
        Message::Backend(B::RowDescription(vec![
            FieldDescription::new("c", 25, -1);
            65536
        ])),
        error_field('é'),
        error_field('\0'),
    ] {
        assert!(message.encode().is_err());
    }

    let mut out = b"kept".to_vec();
    let error = B::DataRow(vec![None; 65536])
        .encode_into(&mut out)
        .unwrap_err();
    assert_eq!(out, b"kept");
    assert_eq!(
        error.message,
        "Value does not fit its protocol field: 'H' format requires 0 <= number <= 65535"
    );
}

#[test]
fn repr_quotes_as_python_does() {
    assert_eq!(PyRepr("s").to_string(), "'s'");
    assert_eq!(PyRepr("it's").to_string(), "\"it's\"");
    assert_eq!(PyRepr("'\"").to_string(), r#"'\'"'"#);
    assert_eq!(
        PyRepr("a\\b\t\n\r\0\x7f é").to_string(),
        r"'a\\b\t\n\r\x00\x7f é'"
    );
    assert_eq!(
        PyRepr("\u{a0}\u{ad}\u{2028}\u{e000}\u{1f600}\u{e0001}").to_string(),
        "'\\xa0\\xad\\u2028\\ue000\u{1f600}\\U000e0001'"
    );
    assert_eq!(Repr::bytes(b"'\x00A\xff"), "b\"'\\x00A\\xff\"");
}
