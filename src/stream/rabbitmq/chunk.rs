//! Decode a chunk, the unit in which RabbitMQ stores and delivers the messages of a stream.
//!
//! Each message is encoded as AMQP 1.0, whichever protocol it was published with. Its body is the
//! record.

use std::io::Read;

use flate2::Crc;
use flate2::read::GzDecoder;

use super::wire::Reader;
use crate::error::{Error, Result};

/// The magic number 5 and version 0.
const MAGIC_VERSION: u8 = 0x50;
/// The type of a chunk of messages. The others hold the broker's own data.
const USER_CHUNK: u8 = 0;

/// The format codes that start a section of an AMQP 1.0 message.
const DESCRIBED: u8 = 0x00;
const SMALL_ULONG: u8 = 0x53;
const ULONG: u8 = 0x80;
const BINARY_8: u8 = 0xa0;
const BINARY_32: u8 = 0xb0;
/// The sections of a message, from its header to its footer, and the one with binary data.
const SECTIONS: std::ops::RangeInclusive<u64> = 0x70..=0x78;
const DATA_SECTION: u64 = 0x75;

/// The body of one message.
#[derive(Debug, PartialEq)]
pub(super) struct Message {
    pub offset: u64,
    /// `None` if the message has no binary body.
    pub body: Option<Vec<u8>>,
}

/// The messages of a chunk up to the first that cannot be read, and what is wrong with that one.
#[derive(Default)]
pub(super) struct Chunk {
    pub messages: Vec<Message>,
    pub failure: Option<Error>,
}

impl Chunk {
    /// Read the messages of a chunk from the offset `from` on. A chunk is delivered whole, so it
    /// can start before the offset asked for.
    pub fn read(bytes: &[u8], from: u64) -> Self {
        let mut chunk = Self::default();
        chunk.failure = chunk.fill(bytes, from).err();
        chunk
    }

    fn fill(&mut self, bytes: &[u8], from: u64) -> Result<()> {
        let mut reader = Reader(bytes);
        let header = Header::read(&mut reader)
            .ok_or_else(|| Error::validation("cannot read a chunk: its header is cut short"))?;
        let mut offset = header.first_offset;
        let broken = |offset: u64, what: &str| {
            Error::validation(format!("cannot read the chunk at offset {offset}: {what}"))
        };
        if header.magic_version != MAGIC_VERSION {
            return Err(broken(offset, "unknown format"));
        }
        if header.kind != USER_CHUNK {
            return Ok(());
        }
        let data = reader
            .take(header.data_length)
            .ok_or_else(|| broken(offset, "cut short"))?;
        let mut crc = Crc::new();
        crc.update(data);
        if crc.sum() != header.crc {
            return Err(broken(offset, "wrong checksum"));
        }
        let mut data = Reader(data);
        for _ in 0..header.entries {
            let entry = Entry::read(&mut data).ok_or_else(|| broken(offset, "cut short"))?;
            match entry {
                Entry::Message(message) => {
                    self.push(offset, from, message)?;
                    offset += 1;
                }
                Entry::Batch(batch) => {
                    let end = offset + u64::from(batch.count);
                    if end > from {
                        let messages = batch.unpack().map_err(|what| {
                            let last = end.saturating_sub(1);
                            Error::validation(format!(
                                "cannot read the batch from offset {offset} to {last}: {what}"
                            ))
                        })?;
                        let mut messages = Reader(&messages);
                        for offset in offset..end {
                            let message = messages
                                .long_bytes()
                                .ok_or_else(|| broken(offset, "cut short"))?;
                            self.push(offset, from, message)?;
                        }
                    }
                    offset = end;
                }
            }
        }
        Ok(())
    }

    fn push(&mut self, offset: u64, from: u64, message: &[u8]) -> Result<()> {
        if offset >= from {
            let body = Self::body(message).ok_or_else(|| {
                let message = format!("bad record at offset {offset}: Message is not AMQP 1.0");
                Error::validation(message)
            })?;
            self.messages.push(Message { offset, body });
        }
        Ok(())
    }

    /// The binary body of an AMQP 1.0 message, which may be split over several sections. The
    /// outer `None` is a message that is not AMQP 1.0.
    fn body(message: &[u8]) -> Option<Option<Vec<u8>>> {
        let mut reader = Reader(message);
        let mut body = None;
        while !reader.0.is_empty() {
            if reader.u8()? != DESCRIBED {
                return None;
            }
            let section = match reader.u8()? {
                SMALL_ULONG => reader.u8()?.into(),
                ULONG => reader.u64()?,
                _ => return None,
            };
            if !SECTIONS.contains(&section) {
                return None;
            }
            let format = reader.u8()?;
            let value = Self::value(&mut reader, format)?;
            if section == DATA_SECTION {
                if !matches!(format, BINARY_8 | BINARY_32) {
                    return None;
                }
                body.get_or_insert_with(Vec::new).extend(value);
            }
        }
        Some(body)
    }

    /// The bytes of an AMQP 1.0 value, whose format code says how long it is.
    fn value<'a>(reader: &mut Reader<'a>, format: u8) -> Option<&'a [u8]> {
        let length = match format >> 4 {
            0x4 => 0,
            0x5 => 1,
            0x6 => 2,
            0x7 => 4,
            0x8 => 8,
            0x9 => 16,
            0xa | 0xc | 0xe => reader.u8()?.into(),
            0xb | 0xd | 0xf => reader.u32()? as usize,
            _ => return None,
        };
        reader.take(length)
    }
}

struct Header {
    magic_version: u8,
    kind: u8,
    /// How many messages and batches the chunk has.
    entries: u16,
    first_offset: u64,
    crc: u32,
    data_length: usize,
}

impl Header {
    fn read(reader: &mut Reader) -> Option<Self> {
        let magic_version = reader.u8()?;
        let kind = reader.u8()?;
        let entries = reader.u16()?;
        let _records = reader.u32()?;
        let _timestamp = reader.u64()?;
        let _epoch = reader.u64()?;
        let first_offset = reader.u64()?;
        let crc = reader.u32()?;
        let data_length = reader.u32()? as usize;
        let _trailer_length = reader.u32()?;
        let _reserved = reader.u32()?;
        Some(Self {
            magic_version,
            kind,
            entries,
            first_offset,
            crc,
            data_length,
        })
    }
}

enum Entry<'a> {
    Message(&'a [u8]),
    Batch(Batch<'a>),
}

impl<'a> Entry<'a> {
    fn read(reader: &mut Reader<'a>) -> Option<Self> {
        // The first bit tells a batch from the length of a message.
        if reader.0.first()? & 0x80 == 0 {
            return reader.long_bytes().map(Self::Message);
        }
        let compression = (reader.u8()? >> 4) & 0x7;
        let count = reader.u16()?;
        let unpacked_length = reader.u32()?;
        Some(Self::Batch(Batch {
            compression,
            count,
            unpacked_length,
            data: reader.long_bytes()?,
        }))
    }
}

/// Messages that their publisher packed, and maybe compressed, together.
struct Batch<'a> {
    compression: u8,
    count: u16,
    unpacked_length: u32,
    data: &'a [u8],
}

impl Batch<'_> {
    fn unpack(&self) -> std::result::Result<Vec<u8>, String> {
        match self.compression {
            0 => Ok(self.data.to_vec()),
            1 => {
                let mut unpacked = Vec::new();
                // A damaged batch cannot grow past the length it gives.
                GzDecoder::new(self.data)
                    .take(self.unpacked_length.into())
                    .read_to_end(&mut unpacked)
                    .map_err(|error| error.to_string())?;
                Ok(unpacked)
            }
            other => {
                let name = match other {
                    2 => "Snappy",
                    3 => "LZ4",
                    4 => "Zstandard",
                    _ => "unknown",
                };
                Err(format!("{name} compression is not supported"))
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::io::Write;

    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::super::wire::Writer;
    use super::*;

    pub fn data(body: &[u8]) -> Vec<u8> {
        let mut message = vec![DESCRIBED, SMALL_ULONG, 0x75, BINARY_8, body.len() as u8];
        message.extend(body);
        message
    }

    pub fn chunk(first_offset: u64, entries: &[Vec<u8>]) -> Vec<u8> {
        let data = entries.concat();
        let mut crc = Crc::new();
        crc.update(&data);
        let mut chunk = Writer::default()
            .u8(MAGIC_VERSION)
            .u8(USER_CHUNK)
            .u16(entries.len() as u16)
            .u32(0)
            .u64(0)
            .u64(1)
            .u64(first_offset)
            .u32(crc.sum())
            .u32(data.len() as u32)
            .u32(0)
            .u32(0)
            .0;
        chunk.extend(data);
        chunk
    }

    pub fn simple(message: &[u8]) -> Vec<u8> {
        Writer::default().long_bytes(message).0
    }

    fn batch(compression: u8, messages: &[Vec<u8>]) -> Vec<u8> {
        let plain: Vec<u8> = messages.iter().flat_map(|m| simple(m)).collect();
        let packed = if compression == 1 {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
            encoder.write_all(&plain).unwrap();
            encoder.finish().unwrap()
        } else {
            plain.clone()
        };
        Writer::default()
            .u8(0x80 | compression << 4)
            .u16(messages.len() as u16)
            .u32(plain.len() as u32)
            .long_bytes(&packed)
            .0
    }

    fn read(bytes: &[u8], from: u64) -> (Vec<(u64, String)>, Option<String>) {
        let chunk = Chunk::read(bytes, from);
        let messages = chunk
            .messages
            .into_iter()
            .map(|m| (m.offset, String::from_utf8(m.body.unwrap()).unwrap()));
        (messages.collect(), chunk.failure.map(|e| e.message))
    }

    fn numbered(offsets: std::ops::Range<u64>) -> Vec<(u64, String)> {
        offsets.map(|n| (n, format!("m{n}"))).collect()
    }

    fn messages(offsets: std::ops::Range<u64>) -> Vec<Vec<u8>> {
        offsets.map(|n| data(format!("m{n}").as_bytes())).collect()
    }

    #[test]
    fn messages_and_batches_keep_their_offsets() {
        let bytes = chunk(
            7,
            &[
                simple(&messages(7..8)[0]),
                batch(0, &messages(8..11)),
                batch(1, &messages(11..14)),
                simple(&messages(14..15)[0]),
            ],
        );
        for from in 0..16 {
            let expected = numbered(from.clamp(7, 15)..15);
            assert_eq!(read(&bytes, from), (expected, None), "{from}");
        }
    }

    #[test]
    fn what_comes_before_an_unreadable_message_is_kept() {
        let good = simple(&messages(3..4)[0]);
        for (bad, message) in [
            (
                simple(b"{\"id\":1}"),
                "bad record at offset 4: Message is not AMQP 1.0",
            ),
            (
                batch(2, &messages(4..6)),
                "cannot read the batch from offset 4 to 5: Snappy compression is not supported",
            ),
        ] {
            let bytes = chunk(3, &[good.clone(), bad, simple(&messages(6..7)[0])]);
            assert_eq!(read(&bytes, 0), (numbered(3..4), Some(message.into())));
        }
        // One that is not asked for does no harm.
        let bytes = chunk(
            3,
            &[good, batch(2, &messages(4..6)), simple(&messages(6..7)[0])],
        );
        assert_eq!(read(&bytes, 6), (numbered(6..7), None));
    }

    #[test]
    fn a_damaged_chunk_is_never_read() {
        let bytes = chunk(3, &[simple(&messages(3..4)[0])]);
        let last = bytes.len() - 1;
        let mut flipped = bytes.clone();
        flipped[last] ^= 1;
        let (found, failure) = read(&flipped, 0);
        assert!(found.is_empty());
        assert_eq!(
            failure.unwrap(),
            "cannot read the chunk at offset 3: wrong checksum"
        );
        for length in 0..bytes.len() {
            let (found, failure) = read(&bytes[..length], 0);
            assert!(found.is_empty() && failure.is_some(), "{length}");
        }
        // Nor one of the broker's own, which is not an error.
        let mut own = bytes;
        own[1] = 1;
        assert_eq!(read(&own, 0), (vec![], None));
    }

    #[test]
    fn a_batch_that_lies_about_its_length_is_refused() {
        let mut lying = batch(1, &messages(0..3));
        lying[3..7].copy_from_slice(&5_u32.to_be_bytes());
        let (found, failure) = read(&chunk(0, &[lying]), 0);
        assert!(found.is_empty() && failure.is_some());
    }

    #[test]
    fn a_body_is_found_among_the_other_sections() {
        // A header, message annotations and properties, as the broker writes them.
        let mut message = vec![0x00, 0x53, 0x70, 0xc0, 0x02, 0x01, 0x41];
        message.extend([
            0x00, 0x80, 0, 0, 0, 0, 0, 0, 0, 0x72, 0xd1, 0, 0, 0, 4, 0, 0, 0, 0,
        ]);
        message.extend([0x00, 0x53, 0x73, 0x45]);
        message.extend(data(b"one "));
        message.extend([0x00, 0x53, 0x75, 0xb0, 0, 0, 0, 3]);
        message.extend(b"two");
        assert_eq!(Chunk::body(&message), Some(Some(b"one two".to_vec())));
        for length in 1..message.len() {
            // Cut between sections, it is a shorter message.
            if let Some(body) = Chunk::body(&message[..length]) {
                assert!(body.is_none_or(|body| body == b"one "), "{length}");
            }
        }
        // A text rather than binary data.
        assert_eq!(Chunk::body(&[0x00, 0x53, 0x77, 0xa1, 1, b'a']), Some(None));
        assert_eq!(Chunk::body(b""), Some(None));
        assert_eq!(Chunk::body(b"{}"), None);
    }
}
