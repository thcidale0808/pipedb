//! Read and write the column files of a Part.

use std::fs;
use std::io;
use std::path::Path;

use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};

use crate::error::{Error, IoContext, Result};
use crate::types::{ColumnType, Input, Value};

const MAGIC: &[u8; 4] = b"PDBC";
const VERSION: u8 = 1;
/// Magic, version, type code and row count.
const HEADER_SIZE: usize = 14;

/// One column file of a Part.
pub struct ColumnFile<'a>(pub &'a Path);

impl ColumnFile<'_> {
    fn type_code(column_type: ColumnType) -> u8 {
        match column_type {
            ColumnType::Int => 1,
            ColumnType::Float => 2,
            ColumnType::Str => 3,
            ColumnType::Bool => 4,
        }
    }

    fn column_type(code: u8) -> Option<ColumnType> {
        ColumnType::ALL
            .into_iter()
            .find(|&kind| Self::type_code(kind) == code)
    }

    /// Write validated values in order.
    pub fn write<V: Into<Input>>(
        &self,
        column_type: ColumnType,
        values: impl IntoIterator<Item = V>,
    ) -> Result<()> {
        fs::write(self.0, Self::encode(column_type, values)?).at(self.0)
    }

    /// The contents of a file with validated values in order.
    pub(crate) fn encode<V: Into<Input>>(
        column_type: ColumnType,
        values: impl IntoIterator<Item = V>,
    ) -> Result<Vec<u8>> {
        let mut payload = Vec::new();
        let mut row_count: u64 = 0;
        for value in values {
            match column_type.validate(&value.into())? {
                Value::Null => unreachable!("no column type accepts None"),
                Value::Int(number) => payload.extend(number.to_le_bytes()),
                Value::Float(number) => payload.extend(number.to_le_bytes()),
                Value::Bool(flag) => payload.push(u8::from(flag)),
                Value::Str(text) => {
                    let size = u32::try_from(text.len()).map_err(|_| {
                        Error::validation("String exceeds the column file length limit")
                    })?;
                    payload.extend(size.to_le_bytes());
                    payload.extend(text.as_bytes());
                }
            }
            row_count += 1;
        }

        let mut data = Vec::with_capacity(HEADER_SIZE + payload.len() / 2 + 64);
        data.extend(MAGIC);
        data.push(VERSION);
        data.push(Self::type_code(column_type));
        data.extend(row_count.to_le_bytes());
        Self::compress(&payload, &mut data, u32::MAX as usize)?;
        Ok(data)
    }

    /// Append the zlib stream of `payload` to `data`, handing the library at most `call_limit`
    /// bytes of input a call, as it takes no more than 4 GiB.
    fn compress(payload: &[u8], data: &mut Vec<u8>, call_limit: usize) -> Result<()> {
        let mut stream = Compress::new(Compression::default(), true);
        loop {
            data.reserve(32 * 1024);
            let consumed = stream.total_in() as usize;
            let rest = &payload[consumed..];
            // Only the call that gets the last of the input ends the stream.
            let (input, flush) = if rest.len() <= call_limit {
                (rest, FlushCompress::Finish)
            } else {
                (&rest[..call_limit], FlushCompress::None)
            };
            let status = stream
                .compress_vec(input, data, flush)
                .map_err(|error| Error::internal(error.to_string()))?;
            if status == Status::StreamEnd {
                debug_assert_eq!(stream.total_in() as usize, payload.len());
                return Ok(());
            }
        }
    }

    fn decompress(data: &[u8]) -> Result<Vec<u8>> {
        let mut stream = Decompress::new(true);
        let mut payload = Vec::new();
        loop {
            payload.reserve(32 * 1024);
            let (consumed, produced) = (stream.total_in() as usize, stream.total_out());
            let status = stream
                .decompress_vec(&data[consumed..], &mut payload, FlushDecompress::None)
                .map_err(|_| Error::corruption("Invalid column file zlib stream"))?;
            let stalled = stream.total_in() as usize == consumed && stream.total_out() == produced;
            if status == Status::StreamEnd {
                break;
            }
            if stalled {
                return Err(Self::incomplete());
            }
        }
        if stream.total_in() as usize != data.len() {
            return Err(Self::incomplete());
        }
        Ok(payload)
    }

    fn incomplete() -> Error {
        Error::corruption("Incomplete zlib stream or trailing compressed data")
    }

    /// Read and verify the file.
    pub fn read(&self) -> Result<(ColumnType, Vec<Value>)> {
        Self::decode(&fs::read(self.0).at(self.0)?)
    }

    /// The contents of a file of a Part, where a missing file or a bad path is corruption.
    pub(crate) fn bytes_in_part(&self) -> Result<Vec<u8>> {
        match fs::read(self.0) {
            Err(error) if Self::is_bad_path(&error) => Err(self.missing()),
            read => read.at(self.0),
        }
    }

    pub(crate) fn missing(&self) -> Error {
        let path = self.0.display();
        Error::corruption(format!("Missing or invalid column file {path}"))
    }

    /// The errors that Python raises for a missing column file or an invalid path.
    fn is_bad_path(error: &io::Error) -> bool {
        matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory | io::ErrorKind::IsADirectory
        )
    }

    pub(crate) fn decode(data: &[u8]) -> Result<(ColumnType, Vec<Value>)> {
        let Some((header, body)) = data.split_first_chunk::<HEADER_SIZE>() else {
            return Err(Error::corruption("Truncated column file header"));
        };
        let column_type = Self::column_type(header[5])
            .filter(|_| &header[..4] == MAGIC && header[4] == VERSION)
            .ok_or_else(|| Error::corruption("Invalid column file header"))?;
        let mut row_count = [0; 8];
        row_count.copy_from_slice(&header[6..]);
        let row_count = u64::from_le_bytes(row_count);
        let payload = Self::decompress(body)?;

        let values = match column_type {
            ColumnType::Str => Self::read_strings(&payload, row_count)?,
            ColumnType::Int => Self::read_fixed(&payload, row_count, |bytes| {
                Value::Int(i64::from_le_bytes(bytes))
            })?,
            ColumnType::Float => {
                let values = Self::read_fixed(&payload, row_count, |bytes| {
                    Value::Float(f64::from_le_bytes(bytes))
                })?;
                if values
                    .iter()
                    .any(|value| matches!(value, Value::Float(number) if !number.is_finite()))
                {
                    return Err(Error::corruption("Non-finite float in column file"));
                }
                values
            }
            ColumnType::Bool => {
                let values =
                    Self::read_fixed(&payload, row_count, |[byte]| Value::Bool(byte != 0))?;
                if payload.iter().any(|&byte| byte > 1) {
                    return Err(Error::corruption("Invalid boolean in column file"));
                }
                values
            }
        };
        Ok((column_type, values))
    }

    fn read_fixed<const N: usize>(
        payload: &[u8],
        row_count: u64,
        decode: impl Fn([u8; N]) -> Value,
    ) -> Result<Vec<Value>> {
        if row_count.checked_mul(N as u64) != Some(payload.len() as u64) {
            return Err(Error::corruption(
                "Column payload size does not match row count",
            ));
        }
        let (chunks, _) = payload.as_chunks::<N>();
        Ok(chunks.iter().map(|&chunk| decode(chunk)).collect())
    }

    fn read_strings(mut payload: &[u8], row_count: u64) -> Result<Vec<Value>> {
        let mut values = Vec::new();
        for _ in 0..row_count {
            let Some((size, rest)) = payload.split_first_chunk::<4>() else {
                return Err(Error::corruption("Truncated string length in column file"));
            };
            let Some((text, rest)) = rest.split_at_checked(u32::from_le_bytes(*size) as usize)
            else {
                return Err(Error::corruption("Truncated string in column file"));
            };
            let text = std::str::from_utf8(text)
                .map_err(|_| Error::corruption("Invalid UTF-8 in column file"))?;
            values.push(Value::Str(text.to_owned()));
            payload = rest;
        }
        if !payload.is_empty() {
            return Err(Error::corruption("Trailing bytes in column payload"));
        }
        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_over_the_call_limit_is_compressed_whole() {
        let payload: Vec<u8> = (0..100_000u32)
            .flat_map(|n| (n % 251).to_le_bytes())
            .collect();
        for call_limit in [
            1,
            7,
            4096,
            payload.len() - 1,
            payload.len(),
            payload.len() + 1,
        ] {
            let mut data = Vec::new();
            ColumnFile::compress(&payload, &mut data, call_limit).unwrap();
            assert_eq!(
                ColumnFile::decompress(&data).unwrap(),
                payload,
                "{call_limit}"
            );
        }
    }

    #[test]
    fn columns_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("value.col");
        let file = ColumnFile(&path);
        for (column_type, values) in [
            (
                ColumnType::Int,
                vec![Value::Int(i64::MIN), Value::Int(i64::MAX)],
            ),
            (
                ColumnType::Float,
                vec![Value::Float(-0.0), Value::Float(1.25)],
            ),
            (
                ColumnType::Str,
                vec![Value::Str(String::new()), Value::Str("é🙂".into())],
            ),
            (
                ColumnType::Bool,
                vec![Value::Bool(true), Value::Bool(false)],
            ),
            (ColumnType::Str, vec![Value::Str("x".repeat(1 << 20))]),
            (ColumnType::Int, vec![]),
        ] {
            file.write(column_type, &values).unwrap();
            assert_eq!(file.read().unwrap(), (column_type, values));
        }
    }

    #[test]
    fn writer_validates_before_replacing_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("value.col");
        let file = ColumnFile(&path);
        file.write(ColumnType::Float, [Input::Int(1)]).unwrap();
        file.write(ColumnType::Float, [Input::None]).unwrap_err();
        assert_eq!(file.read().unwrap().1, [Value::Float(1.0)]);
    }
}
