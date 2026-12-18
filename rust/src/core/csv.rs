//! Read a CSV file as Python's `csv.reader` does over `open(encoding="utf-8", newline="")`.
//!
//! Both the dialect and the way the file is read in blocks show in results: a block holding bad
//! UTF-8 fails as a whole, before any of the rows in it, which decides the Chunk that fails.

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

use crate::core::jsonl::JsonlFile;
use crate::error::{Error, IoContext, Result};

/// The block that Python's text files read at a time.
const BLOCK_SIZE: usize = 8192;
/// `csv.field_size_limit()`, in characters.
const FIELD_LIMIT: usize = 131_072;

/// Why a record could not be read.
#[derive(Debug)]
pub(crate) enum CsvError {
    /// Python's `csv.Error` or `UnicodeError`.
    Format,
    /// Python's `OSError`.
    Io(Error),
}

/// The lines of a UTF-8 file, each keeping its `\n`, `\r\n` or `\r`.
struct TextLines<R> {
    source: R,
    /// Decoded text, of which everything before `start` has been returned.
    text: String,
    start: usize,
    /// The first bytes of a character that the last block cut in two.
    partial: Vec<u8>,
    /// Whether a `\r` ended the last block and may be half of a `\r\n`.
    carriage_return: bool,
    finished: bool,
}

impl<R: Read> TextLines<R> {
    fn new(source: R) -> Self {
        Self {
            source,
            text: String::new(),
            start: 0,
            partial: Vec::new(),
            carriage_return: false,
            finished: false,
        }
    }

    fn next_line(&mut self) -> std::result::Result<Option<String>, CsvError> {
        let mut searched = self.start;
        loop {
            let found = self.text.as_bytes()[searched..]
                .iter()
                .position(|&b| b == b'\n' || b == b'\r');
            if let Some(offset) = found {
                let mut end = searched + offset + 1;
                if self.text.as_bytes()[end - 1] == b'\r'
                    && self.text.as_bytes().get(end) == Some(&b'\n')
                {
                    end += 1;
                }
                return Ok(Some(self.take(end)));
            }
            if self.finished {
                let end = self.text.len();
                return Ok((end > self.start).then(|| self.take(end)));
            }
            self.text.drain(..self.start);
            self.start = 0;
            searched = self.text.len();
            self.read_block()?;
        }
    }

    fn take(&mut self, end: usize) -> String {
        let line = self.text[self.start..end].to_owned();
        self.start = end;
        line
    }

    fn read_block(&mut self) -> std::result::Result<(), CsvError> {
        let mut block = [0; BLOCK_SIZE];
        let size = loop {
            match self.source.read(&mut block) {
                Ok(size) => break size,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(CsvError::Io(Error::os(&error, None))),
            }
        };
        self.finished = size == 0;
        let mut bytes = std::mem::take(&mut self.partial);
        bytes.extend_from_slice(&block[..size]);
        let valid = match std::str::from_utf8(&bytes) {
            Ok(text) => text.len(),
            // An incomplete character may be completed by the next block.
            Err(error) if error.error_len().is_none() && !self.finished => error.valid_up_to(),
            Err(_) => return Err(CsvError::Format),
        };
        self.partial = bytes.split_off(valid);
        if std::mem::take(&mut self.carriage_return) {
            self.text.push('\r');
        }
        self.text.push_str(&String::from_utf8_lossy(&bytes));
        if !self.finished && self.text.ends_with('\r') {
            self.text.pop();
            self.carriage_return = true;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum State {
    StartRecord,
    StartField,
    InField,
    InQuotedField,
    QuoteInQuotedField,
    EatCrNl,
}

/// The record being built from characters.
struct RecordParser {
    fields: Vec<String>,
    field: String,
    length: usize,
    state: State,
}

impl RecordParser {
    fn new() -> Self {
        Self {
            fields: Vec::new(),
            field: String::new(),
            length: 0,
            state: State::StartRecord,
        }
    }

    fn save_field(&mut self) {
        self.fields.push(std::mem::take(&mut self.field));
        self.length = 0;
    }

    fn add_char(&mut self, c: char) -> std::result::Result<(), CsvError> {
        if self.length == FIELD_LIMIT {
            return Err(CsvError::Format);
        }
        self.field.push(c);
        self.length += 1;
        Ok(())
    }

    /// Advance by one character, or by the end of a line for None. This is the state machine of
    /// CPython's `_csv` module, for the default dialect.
    fn push(&mut self, c: Option<char>) -> std::result::Result<(), CsvError> {
        use State::*;
        if self.state == StartRecord {
            match c {
                None => return Ok(()),
                Some('\n' | '\r') => {
                    self.state = EatCrNl;
                    return Ok(());
                }
                _ => self.state = StartField,
            }
        }
        match (self.state, c) {
            (StartField | InField | QuoteInQuotedField, None | Some('\n' | '\r')) => {
                self.save_field();
                self.state = if c.is_none() { StartRecord } else { EatCrNl };
            }
            (StartField, Some('"')) => self.state = InQuotedField,
            (StartField | InField | QuoteInQuotedField, Some(',')) => {
                self.save_field();
                self.state = StartField;
            }
            (InQuotedField, Some('"')) => self.state = QuoteInQuotedField,
            (InQuotedField, None) => {}
            (InQuotedField, Some(c)) => self.add_char(c)?,
            (QuoteInQuotedField, Some('"')) => {
                self.add_char('"')?;
                self.state = InQuotedField;
            }
            (StartField | InField | QuoteInQuotedField, Some(c)) => {
                self.add_char(c)?;
                self.state = InField;
            }
            (EatCrNl, Some('\n' | '\r')) => {}
            (EatCrNl, None) => self.state = StartRecord,
            // A new-line character seen in an unquoted field.
            (EatCrNl, Some(_)) => return Err(CsvError::Format),
            (StartRecord, _) => unreachable!("handled above"),
        }
        Ok(())
    }
}

/// The records of a CSV file.
pub(crate) struct CsvReader<R = File> {
    lines: TextLines<R>,
}

impl CsvReader {
    pub fn open(path: &Path) -> Result<Self> {
        let file = JsonlFile::open_file(path).at(path)?;
        Ok(Self::new(file))
    }
}

impl<R: Read> CsvReader<R> {
    fn new(source: R) -> Self {
        Self {
            lines: TextLines::new(source),
        }
    }

    pub fn next_record(&mut self) -> std::result::Result<Option<Vec<String>>, CsvError> {
        let mut record = RecordParser::new();
        loop {
            let Some(line) = self.lines.next_line()? else {
                // The file ended inside a record.
                if record.length != 0 || record.state == State::InQuotedField {
                    record.save_field();
                    return Ok(Some(record.fields));
                }
                return Ok(None);
            };
            for c in line.chars() {
                record.push(Some(c))?;
            }
            record.push(None)?;
            if record.state == State::StartRecord {
                return Ok(Some(record.fields));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records(data: &[u8]) -> Vec<Vec<String>> {
        let mut reader = CsvReader::new(data);
        std::iter::from_fn(|| reader.next_record().unwrap()).collect()
    }

    #[test]
    fn follows_the_python_dialect() {
        let text = b"a,b\r\n\n\"x\"\"y\",\"1\n2\"\rq\"r,\"s\"t,\n\"open";
        let expected: [&[&str]; 5] = [
            &["a", "b"],
            &[],
            &["x\"y", "1\n2"],
            &["q\"r", "st", ""],
            &["open"],
        ];
        assert_eq!(records(text), expected);
    }

    #[test]
    fn a_crlf_split_between_blocks_is_one_line_ending() {
        let mut data = vec![b'a'; BLOCK_SIZE - 1];
        data.extend_from_slice("\r\né\r\n".as_bytes());
        assert_eq!(records(&data).len(), 2);
    }

    #[test]
    fn bad_utf8_fails_the_whole_block() {
        let mut reader = CsvReader::new(&b"a\nb\n\xff\n"[..]);
        assert!(matches!(reader.next_record(), Err(CsvError::Format)));
    }
}
