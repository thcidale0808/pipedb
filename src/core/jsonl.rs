//! Append-only JSON Lines storage for System Tables.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Cursor, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::Value as Json;

use crate::core::fsync::Fsync;
use crate::core::hooks::{Hooks, Step};
use crate::core::remote::owner::Ownership;
use crate::error::{Error, IoContext, Result};

/// One JSON object, with its keys in the order they were written.
pub type Record = serde_json::Map<String, Json>;

/// Store JSON objects in append order.
#[derive(Debug, Clone)]
pub struct JsonlFile {
    path: PathBuf,
    /// Set if the file is not on disk but part of what this owner publishes, under its name.
    remote: Option<(Arc<Ownership>, String)>,
    hooks: Hooks,
}

impl JsonlFile {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::with_hooks(path, Hooks::default())
    }

    pub fn with_hooks(path: impl Into<PathBuf>, hooks: Hooks) -> Self {
        Self {
            path: path.into(),
            remote: None,
            hooks,
        }
    }

    /// A file called `name` whose records become durable when `owner` publishes them.
    pub(crate) fn published(owner: Arc<Ownership>, name: &str, hooks: Hooks) -> Self {
        Self {
            path: format!("{}/_system/{name}", owner.bucket().url()).into(),
            remote: Some((owner, name.to_owned())),
            hooks,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The directory it is in, if it is on disk.
    pub(crate) fn directory(&self) -> Option<&Path> {
        self.path.parent().filter(|_| self.remote.is_none())
    }

    /// Open a file for reading, refusing a directory as Python's `open` does.
    pub(crate) fn open_file(path: &Path) -> io::Result<File> {
        const EISDIR: i32 = 21;
        let file = File::open(path)?;
        if file.metadata()?.is_dir() {
            return Err(io::Error::from_raw_os_error(EISDIR));
        }
        Ok(file)
    }

    /// Find the byte offset just after the last newline before `end`.
    pub(crate) fn complete_end(file: &File, mut end: u64) -> io::Result<u64> {
        let mut block = [0; 8192];
        while end > 0 {
            let start = end.saturating_sub(block.len() as u64);
            let block = &mut block[..(end - start) as usize];
            file.read_exact_at(block, start)?;
            if let Some(newline) = block.iter().rposition(|&byte| byte == b'\n') {
                return Ok(start + newline as u64 + 1);
            }
            end = start;
        }
        Ok(0)
    }

    /// Where the next record will start.
    pub(crate) fn append_offset(&self) -> Result<u64> {
        self.hooks.hit(Step::AppendOffset(&self.path))?;
        if let Some((owner, name)) = &self.remote {
            return owner.length(name);
        }
        let file = Self::open_file(&self.path).at(&self.path)?;
        let size = file.metadata().unnamed()?.len();
        Self::complete_end(&file, size).unnamed()
    }

    /// Make every record that can be read durable, on disk.
    pub(crate) fn sync(&self) -> Result<()> {
        if self.remote.is_some() {
            return Ok(());
        }
        let file = Self::open_file(&self.path).at(&self.path)?;
        file.fsync().unnamed()
    }

    /// Append a record and sync the file before returning.
    pub fn append(&self, record: &Record) -> Result<()> {
        self.hooks.hit(Step::Append(&self.path))?;
        let mut line =
            serde_json::to_vec(record).map_err(|error| Error::internal(error.to_string()))?;
        line.push(b'\n');
        if let Some((owner, name)) = &self.remote {
            return owner.append(name, &line);
        }

        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .mode(0o666)
            .open(&self.path)
            .at(&self.path)?;
        let end = file.seek(SeekFrom::End(0)).unnamed()?;
        let complete_end = Self::complete_end(&file, end).unnamed()?;
        if complete_end != end {
            file.set_len(complete_end).unnamed()?;
            file.fsync().unnamed()?;
        }
        file.write_all(&line).unnamed()?;
        file.fsync().unnamed()
    }

    /// Read complete records in order, ignoring a torn tail.
    pub fn read_all(&self) -> Result<Vec<Record>> {
        self.records()?.collect()
    }

    /// Stream complete records in order, ignoring a torn tail. A missing file has none.
    pub fn records(&self) -> Result<Records> {
        self.hooks.hit(Step::ReadRecords(&self.path))?;
        if let Some((owner, name)) = &self.remote {
            let lines = owner.read(name, 0)?;
            return Ok(self.records_in(Cursor::new(lines), Position::Line(1)));
        }
        let reader = match Self::open_file(&self.path) {
            Ok(file) => Some(Reader(Box::new(BufReader::new(file)))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error).at(&self.path),
        };
        Ok(Records {
            reader,
            path: self.path.clone(),
            position: Position::Line(1),
        })
    }

    /// Stream the complete records that start at byte `offset`.
    pub(crate) fn records_from(&self, offset: u64) -> Result<Records> {
        self.hooks.hit(Step::ReadSuffix(&self.path, offset))?;
        if let Some((owner, name)) = &self.remote {
            let lines = owner.read(name, offset)?;
            return Ok(self.records_in(Cursor::new(lines), Position::Byte(offset)));
        }
        let mut file = Self::open_file(&self.path).at(&self.path)?;
        file.seek(SeekFrom::Start(offset)).unnamed()?;
        Ok(self.records_in(BufReader::new(file), Position::Byte(offset)))
    }

    fn records_in(&self, reader: impl BufRead + Send + 'static, position: Position) -> Records {
        Records {
            reader: Some(Reader(Box::new(reader))),
            path: self.path.clone(),
            position,
        }
    }
}

/// Where the next record is, for reporting a corrupt one.
#[derive(Debug)]
enum Position {
    Line(u64),
    Byte(u64),
}

struct Reader(Box<dyn BufRead + Send>);

impl std::fmt::Debug for Reader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Reader")
    }
}

/// The records of a [`JsonlFile`]. Ends after the first error.
#[derive(Debug)]
pub struct Records {
    reader: Option<Reader>,
    path: PathBuf,
    position: Position,
}

impl Records {
    fn read_record(&mut self) -> Result<Option<Record>> {
        let Some(reader) = &mut self.reader else {
            return Ok(None);
        };
        let mut line = Vec::new();
        reader.0.read_until(b'\n', &mut line).unnamed()?;
        if line.last() != Some(&b'\n') {
            return Ok(None);
        }
        let Ok(record) = serde_json::from_slice::<Record>(&line) else {
            let place = match self.position {
                Position::Line(number) => format!("line {number}"),
                Position::Byte(offset) => format!("byte {offset}"),
            };
            return Err(Error::corruption(format!(
                "{}: invalid JSONL at {place}",
                self.path.display()
            )));
        };
        match &mut self.position {
            Position::Line(number) => *number += 1,
            Position::Byte(offset) => *offset += line.len() as u64,
        }
        Ok(Some(record))
    }
}

impl Iterator for Records {
    type Item = Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        let record = self.read_record().transpose();
        if !matches!(record, Some(Ok(_))) {
            self.reader = None;
        }
        record
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::json;

    use super::*;

    fn record(value: Json) -> Record {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn append_drops_a_torn_tail_first() {
        let dir = tempfile::tempdir().unwrap();
        let file = JsonlFile::new(dir.path().join("log.jsonl"));
        assert!(file.read_all().unwrap().is_empty());
        file.append(&record(json!({"op_id": 1}))).unwrap();
        let original = fs::read(file.path()).unwrap();
        for tail in [&b"{\"op_id\":2}"[..], &[b'x'; 16384]] {
            fs::write(file.path(), [&original[..], tail].concat()).unwrap();
            assert_eq!(file.read_all().unwrap().len(), 1);
            file.append(&record(json!({"op_id": 2}))).unwrap();
            let expected = [&original[..], b"{\"op_id\":2}\n"].concat();
            assert_eq!(fs::read(file.path()).unwrap(), expected);
        }
    }

    #[test]
    fn records_are_read_in_order_up_to_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let file = JsonlFile::new(dir.path().join("log.jsonl"));
        for tail in [&b"{\"op_id\":"[..], b"{\"op_id\":3}"] {
            let lines = [b"{\"op_id\":1}\n{\"op_id\":2}\n", tail].concat();
            fs::write(file.path(), lines).unwrap();
            let expected = [record(json!({"op_id": 1})), record(json!({"op_id": 2}))];
            assert_eq!(file.read_all().unwrap(), expected);
        }
        // A torn first line leaves no record, and is dropped whole.
        fs::write(file.path(), b"{\"op_id\":1}").unwrap();
        assert!(file.read_all().unwrap().is_empty());
        file.append(&record(json!({"op_id": 2}))).unwrap();
        assert_eq!(fs::read(file.path()).unwrap(), b"{\"op_id\":2}\n");
    }

    #[test]
    fn a_bad_line_in_the_middle_is_reported_by_number() {
        let dir = tempfile::tempdir().unwrap();
        let file = JsonlFile::new(dir.path().join("log.jsonl"));
        fs::write(file.path(), b"{\"op_id\":1}\ninvalid\n{\"op_id\":2}\n").unwrap();
        let error = file.read_all().unwrap_err();
        assert!(error.message.ends_with("invalid JSONL at line 2"));
    }

    #[test]
    fn invalid_complete_lines_are_reported_by_number() {
        let dir = tempfile::tempdir().unwrap();
        let file = JsonlFile::new(dir.path().join("log.jsonl"));
        for invalid in [
            &b"{\"t\":\"\xc3"[..],
            b"{\"op_id\":",
            b"[]",
            b"",
            b"{\"op_id\":NaN}",
        ] {
            fs::write(file.path(), [b"{\"op_id\":1}\n", invalid, b"\n"].concat()).unwrap();
            let error = file.read_all().unwrap_err();
            assert!(error.message.ends_with("invalid JSONL at line 2"));
        }
    }
}
