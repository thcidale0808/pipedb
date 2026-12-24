//! Flush files to disk as Python's `os.fsync` does.

use std::fs::File;
use std::io;

pub(crate) trait Fsync {
    /// `fsync(2)`. [`File::sync_all`] asks more of the drive on macOS, with `F_FULLFSYNC`, which
    /// makes an insert many times slower than in the Python implementation.
    fn fsync(&self) -> io::Result<()>;
}

impl Fsync for File {
    fn fsync(&self) -> io::Result<()> {
        #[cfg(test)]
        tests::record(self);
        loop {
            match rustix::fs::fsync(self) {
                Err(rustix::io::Errno::INTR) => {}
                result => return Ok(result?),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::fs;
    use std::os::unix::fs::MetadataExt as _;
    use std::path::Path;

    use crate::core::jsonl::{JsonlFile, Record};
    use crate::core::part::Part;
    use crate::types::Value;

    thread_local! {
        /// The inode and length of each file this thread has synced.
        static SYNCED: RefCell<Vec<(u64, u64)>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn record(file: &fs::File) {
        let meta = file.metadata().expect("metadata of a synced file");
        SYNCED.with_borrow_mut(|synced| synced.push((meta.ino(), meta.len())));
    }

    fn inode(path: &Path) -> u64 {
        fs::metadata(path).unwrap().ino()
    }

    #[test]
    fn a_part_syncs_its_columns_then_itself_then_its_parent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("000000000001");
        let schema = [
            ("label", "str"),
            ("priority", "int"),
            ("group", "int"),
            ("ready", "bool"),
        ]
        .map(|(name, kind)| (name.to_owned(), kind.to_owned()));
        let row = vec![
            Value::Str("value".into()),
            Value::Int(1),
            Value::Int(1),
            Value::Bool(true),
        ];

        SYNCED.take();
        Part::new(&path, &schema)
            .unwrap()
            .write(&["group".into()], vec![row])
            .unwrap();

        let synced: Vec<u64> = SYNCED.take().into_iter().map(|(inode, _)| inode).collect();
        let mut expected: Vec<u64> = schema
            .iter()
            .map(|(name, _)| inode(&path.join(format!("{name}.col"))))
            .collect();
        expected.extend([inode(&path), inode(dir.path())]);
        assert_eq!(synced, expected);
    }

    #[test]
    fn an_append_syncs_the_truncation_before_it_writes_and_syncs_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log.jsonl");
        fs::write(&path, br#"{"op_id":"#).unwrap();
        let record: Record = serde_json::from_str(r#"{"op_id":2}"#).unwrap();

        SYNCED.take();
        JsonlFile::new(&path).append(&record).unwrap();

        // Empty at the first sync: the torn tail is gone and the record is not yet written.
        let file = inode(&path);
        let length = fs::metadata(&path).unwrap().len();
        assert_eq!(fs::read(&path).unwrap(), b"{\"op_id\":2}\n");
        assert_eq!(SYNCED.take(), [(file, 0), (file, length)]);
    }
}
