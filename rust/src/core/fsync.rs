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
        loop {
            match rustix::fs::fsync(self) {
                Err(rustix::io::Errno::INTR) => {}
                result => return Ok(result?),
            }
        }
    }
}
