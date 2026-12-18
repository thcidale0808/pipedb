//! Exclusive lock for a data directory.

use std::fs::{File, OpenOptions, TryLockError};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use crate::error::{Error, IoContext, Result};

/// Hold an exclusive lock on the data directory's persistent LOCK file.
///
/// It is the same `flock` that the Python implementation takes, so each excludes the other.
#[derive(Debug)]
pub struct DirLock {
    path: PathBuf,
    file: Option<File>,
}

impl DirLock {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            path: data_dir.join("LOCK"),
            file: None,
        }
    }

    pub fn acquire(&mut self) -> Result<()> {
        if self.file.is_some() {
            return Err(self.locked());
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o666)
            .open(&self.path)
            .at(&self.path)?;
        match file.try_lock() {
            Ok(()) => {
                self.file = Some(file);
                Ok(())
            }
            Err(TryLockError::WouldBlock) => Err(self.locked()),
            Err(TryLockError::Error(error)) => Err(error).unnamed(),
        }
    }

    pub fn release(&mut self) {
        // Closing the file releases the lock.
        self.file = None;
    }

    fn locked(&self) -> Error {
        let directory = self.path.parent().unwrap_or(&self.path);
        Error::locked(format!(
            "Data directory is already locked: {}",
            directory.display()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excludes_other_holders_until_released() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = DirLock::new(dir.path());
        let mut second = DirLock::new(dir.path());
        first.acquire().unwrap();
        first.acquire().unwrap_err();
        second.acquire().unwrap_err();
        first.release();
        second.acquire().unwrap();
    }
}
