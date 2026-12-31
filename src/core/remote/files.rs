//! The files of Parts, in a data directory or on S3.

use std::fmt;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::core::encoding::ColumnFile;
use crate::core::fsync::Fsync;
use crate::core::python::PyPath;
use crate::core::remote::bucket::Bucket;
use crate::core::system::Directory;
use crate::error::{IoContext, Result};

/// Where the Parts of a Database are.
#[derive(Debug, Clone)]
pub struct PartFiles(Place);

#[derive(Clone)]
enum Place {
    Local(PathBuf),
    S3 {
        bucket: Arc<Bucket>,
        /// Which opening of the Database writes these Parts.
        epoch: u64,
    },
}

impl fmt::Debug for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(data_dir) => write!(f, "{}", data_dir.display()),
            Self::S3 { bucket, .. } => f.write_str(bucket.url()),
        }
    }
}

impl PartFiles {
    pub fn local(data_dir: impl Into<PathBuf>) -> Self {
        Self(Place::Local(data_dir.into()))
    }

    pub(crate) fn s3(bucket: Arc<Bucket>, epoch: u64) -> Self {
        Self(Place::S3 { bucket, epoch })
    }

    /// Where a new Part of `table` is, as its Part Registry entry says.
    ///
    /// A process that has lost the Database may still be writing a Part whose ID the new owner
    /// uses too, so on S3 the place also has the epoch.
    pub(crate) fn new_path(&self, table: &str, part_id: &str) -> String {
        match &self.0 {
            Place::Local(_) => format!("tables/{table}/parts/{part_id}"),
            Place::S3 { epoch, .. } => format!("tables/{table}/parts/{part_id}-{epoch}"),
        }
    }

    /// Prepare the place `path` of a new Table, and return its directory if it has one.
    pub(crate) fn create_table(&self, path: &str) -> Result<Option<NewTable<'_>>> {
        let Place::Local(data_dir) = &self.0 else {
            return Ok(None);
        };
        let parts_dir = data_dir.join(path).join("parts");
        PyPath(&parts_dir).mkdir_parents(true)?;
        Ok(Some(NewTable {
            data_dir,
            parts_dir,
        }))
    }

    /// The Part whose Part Registry entry has this `path`.
    pub(crate) fn part(&self, path: &str) -> PartDir {
        match &self.0 {
            Place::Local(data_dir) => PartDir::Local(data_dir.join(path)),
            Place::S3 { bucket, .. } => PartDir::S3(bucket.clone(), path.to_owned()),
        }
    }

    /// Delete what was written of a Part that was never published.
    pub(crate) fn remove<'a>(&self, path: &str, columns: impl Iterator<Item = &'a str>) {
        match &self.0 {
            Place::Local(data_dir) => {
                let _ = fs::remove_dir_all(data_dir.join(path));
            }
            Place::S3 { bucket, .. } => {
                for column in columns {
                    // What is left costs only space.
                    if bucket.delete(&format!("{path}/{column}.col")).is_err() {
                        break;
                    }
                }
            }
        }
    }
}

/// The directories of a Table that was just created.
pub(crate) struct NewTable<'a> {
    data_dir: &'a Path,
    pub parts_dir: PathBuf,
}

impl NewTable<'_> {
    pub fn sync(&self) -> Result<()> {
        for directory in self.parts_dir.ancestors().take(3).chain([self.data_dir]) {
            Directory(directory).sync()?;
        }
        Ok(())
    }
}

/// The column files of one Part.
#[derive(Clone)]
pub(crate) enum PartDir {
    Local(PathBuf),
    S3(Arc<Bucket>, String),
}

impl fmt::Debug for PartDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.path().display())
    }
}

impl PartDir {
    /// How messages and hooks name it.
    pub fn path(&self) -> PathBuf {
        match self {
            Self::Local(path) => path.clone(),
            Self::S3(bucket, path) => PathBuf::from(format!("{}/{path}", bucket.url())),
        }
    }

    /// A path without the separators and `.` components that pathlib drops.
    pub fn normalized(self) -> Result<Self> {
        Ok(match self {
            Self::Local(path) => Self::Local(PyPath(&path).absolute()?),
            remote => remote,
        })
    }

    pub fn column(&self, name: &str) -> PathBuf {
        self.path().join(format!("{name}.col"))
    }

    /// Fail if the Part exists. On S3 each of its objects is checked as it is written.
    pub fn create(&self) -> Result<()> {
        match self {
            Self::Local(path) => fs::create_dir(path).at(path),
            Self::S3(..) => Ok(()),
        }
    }

    /// Write a column file. A local one is durable only once it is synced.
    pub fn write(&self, name: &str, data: Vec<u8>) -> Result<()> {
        match self {
            Self::Local(_) => {
                let path = self.column(name);
                fs::write(&path, data).at(&path)
            }
            Self::S3(bucket, path) => bucket.create(&format!("{path}/{name}.col"), data),
        }
    }

    pub fn sync_column(&self, name: &str) -> Result<()> {
        if let Self::Local(_) = self {
            let path = self.column(name);
            File::open(&path).at(&path)?.fsync().unnamed()?;
        }
        Ok(())
    }

    /// Make the entries of the Part's directory, and its own, durable.
    pub fn sync(&self) -> Result<()> {
        if let Self::Local(path) = self {
            Directory(path).sync()?;
            if let Some(parent) = path.parent() {
                Directory(parent).sync()?;
            }
        }
        Ok(())
    }

    /// The contents of a column file, where a missing one is corruption.
    pub fn read(&self, name: &str) -> Result<Vec<u8>> {
        match self {
            Self::Local(_) => ColumnFile(&self.column(name)).bytes_in_part(),
            Self::S3(bucket, path) => bucket
                .get(&format!("{path}/{name}.col"))?
                .ok_or_else(|| ColumnFile(&self.column(name)).missing()),
        }
    }
}
