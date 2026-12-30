//! What ties the data directory of a hybrid Database to its place on S3.
//!
//! The data directory has the only copy of the System Tables, so a second copy of it must never
//! be used after the first one has changed. `_system/storage.json` holds the epoch of the last
//! opening of this directory. If the Root Object has a later one, another copy was opened since.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde_json::{Value as Json, json};

use crate::core::python::{PyJson, PyRepr};
use crate::core::remote::S3Options;
use crate::core::remote::owner::{Claimant, Found, random_id};
use crate::core::remote::root::Mode;
use crate::core::system::{Directory, SystemTables, replace_file};
use crate::error::{Error, IoContext, Result};

const FILENAME: &str = "storage.json";

/// The contents of `_system/storage.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Link {
    bucket: String,
    region: String,
    prefix: String,
    database: String,
    /// The epoch this directory last had, or 0 before the first.
    epoch: u64,
    /// The token of the last claim made with this directory, which may not have succeeded.
    claim: String,
}

impl Link {
    fn to_bytes(&self) -> Vec<u8> {
        let link = json!({
            "mode": Mode::Hybrid.name(),
            "bucket": self.bucket,
            "region": self.region,
            "prefix": self.prefix,
            "database": self.database,
            "epoch": self.epoch,
            "claim": self.claim,
        });
        link.to_string().into_bytes()
    }

    fn parse(data: &[u8]) -> Option<Self> {
        let link: Json = serde_json::from_slice(data).ok()?;
        let text = |key: &str| link.get(key)?.as_str().map(str::to_owned);
        (text("mode")? == Mode::Hybrid.name()).then_some(())?;
        Some(Self {
            bucket: text("bucket")?,
            region: text("region")?,
            prefix: text("prefix")?,
            database: text("database")?,
            epoch: PyJson(link.get("epoch")?).unsigned()?,
            claim: text("claim")?,
        })
    }
}

/// Opens a Database whose System Tables are in a data directory.
pub(crate) struct HybridClaim {
    data_dir: PathBuf,
    options: S3Options,
    link: Option<Link>,
}

impl HybridClaim {
    fn path(data_dir: &Path) -> PathBuf {
        data_dir.join("_system").join(FILENAME)
    }

    /// Fail if a data directory that is to be opened alone needs S3 too.
    pub fn check_local(data_dir: &Path) -> Result<()> {
        match fs::read(Self::path(data_dir)) {
            Ok(data) => {
                let place = Link::parse(&data)
                    .map(|link| format!(" with its Parts in s3://{}/{}", link.bucket, link.prefix))
                    .unwrap_or_default();
                let directory = data_dir.display();
                Err(Error::validation(format!(
                    "{directory} holds a Database with storage 'hybrid'{place}, and cannot be \
                     opened with storage 'local'"
                )))
            }
            // Whatever is wrong with the directory is left to the opening of its files.
            Err(_) => Ok(()),
        }
    }

    /// Read what `data_dir` says, and fail if these options do not fit it. Writes nothing.
    pub fn read(data_dir: &Path, options: &S3Options) -> Result<Self> {
        let path = Self::path(data_dir);
        let link = match fs::read(&path) {
            Ok(data) => Some(Link::parse(&data).ok_or_else(|| {
                Error::corruption(format!("{}: invalid storage file", path.display()))
            })?),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                None
            }
            Err(error) => return Err(error).at(&path),
        };
        let has_state = SystemTables::exist(data_dir);
        let directory = data_dir.display();
        let fits = |link: &Link| {
            link.bucket == options.bucket
                && link.region == options.region
                && link.prefix == options.prefix
        };
        // One that was never opened may still go elsewhere.
        let link = link.filter(|link| has_state || link.epoch > 0 || fits(link));
        if let Some(link) = &link {
            for (what, is, asked) in [
                ("bucket", &link.bucket, &options.bucket),
                ("region", &link.region, &options.region),
                ("prefix", &link.prefix, &options.prefix),
            ] {
                if is != asked {
                    let (is, asked) = (PyRepr(is), PyRepr(asked));
                    return Err(Error::validation(format!(
                        "{directory} holds a Database with S3 {what} {is}, and cannot be opened \
                         with {asked}"
                    )));
                }
            }
        } else if has_state {
            return Err(Error::validation(format!(
                "{directory} holds a Database with storage 'local', and cannot be opened with \
                 storage 'hybrid'"
            )));
        }
        Ok(Self {
            data_dir: data_dir.to_owned(),
            options: options.clone(),
            link,
        })
    }

    fn save(&self, link: &Link) -> Result<()> {
        replace_file(&Self::path(&self.data_dir), &link.to_bytes())
    }

    /// Save that the claim that was prepared has succeeded.
    pub fn claimed(data_dir: &Path, epoch: u64) -> Result<()> {
        let path = Self::path(data_dir);
        let data = fs::read(&path).at(&path)?;
        let link = Link::parse(&data).ok_or_else(|| Error::corruption("Invalid storage file"))?;
        replace_file(&path, &Link { epoch, ..link }.to_bytes())
    }
}

impl Claimant for HybridClaim {
    const MODE: Mode = Mode::Hybrid;

    fn check(&self, root: Option<&Found>) -> Result<()> {
        let (directory, url) = (self.data_dir.display(), self.options.url());
        let problem = match (&self.link, root) {
            (None, None) => return Ok(()),
            (Some(link), None) if link.epoch == 0 => return Ok(()),
            (Some(_), None) => format!("The Parts of {directory} are not in {url}"),
            (None, Some(_)) => format!(
                "{url} holds the Parts of another data directory than {directory}, which has the \
                 System Tables"
            ),
            (Some(link), Some(found)) if link.database != found.database() => {
                format!("{url} holds the Parts of another data directory than {directory}")
            }
            (Some(link), Some(found))
                if link.epoch == found.epoch() || link.claim == found.token() =>
            {
                return Ok(());
            }
            (Some(_), Some(_)) => format!(
                "{directory} is out of date: another copy of it has been opened with {url} since"
            ),
        };
        Err(Error::validation(problem))
    }

    fn prepare(&mut self, root: Option<&Found>, token: &str) -> Result<String> {
        let database = match &self.link {
            Some(link) => link.database.clone(),
            None => random_id()?,
        };
        let system_dir = self.data_dir.join("_system");
        if system_dir.symlink_metadata().is_err() {
            fs::create_dir(&system_dir).at(&system_dir)?;
            Directory(&self.data_dir).sync()?;
        }
        // Before the claim, so that a crash right after it does not lock this directory out.
        self.save(&Link {
            bucket: self.options.bucket.clone(),
            region: self.options.region.clone(),
            prefix: self.options.prefix.clone(),
            database: database.clone(),
            epoch: root.map_or(0, Found::epoch),
            claim: token.to_owned(),
        })?;
        Ok(database)
    }
}
