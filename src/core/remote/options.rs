//! Where a Database keeps its data.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use crate::core::python::PyRepr;
use crate::error::{Error, Result};

/// The Storage Mode of a Database, and what it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Storage {
    /// Everything in a data directory.
    Local(PathBuf),
    /// The System Tables in a data directory, and the Parts on S3.
    Hybrid(PathBuf, S3Options),
    /// Everything on S3.
    S3(S3Options),
}

impl fmt::Display for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(data_dir) | Self::Hybrid(data_dir, _) => {
                write!(f, "{}", data_dir.display())
            }
            Self::S3(options) => f.write_str(&options.url()),
        }
    }
}

/// Where on S3 a Database is. Credentials come from the environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Options {
    pub bucket: String,
    pub region: String,
    /// The start of the key of every object, without the `/` after it. Nothing but this Database
    /// may use it.
    pub prefix: String,
    /// The URL of another store that speaks the S3 protocol.
    pub endpoint: Option<String>,
    /// How long the owner of the Database may be silent before another process may take over.
    pub lease: Duration,
}

impl S3Options {
    pub const DEFAULT_LEASE: Duration = Duration::from_secs(15);
    const SHORTEST_LEASE: Duration = Duration::from_secs(1);
    const LONGEST_LEASE: Duration = Duration::from_secs(3600);
    /// S3 allows keys of 1024 bytes. This leaves room for Table and column names.
    const LONGEST_PREFIX: usize = 512;

    pub fn new(
        bucket: impl Into<String>,
        region: impl Into<String>,
        prefix: impl Into<String>,
    ) -> Self {
        Self {
            bucket: bucket.into(),
            region: region.into(),
            prefix: prefix.into(),
            endpoint: None,
            lease: Self::DEFAULT_LEASE,
        }
    }

    pub(crate) fn url(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.prefix)
    }

    /// Check the options without a request.
    pub fn validate(&self) -> Result<()> {
        let invalid = |what: &str, value: &str, rule: &str| {
            let message = format!("Invalid S3 {what} {}: {rule}", PyRepr(value));
            Err(Error::validation(message))
        };
        let lower = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
        let bucket = self.bucket.as_bytes();
        let ends = bucket.first().zip(bucket.last());
        if !((3..=63).contains(&bucket.len())
            && bucket.iter().all(|&b| lower(b) || b == b'-' || b == b'.')
            && ends.is_some_and(|(&first, &last)| lower(first) && lower(last)))
        {
            let rule = "it needs 3 to 63 lower-case letters, digits, '-' or '.'";
            return invalid("bucket", &self.bucket, rule);
        }
        if self.region.is_empty() || !self.region.bytes().all(|b| lower(b) || b == b'-') {
            let rule = "it needs a name such as us-east-1";
            return invalid("region", &self.region, rule);
        }
        let part = |part: &str| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'='))
        };
        if self.prefix.len() > Self::LONGEST_PREFIX || !self.prefix.split('/').all(part) {
            let rule = "it needs names of letters, digits, '-', '_', '.' or '=', with one '/' \
                        between them and none at the ends";
            return invalid("prefix", &self.prefix, rule);
        }
        if let Some(endpoint) = &self.endpoint {
            let host = endpoint
                .strip_prefix("https://")
                .or_else(|| endpoint.strip_prefix("http://"));
            // It may hold a password, so the message does not repeat it.
            if host.is_none_or(|host| {
                host.is_empty() || host.contains(['@', '?', '#', ' ']) || host.starts_with('/')
            }) {
                return Err(Error::validation(
                    "Invalid S3 endpoint: it needs a URL such as https://s3.example.com, without \
                     credentials",
                ));
            }
        }
        if !(Self::SHORTEST_LEASE..=Self::LONGEST_LEASE).contains(&self.lease) {
            return Err(Error::validation(
                "Invalid S3 lease: it needs 1 second to 1 hour",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_and_dedicated_place_is_valid() {
        let good = S3Options::new("my-bucket", "us-east-1", "team/db_1");
        good.validate().unwrap();
        for bucket in ["", "ab", "My-bucket", "a/b", "-ab", "ab-"] {
            let bad = S3Options {
                bucket: bucket.into(),
                ..good.clone()
            };
            let message = bad.validate().unwrap_err().message;
            assert!(message.starts_with("Invalid S3 bucket"), "{message}");
        }
        for region in ["", "us east", "US-EAST-1"] {
            let bad = S3Options {
                region: region.into(),
                ..good.clone()
            };
            let message = bad.validate().unwrap_err().message;
            assert!(message.starts_with("Invalid S3 region"), "{message}");
        }
        let long = "a".repeat(513);
        for prefix in [
            "", "/", "a/", "/a", "a//b", "a/../b", ".", "a b", "é", &long,
        ] {
            let bad = S3Options {
                prefix: prefix.into(),
                ..good.clone()
            };
            let message = bad.validate().unwrap_err().message;
            assert!(message.starts_with("Invalid S3 prefix"), "{message}");
        }
    }

    #[test]
    fn an_endpoint_is_a_url_whose_password_is_never_repeated() {
        let with = |endpoint: &str| S3Options {
            endpoint: Some(endpoint.into()),
            ..S3Options::new("my-bucket", "us-east-1", "db")
        };
        with("http://127.0.0.1:9000").validate().unwrap();
        with("https://s3.example.com").validate().unwrap();
        for bad in ["", "s3.example.com", "http://", "https://me:hunter2@host"] {
            let message = with(bad).validate().unwrap_err().message;
            assert!(message.starts_with("Invalid S3 endpoint"), "{message}");
            assert!(!message.contains("hunter2"), "{message}");
        }
    }
}
