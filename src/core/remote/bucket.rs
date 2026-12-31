//! The objects under one prefix of a bucket, read and written by threads that may block.

use std::future::Future;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path as Key;
use object_store::{
    ClientOptions, Error as StoreError, ObjectStore, ObjectStoreExt as _, PutMode, PutPayload,
    RetryConfig, UpdateVersion,
};
use tokio::runtime::Runtime;

use crate::core::remote::S3Options;
use crate::error::{Error, Result};

/// The variables that hold credentials, or say how to get or encrypt with them. Others, such as
/// one with another bucket or endpoint, are not read, so that they cannot change where data goes.
const VARIABLES: [&str; 13] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_ENDPOINT_URL_STS",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_SERVER_SIDE_ENCRYPTION",
    "AWS_SSE_KMS_KEY_ID",
    "AWS_SSE_BUCKET_KEY_ENABLED",
];

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// For the Root Object, whose writer must notice soon that it no longer reaches S3.
const ROOT_TIMEOUT: Duration = Duration::from_secs(10);
/// For everything else, which may be big.
const DATA_TIMEOUT: Duration = Duration::from_secs(300);

/// Why a conditional write did not succeed.
#[derive(Debug)]
pub(super) enum Refused {
    /// The object is not what the condition says. Nothing was written by this request.
    Conflict,
    /// It was not allowed. Nothing was written.
    Denied(String),
    /// There was no answer, or an error. It may have been written, or still be.
    Unknown(String),
}

/// Requests run on the threads of a runtime of its own, so a caller may be on any thread, also
/// one of another runtime.
pub(crate) struct Bucket {
    root: Arc<dyn ObjectStore>,
    data: Arc<dyn ObjectStore>,
    prefix: String,
    url: String,
    /// None only while it is dropped.
    runtime: Option<Runtime>,
}

impl Bucket {
    pub fn connect(options: &S3Options) -> Result<Self> {
        let failed = |error: StoreError| {
            Error::internal(format!("Could not set up {}: {error}", options.url()))
        };
        let store = |timeout: Duration, retries: usize| -> Result<Arc<dyn ObjectStore>> {
            let mut builder = AmazonS3Builder::new();
            for name in VARIABLES {
                let key = name.to_ascii_lowercase().parse();
                if let (Ok(value), Ok(key)) = (std::env::var(name), key) {
                    builder = builder.with_config(key, value);
                }
            }
            builder = builder
                .with_bucket_name(&options.bucket)
                .with_region(&options.region)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_virtual_hosted_style_request(options.endpoint.is_none())
                .with_client_options(
                    ClientOptions::new()
                        .with_timeout(timeout)
                        .with_connect_timeout(CONNECT_TIMEOUT)
                        .with_allow_http(
                            options
                                .endpoint
                                .as_ref()
                                .is_some_and(|url| url.starts_with("http://")),
                        ),
                )
                .with_retry(RetryConfig {
                    max_retries: retries,
                    retry_timeout: ROOT_TIMEOUT,
                    ..RetryConfig::default()
                });
            if let Some(endpoint) = &options.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            Ok(Arc::new(builder.build().map_err(failed)?))
        };
        Self::over(store(ROOT_TIMEOUT, 2)?, store(DATA_TIMEOUT, 5)?, options)
    }

    pub(crate) fn over(
        root: Arc<dyn ObjectStore>,
        data: Arc<dyn ObjectStore>,
        options: &S3Options,
    ) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("s3")
            .enable_all()
            .build()?;
        Ok(Self {
            root,
            data,
            prefix: options.prefix.clone(),
            url: options.url(),
            runtime: Some(runtime),
        })
    }

    /// `s3://bucket/prefix`.
    pub fn url(&self) -> &str {
        &self.url
    }

    fn key(&self, name: &str) -> std::result::Result<Key, StoreError> {
        Ok(Key::parse(format!("{}/{name}", self.prefix))?)
    }

    fn run<T: Send + 'static>(
        &self,
        work: impl Future<Output = object_store::Result<T>> + Send + 'static,
    ) -> object_store::Result<T> {
        let (sender, receiver) = mpsc::sync_channel(1);
        if let Some(runtime) = &self.runtime {
            runtime.spawn(async move {
                let _ = sender.send(work.await);
            });
        }
        // The sender goes away without an answer only if the request panics.
        receiver.recv().unwrap_or_else(|_| {
            Err(StoreError::Generic {
                store: "S3",
                source: "the request was abandoned".into(),
            })
        })
    }

    fn failed(&self, action: &str, name: &str, error: &StoreError) -> Error {
        Error::internal(format!("Could not {action} {}/{name}: {error}", self.url))
    }

    /// Read the Root Object, with the ETag that a conditional write takes.
    pub(super) fn read_root(&self, name: &str) -> Result<Option<(Vec<u8>, String)>> {
        let read = || {
            let (store, key) = (self.root.clone(), self.key(name)?);
            self.run(async move {
                let object = store.get(&key).await?;
                let tag = object.meta.e_tag.clone().unwrap_or_default();
                Ok((object.bytes().await?.to_vec(), tag))
            })
        };
        match read() {
            Ok(found) => Ok(Some(found)),
            Err(StoreError::NotFound { .. }) => Ok(None),
            // S3 answers so for an object that does not exist, unless the whole bucket may be
            // listed. A policy that gives access to one prefix does not allow that.
            Err(error @ StoreError::PermissionDenied { .. }) => match self.names() {
                Ok(names) if !names.iter().any(|found| found == name) => Ok(None),
                _ => Err(self.failed("read", name, &error)),
            },
            Err(error) => Err(self.failed("read", name, &error)),
        }
    }

    /// Write the Root Object if it still has this ETag, or if there is none, and return the new
    /// ETag.
    pub(super) fn write_root(
        &self,
        name: &str,
        data: Vec<u8>,
        current: Option<&str>,
    ) -> std::result::Result<String, Refused> {
        let mode = match current {
            None => PutMode::Create,
            Some(tag) => PutMode::Update(UpdateVersion {
                e_tag: Some(tag.to_owned()),
                version: None,
            }),
        };
        let write = || {
            let (store, key) = (self.root.clone(), self.key(name)?);
            self.run(async move {
                let payload = PutPayload::from(data);
                store.put_opts(&key, payload, mode.into()).await
            })
        };
        match write() {
            Ok(written) => written
                .e_tag
                .ok_or_else(|| Refused::Unknown("the store gave no ETag".into())),
            Err(StoreError::AlreadyExists { .. } | StoreError::Precondition { .. }) => {
                Err(Refused::Conflict)
            }
            Err(
                error @ (StoreError::PermissionDenied { .. } | StoreError::Unauthenticated { .. }),
            ) => Err(Refused::Denied(error.to_string())),
            Err(error) => Err(Refused::Unknown(error.to_string())),
        }
    }

    /// Read an object, or None if there is none.
    pub fn get(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match self.fetch(name) {
            Ok(data) => Ok(Some(data)),
            Err(StoreError::NotFound { .. }) => Ok(None),
            Err(error) => Err(self.failed("read", name, &error)),
        }
    }

    fn fetch(&self, name: &str) -> object_store::Result<Vec<u8>> {
        let (store, key) = (self.data.clone(), self.key(name)?);
        self.run(async move { Ok(store.get(&key).await?.bytes().await?.to_vec()) })
    }

    /// Write an object that must not exist. One with the same contents is what an earlier try of
    /// this same request left, whose answer was lost.
    pub fn create(&self, name: &str, data: Vec<u8>) -> Result<()> {
        // Shares its bytes between the tries.
        let payload = PutPayload::from(data);
        let mut tries = 0;
        loop {
            tries += 1;
            let write = || {
                let (store, key) = (self.data.clone(), self.key(name)?);
                let payload = payload.clone();
                self.run(async move { store.put_opts(&key, payload, PutMode::Create.into()).await })
            };
            match write() {
                Ok(_) => return Ok(()),
                Err(StoreError::AlreadyExists { .. }) => {
                    return match self.get(name)? {
                        Some(found) if payload.iter().flatten().eq(&found) => Ok(()),
                        Some(_) => Err(Error::internal(format!(
                            "{}/{name} already exists, and is not overwritten",
                            self.url
                        ))),
                        // Another request for this key was in flight, and did not succeed.
                        None if tries < 3 => continue,
                        None => Err(Error::internal(format!(
                            "Could not write {}/{name}: another request is writing it",
                            self.url
                        ))),
                    };
                }
                Err(StoreError::Generic { .. }) if tries < 3 => {}
                Err(error) => return Err(self.failed("write", name, &error)),
            }
        }
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        let delete = || {
            let (store, key) = (self.data.clone(), self.key(name)?);
            self.run(async move { store.delete(&key).await })
        };
        match delete() {
            Ok(()) | Err(StoreError::NotFound { .. }) => Ok(()),
            Err(error) => Err(self.failed("delete", name, &error)),
        }
    }

    /// What is right under the prefix.
    pub(super) fn names(&self) -> Result<Vec<String>> {
        let list = || {
            let (store, prefix) = (self.root.clone(), Key::parse(&self.prefix)?);
            self.run(async move {
                let page = store.list_with_delimiter(Some(&prefix)).await?;
                let objects = page.objects.into_iter().map(|object| object.location);
                Ok(objects
                    .chain(page.common_prefixes)
                    .filter_map(|key| key.filename().map(str::to_owned))
                    .collect())
            })
        };
        list().map_err(|error| self.failed("list", "", &error))
    }
}

impl Drop for Bucket {
    fn drop(&mut self) {
        // Dropping a runtime waits for it, which one of another runtime's threads must not do.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
