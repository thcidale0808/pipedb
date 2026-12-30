//! Read one SQS queue, deleting its messages once their rows are durable.

mod inbox;

use std::error::Error as StdError;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use aws_config::BehaviorVersion;
use aws_config::timeout::TimeoutConfig;
use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::Region;
use aws_sdk_sqs::config::retry::RetryConfig;
use aws_sdk_sqs::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_sqs::types::{DeleteMessageBatchRequestEntry, MessageSystemAttributeName};
use tokio::runtime::{Builder, Runtime};
use tokio::task::{JoinHandle, JoinSet};

use self::inbox::{Deletions, Inbox, Message, RecentIds};
use crate::core::python::PyRepr;
use crate::core::stream::SqsOptions;
use crate::error::{Error, Result};
use crate::pg::server::Log;
use crate::stream::source::{Offsets, Polled, Record, Reports, Source};

/// The most messages that SQS receives or deletes in one request.
const REQUEST_MESSAGES: i32 = 10;

/// How many requests delete messages at the same time.
const DELETE_REQUESTS: usize = 10;

/// How long SQS waits for a message before it answers without one, the longest it can.
const LONG_POLL: Duration = Duration::from_secs(20);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(30);

/// A Server that stops waits for the deletes that have started.
const DELETE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(4);
const DELETE_TIMEOUT: Duration = Duration::from_secs(8);

/// The wait before a failed request is made again, which doubles up to the longest.
const RETRY: Duration = Duration::from_secs(1);
const LONGEST_RETRY: Duration = Duration::from_secs(30);

/// The wait after a request that received nothing new, so that a queue whose visibility timeout
/// is next to nothing does not keep the Stream busy with the same messages.
const NOTHING_NEW: Duration = Duration::from_millis(100);

/// How many malformed messages are remembered, to report each of them once.
const REPORTED: usize = 10_000;

type Received = std::result::Result<Vec<Message>, String>;

pub(crate) struct SqsSource {
    /// Always there until the source is dropped.
    runtime: Option<Runtime>,
    client: Client,
    queue_url: String,
    fifo: bool,
    inbox: Inbox,
    /// The request that is waiting for messages. It goes on between polls.
    receiving: Option<JoinHandle<Received>>,
    next_attempt: Instant,
    retry: Duration,
    receives: Reports,
    deletes: Reports,
    malformed: RecentIds,
}

impl SqsSource {
    /// Read the queue at `queue_url`. It connects once it is polled, to the endpoint of the
    /// region or the one that the Server's environment names, never to one that only the SQL
    /// names: a request carries what identifies the Server to AWS.
    pub fn new(name: &str, queue_url: &str, options: &SqsOptions, log: Arc<Log>) -> Result<Self> {
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| Error::internal(format!("could not start the SQS client: {error}")))?;
        let timeouts = TimeoutConfig::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .operation_attempt_timeout(RECEIVE_TIMEOUT)
            .build();
        // This reads the environment and AWS's own files. Credentials are looked up when a
        // request needs them, and again when they expire.
        let config = runtime.block_on(
            aws_config::defaults(BehaviorVersion::v2026_01_12())
                .region(Region::new(options.region.clone()))
                .timeout_config(timeouts)
                .load(),
        );
        let client = Client::new(&config);
        Ok(Self::with_client(name, queue_url, client, runtime, log))
    }

    fn with_client(
        name: &str,
        queue_url: &str,
        client: Client,
        runtime: Runtime,
        log: Arc<Log>,
    ) -> Self {
        let fifo = SqsOptions::is_fifo(queue_url);
        Self {
            client,
            runtime: Some(runtime),
            queue_url: queue_url.to_owned(),
            fifo,
            inbox: Inbox::new(fifo),
            receiving: None,
            next_attempt: Instant::now(),
            retry: RETRY,
            receives: Reports::new(name, log.clone()),
            deletes: Reports::new(name, log),
            malformed: RecentIds::new(REPORTED),
        }
    }

    async fn receive(client: Client, queue_url: String) -> Received {
        let output = client
            .receive_message()
            .queue_url(queue_url)
            .max_number_of_messages(REQUEST_MESSAGES)
            .wait_time_seconds(LONG_POLL.as_secs() as i32)
            .message_system_attribute_names(MessageSystemAttributeName::MessageGroupId)
            .customize()
            // `poll` tries again itself, and logs why.
            .config_override(aws_sdk_sqs::Config::builder().retry_config(RetryConfig::disabled()))
            .send()
            .await
            .map_err(|error| Self::describe(&error))?;
        let messages = output.messages.unwrap_or_default();
        Ok(messages
            .into_iter()
            .filter_map(|message| {
                Some(Message {
                    id: message.message_id?.into(),
                    receipt: message.receipt_handle?,
                    group: message.attributes.and_then(|mut attributes| {
                        attributes.remove(&MessageSystemAttributeName::MessageGroupId)
                    }),
                    body: message.body,
                })
            })
            .collect())
    }

    /// Wait up to `timeout` for the request that receives messages, starting one if there is none.
    fn received(&mut self, timeout: Duration) -> Option<Received> {
        let runtime = self.runtime.as_ref()?;
        let receiving = self.receiving.get_or_insert_with(|| {
            runtime.spawn(Self::receive(self.client.clone(), self.queue_url.clone()))
        });
        let finished = runtime
            .block_on(async { tokio::time::timeout(timeout, receiving).await })
            .ok()?;
        self.receiving = None;
        Some(finished.unwrap_or_else(|_| Err("the request was given up".into())))
    }

    /// Delete messages whose rows are durable. Those that stay come again, and the inbox knows
    /// them. Until then nothing that follows them in a FIFO queue may be inserted.
    fn delete(&mut self, messages: Vec<Message>) {
        let Some(runtime) = &self.runtime else {
            return;
        };
        if messages.is_empty() {
            return;
        }
        let total = messages.len();
        let deletions = Deletions::new(self.fifo, messages);
        let (left, reason) =
            runtime.block_on(Self::delete_all(&self.client, &self.queue_url, deletions));
        let Some(reason) = reason else {
            self.deletes.recovered();
            return;
        };
        for message in &left {
            self.inbox.block(message);
        }
        let message = format!(
            "could not delete {} of {total} messages from the SQS queue, and deletes them when \
             they come again: {reason}",
            left.len()
        );
        self.deletes.report(reason, &message);
    }

    /// Returns the messages that may not be deleted, and why the first of them is not.
    async fn delete_all(
        client: &Client,
        queue_url: &str,
        mut deletions: Deletions,
    ) -> (Vec<Message>, Option<String>) {
        let mut left = Vec::new();
        let mut reason = None;
        loop {
            let next = deletions.next(REQUEST_MESSAGES as usize * DELETE_REQUESTS);
            if next.is_empty() {
                return (left, reason);
            }
            let mut requests = JoinSet::new();
            for messages in next.chunks(REQUEST_MESSAGES as usize) {
                let (client, queue_url) = (client.clone(), queue_url.to_owned());
                requests.spawn(Self::delete_some(client, queue_url, messages.to_vec()));
            }
            let mut refused = false;
            while let Some(finished) = requests.join_next().await {
                let results = match finished {
                    Ok(Ok(results)) => results,
                    Ok(Err(failure)) => {
                        refused = true;
                        reason.get_or_insert(failure);
                        continue;
                    }
                    Err(_) => {
                        refused = true;
                        reason.get_or_insert_with(|| "the request was given up".into());
                        continue;
                    }
                };
                for (group, failure) in results {
                    match failure {
                        None => deletions.deleted(group),
                        Some(failure) => {
                            reason.get_or_insert(failure);
                            left.extend(deletions.failed(group));
                        }
                    }
                }
            }
            // The next requests would fail too, and the Server may be waiting to stop.
            if refused {
                left.extend(deletions.give_up());
                return (left, reason);
            }
        }
    }

    /// Make one request. Returns for each group whether its message is deleted, or why not.
    async fn delete_some(
        client: Client,
        queue_url: String,
        messages: Vec<(usize, Message)>,
    ) -> std::result::Result<Vec<(usize, Option<String>)>, String> {
        let entries = messages
            .iter()
            .enumerate()
            .map(|(index, (_, message))| {
                DeleteMessageBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(&message.receipt)
                    .build()
            })
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| "the request is invalid".to_owned())?;
        let timeouts = TimeoutConfig::builder()
            .connect_timeout(DELETE_ATTEMPT_TIMEOUT)
            .operation_attempt_timeout(DELETE_ATTEMPT_TIMEOUT)
            .operation_timeout(DELETE_TIMEOUT)
            .build();
        let output = client
            .delete_message_batch()
            .queue_url(queue_url)
            .set_entries(Some(entries))
            .customize()
            .config_override(aws_sdk_sqs::Config::builder().timeout_config(timeouts))
            .send()
            .await
            .map_err(|error| Self::describe(&error))?;
        // Only what SQS says is deleted counts as deleted.
        Ok(messages
            .iter()
            .enumerate()
            .map(|(index, (group, _))| {
                let index = index.to_string();
                if output.successful().iter().any(|entry| entry.id() == index) {
                    return (*group, None);
                }
                let failed = output.failed().iter().find(|entry| entry.id() == index);
                let code = Self::code(failed.map(|entry| entry.code()));
                (*group, Some(code))
            })
            .collect())
    }

    /// What went wrong, in words that are safe to log. AWS's own message is not: when a signature
    /// is wrong it repeats the request, with the session token in it.
    fn describe<E, R>(error: &SdkError<E, R>) -> String
    where
        E: ProvideErrorMetadata + StdError + 'static,
        R: std::fmt::Debug,
    {
        if let SdkError::ServiceError(error) = error {
            return Self::code(error.err().code());
        }
        let mut cause: Option<&(dyn StdError + 'static)> = error.source();
        while let Some(error) = cause {
            if let Some(error) = error.downcast_ref::<CredentialsError>() {
                return match error {
                    CredentialsError::CredentialsNotLoaded(_) => "found no AWS credentials",
                    _ => "could not get AWS credentials",
                }
                .into();
            }
            if let Some(error) = error.downcast_ref::<std::io::Error>() {
                return format!("could not connect: {}", error.kind());
            }
            cause = error.source();
        }
        match error {
            SdkError::TimeoutError(_) => "the request timed out",
            SdkError::DispatchFailure(_) => "could not connect",
            SdkError::ResponseError(_) => "the answer is not one of SQS",
            _ => "the request could not be made",
        }
        .into()
    }

    /// An error code of AWS, if it looks like one.
    fn code(code: Option<&str>) -> String {
        let is_code = |code: &&str| {
            (1..=100).contains(&code.len())
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        };
        code.filter(is_code).unwrap_or("unknown error").to_owned()
    }
}

impl Source for SqsSource {
    /// Never fails: a message stays in the queue until it is deleted.
    fn poll(&mut self, timeout: Duration) -> Result<Polled> {
        if !self.inbox.has_unread() {
            let wait = self.next_attempt.saturating_duration_since(Instant::now());
            if !wait.is_zero() {
                thread::sleep(wait.min(timeout));
                return Ok(Polled::Nothing);
            }
            match self.received(timeout) {
                None => {}
                Some(Ok(messages)) => {
                    self.receives.recovered();
                    self.retry = RETRY;
                    let any = !messages.is_empty();
                    let inserted = self.inbox.receive(messages);
                    self.delete(inserted);
                    if any && !self.inbox.has_unread() {
                        self.next_attempt = Instant::now() + NOTHING_NEW;
                    }
                }
                Some(Err(failure)) => {
                    let message =
                        format!("could not read the SQS queue, and keeps trying: {failure}");
                    self.receives.report(failure, &message);
                    self.next_attempt = Instant::now() + self.retry;
                    self.retry = (self.retry * 2).min(LONGEST_RETRY);
                }
            }
        }
        Ok(match self.inbox.read() {
            Some((offset, body)) => Polled::Record(Record {
                partition: 0,
                offset,
                value: body.map(String::into_bytes),
            }),
            None => Polled::Nothing,
        })
    }

    /// Delete the messages. One that could not be deleted is reported here, as it is not lost.
    fn commit(&mut self, offsets: &Offsets) -> Result<()> {
        if let Some(&end) = offsets.get(&0) {
            let messages = self.inbox.inserted(end);
            self.delete(messages);
        }
        Ok(())
    }

    /// SQS holds back a message group while one of its messages is not deleted.
    fn waits_for_commit(&self) -> bool {
        self.fifo && self.inbox.is_holding()
    }

    /// Leave the message in the queue, which hands it out again, or moves it to its dead-letter
    /// queue if it has one.
    fn skip(&mut self, record: &Record, error: &Error) -> bool {
        let Some((message, following)) = self.inbox.skip(record.offset) else {
            return false;
        };
        if self.malformed.insert(&message.id) {
            let held_back = match following {
                0 => String::new(),
                _ => format!(", and {following} after it in its message group"),
            };
            self.receives.log(&format!(
                "left malformed message {} in the SQS queue{held_back}: {}",
                PyRepr(&message.id),
                error.message
            ));
        }
        true
    }

    fn place(&self, record: &Record) -> String {
        format!("number {}", record.offset)
    }
}

impl Drop for SqsSource {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            // Looking up a host name cannot be interrupted, and nothing waits for the answer.
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    use aws_credential_types::credential_fn::provide_credentials_fn;
    use aws_credential_types::provider::ProvideCredentials;
    use aws_sdk_sqs::config::Credentials;

    use super::*;

    const QUEUE: &str = "http://127.0.0.1:1/000000000000/clicks";

    fn source(endpoint: &str, credentials: impl ProvideCredentials + 'static) -> SqsSource {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let config = aws_sdk_sqs::Config::builder()
            .behavior_version(BehaviorVersion::v2026_01_12())
            .region(Region::new("eu-west-1"))
            .endpoint_url(endpoint)
            .credentials_provider(credentials);
        let client = Client::from_conf(config.build());
        let log = Arc::new(Log::stderr(false));
        SqsSource::with_client("s", QUEUE, client, runtime, log)
    }

    fn failure(source: &mut SqsSource) -> String {
        for _ in 0..100 {
            if let Some(received) = source.received(Duration::from_millis(100)) {
                return received.unwrap_err();
            }
        }
        panic!("the request never ended");
    }

    fn credentials() -> Credentials {
        let token = Some("hunter2-token".into());
        Credentials::new("key", "hunter2", token, None, "test")
    }

    /// Answers one request with an error whose message repeats the request, as AWS's does.
    fn repeating_server(code: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(socket.try_clone().unwrap());
            let (mut head, mut length) = (String::new(), 0);
            while !head.ends_with("\r\n\r\n") {
                let start = head.len();
                reader.read_line(&mut head).unwrap();
                if let Some(value) = head[start..].to_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            reader.read_exact(&mut vec![0; length]).unwrap();
            assert!(head.contains("hunter2-token"), "{head}");
            let body = serde_json::json!({"__type": code, "message": head}).to_string();
            let answer = format!(
                "HTTP/1.1 403 Forbidden\r\ncontent-type: application/x-amz-json-1.0\r\n\
                 content-length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(answer.as_bytes()).unwrap();
        });
        format!("http://{address}")
    }

    #[test]
    fn a_failure_is_described_without_what_aws_repeats() {
        for (code, described) in [
            ("SignatureDoesNotMatch", "SignatureDoesNotMatch"),
            ("not a code: hunter2-token", "unknown error"),
        ] {
            let mut source = source(&repeating_server(code), credentials());
            assert_eq!(failure(&mut source), described);
        }
    }

    #[test]
    fn a_failure_without_an_answer_says_what_is_missing() {
        let mut refused = source("http://127.0.0.1:1", credentials());
        assert_eq!(
            failure(&mut refused),
            "could not connect: connection refused"
        );
        let missing = provide_credentials_fn(|| async {
            Err(CredentialsError::not_loaded("looked for hunter2"))
        });
        let mut anonymous = source("http://127.0.0.1:1", missing);
        assert_eq!(failure(&mut anonymous), "found no AWS credentials");
    }

    #[test]
    fn a_poll_that_fails_waits_before_the_next_request() {
        let mut source = source("http://127.0.0.1:1", credentials());
        for _ in 0..100 {
            let polled = source.poll(Duration::from_millis(20)).unwrap();
            assert!(matches!(polled, Polled::Nothing));
            if source.retry > RETRY {
                break;
            }
        }
        assert_eq!(source.retry, RETRY * 2);
        source.poll(Duration::from_millis(1)).unwrap();
        assert!(source.receiving.is_none());
    }
}
