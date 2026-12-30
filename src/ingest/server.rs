//! The HTTP API: `POST /v1/ingest/<target>` with one JSON object.
//!
//! Each connection carries one request, on a thread of its own. The answer is `202 Accepted` only
//! after the record is durable in the Staging Table. No request runs SQL.

use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::core::database::Database;
use crate::core::jsonl::Record;
use crate::core::python::PyRepr;
use crate::core::staging::Staging;
use crate::error::{Code, Error, Result};
use crate::ingest::config::{IngestConfig, Token};
use crate::ingest::http::{Connection, Failure, Response};
use crate::pg::server::{Log, os_error_message};

const PATH: &str = "/v1/ingest/";

/// The most bytes of one record.
const MAX_RECORD: usize = 1024 * 1024;

/// Fewer than the Postgres connections, as both use file descriptors that Parts need too.
const MAX_CONNECTIONS: usize = 64;

/// For a whole request to arrive.
const REQUEST_TIME: Duration = Duration::from_secs(10);
/// For the requests in progress when the API stops.
const STOP_TIME: Duration = Duration::from_secs(15);

struct Shared {
    db: Arc<Database>,
    log: Log,
    token: Token,
    targets: HashMap<String, Staging>,
    stop: AtomicBool,
    connections: Mutex<usize>,
    /// Signalled when a connection ends.
    ended: Condvar,
}

impl Shared {
    fn connections(&self) -> MutexGuard<'_, usize> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn serve(&self, stream: TcpStream) {
        let Ok(mut connection) = Connection::new(stream, REQUEST_TIME) else {
            return;
        };
        let response = match self.accept(&mut connection) {
            Ok(id) => Response::staged(id),
            Err(Failure::Answer(response)) => response,
            Err(Failure::Gone) => return,
        };
        // A client that has gone does not learn that its record is staged.
        let _ = connection.answer(&response);
    }

    /// Stage the record of one request, and return its Operation ID.
    fn accept(&self, connection: &mut Connection) -> std::result::Result<u64, Failure> {
        let head = connection.head()?;
        // First, so that others cannot find out which targets there are, or send a body.
        if !head
            .bearer
            .as_ref()
            .is_some_and(|given| self.token.matches(given))
        {
            let response = Response::error(401, "The request needs a valid bearer token");
            return Err(response.with_header("WWW-Authenticate: Bearer").into());
        }
        let Some(name) = head.path.strip_prefix(PATH) else {
            let message = format!("The only path is {PATH}<target>");
            return Err(Response::error(404, message).into());
        };
        let Some(staging) = self.targets.get(name) else {
            let message = format!("There is no target {}", PyRepr(name));
            return Err(Response::error(404, message).into());
        };
        if head.method != "POST" {
            let response = Response::error(405, "Records are sent with POST");
            return Err(response.with_header("Allow: POST").into());
        }
        let body = connection.body(&head, MAX_RECORD)?;
        let record = Self::record(body)?;
        Ok(self.db.stage(staging, record).map_err(|error| {
            if error.code == Code::Locked {
                return Response::error(503, "The Server is stopping");
            }
            self.log.warning(&format!(
                "Could not stage a record for target {}: {error}",
                PyRepr(name)
            ));
            Response::error(500, "The record could not be saved")
        })?)
    }

    /// The text of a record. Whether it fits the target Table is for the Stream to say.
    fn record(body: Vec<u8>) -> std::result::Result<String, Response> {
        serde_json::from_slice::<Record>(&body)
            .ok()
            .and_then(|_| String::from_utf8(body).ok())
            .ok_or_else(|| Response::error(400, "The body is not one JSON object"))
    }
}

/// Counts a connection until its thread ends, however it ends.
struct Admission(Arc<Shared>);

impl Admission {
    /// None if there are too many already.
    fn of(shared: &Arc<Shared>) -> Option<Self> {
        let mut connections = shared.connections();
        if *connections >= MAX_CONNECTIONS {
            return None;
        }
        *connections += 1;
        Some(Self(shared.clone()))
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        *self.0.connections() -= 1;
        self.0.ended.notify_all();
    }
}

/// The running API. The caller closes the Database after it.
pub struct IngestServer {
    shared: Arc<Shared>,
    address: SocketAddr,
    acceptor: JoinHandle<()>,
}

impl IngestServer {
    /// Create what each target needs, then listen.
    pub fn start(db: Arc<Database>, config: IngestConfig, log: Log) -> Result<Self> {
        // First, so that an address in use changes nothing in the Database.
        let listener = TcpListener::bind(config.listen).map_err(|error| {
            let reason = os_error_message(&error);
            Error::internal(format!("ingestion on {}: {reason}", config.listen))
        })?;
        let address = listener.local_addr()?;
        let targets = config
            .targets
            .iter()
            .map(|(name, table)| Ok((name.clone(), db.ensure_ingestion(name, table)?)))
            .collect::<Result<_>>()?;
        let shared = Arc::new(Shared {
            db,
            log,
            token: config.token,
            targets,
            stop: AtomicBool::new(false),
            connections: Mutex::default(),
            ended: Condvar::new(),
        });
        let accepting = shared.clone();
        let acceptor = thread::Builder::new()
            .name("ingest".into())
            .spawn(move || Self::accept(&listener, &accepting))?;
        Ok(Self {
            shared,
            address,
            acceptor,
        })
    }

    pub fn address(&self) -> SocketAddr {
        self.address
    }

    fn accept(listener: &TcpListener, shared: &Arc<Shared>) {
        while !shared.stop.load(Ordering::SeqCst) {
            let accepted = listener.accept();
            if shared.stop.load(Ordering::SeqCst) {
                break;
            }
            match accepted {
                Ok((stream, _)) => Self::spawn(shared, stream),
                // Such as too many open files; do not spin while it lasts.
                Err(_) => thread::sleep(Duration::from_millis(50)),
            }
        }
    }

    /// Serve a connection on its own thread, or refuse it if there are too many.
    fn spawn(shared: &Arc<Shared>, stream: TcpStream) {
        let Some(admission) = Admission::of(shared) else {
            return Connection::refuse(stream);
        };
        // Without a thread, the connection is closed and the client gets no answer.
        let _ = thread::Builder::new()
            .name("ingest-request".into())
            .spawn(move || admission.0.serve(stream));
    }

    /// Accept no more, and wait for the requests in progress.
    pub fn shutdown(self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        // Wake the acceptor. An address for every interface is not one to connect to.
        let mut address = self.address;
        if address.ip().is_unspecified() {
            address.set_ip(match address {
                SocketAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                SocketAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
            });
        }
        if TcpStream::connect_timeout(&address, Duration::from_secs(1)).is_ok() {
            let _ = self.acceptor.join();
        }
        let _ =
            self.shared
                .ended
                .wait_timeout_while(self.shared.connections(), STOP_TIME, |open| *open > 0);
    }
}
