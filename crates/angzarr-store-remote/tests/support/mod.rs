//! What the contract tests share: a real SQLite file (the WRITER's store),
//! its books published to a remote projector's hub as the kernel's projector
//! step does after each commit, and served over loopback TCP by
//! angzarr-coordinator-grpc behind a bearer gate. The subscriber's own state
//! (positions, a policy's outputs) is a store of its own, never the
//! writer's.

#![allow(dead_code)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::RemoteProjector;
use angzarr_coordinator::{
    Allowlist, Arrival, AuditSink, Coordinator, Credential, Denied, Gate, NoCommands, Principal,
    Reach, ReadOp, Served as ServedDomains, Unauthenticated,
};
use angzarr_coordinator_grpc::{
    Edge, Listener, Queries, Running, ServedReads, Server, TailHub, WithTail,
};
use angzarr_ports::contract::page;
#[cfg(feature = "purge")]
use angzarr_ports::Purge;
use angzarr_ports::{BoxFuture, EventStore, StreamRef, Write};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_reads::{Query, ReadError, Reads};
use angzarr_store_remote::{Bearer, RemoteStore};
use angzarr_store_sqlite::SqliteStore;
use test_dir::TestDir;
use tonic::transport::{Channel, Endpoint};

/// The token that follows and lists every stream.
pub const FOLLOWER: &str = "follower-secret";
/// A token that owns only the streams whose root is seven bytes of 7.
pub const SEVEN: &str = "seven-secret";
/// A valid token that may read events but not follow or list.
pub const READER: &str = "reader-secret";

/// How long a test waits for what must come.
pub const PATIENCE: Duration = Duration::from_secs(10);
/// How long a test watches for what must not come.
pub const QUIET: Duration = Duration::from_millis(1500);

/// What the gate saw.
#[derive(Default)]
struct Record {
    revoked: BTreeSet<String>,
}

/// A gate of bearer tokens, with a revocation list a test flips.
#[derive(Clone, Default)]
pub struct Tokens {
    state: Arc<Mutex<Record>>,
}

impl Tokens {
    /// From now on `identity` is no longer valid.
    pub fn revoke(&self, identity: &str) {
        self.state
            .lock()
            .unwrap()
            .revoked
            .insert(identity.to_string());
    }
}

impl Gate for Tokens {
    type Identity = &'static str;

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<&'static str>, Unauthenticated>> {
        let follows = Allowlist::none()
            .read(ReadOp::Events)
            .read(ReadOp::Follow)
            .read(ReadOp::ListStreams);
        let principal = credential.and_then(|credential| {
            if credential.secret_matches(FOLLOWER.as_bytes()) {
                Some(Principal::new("follower", follows))
            } else if credential.secret_matches(SEVEN.as_bytes()) {
                Some(Principal::new("seven", follows))
            } else if credential.secret_matches(READER.as_bytes()) {
                Some(Principal::new(
                    "reader",
                    Allowlist::none().read(ReadOp::Events),
                ))
            } else {
                None
            }
        });
        Box::pin(async move { principal.ok_or(Unauthenticated) })
    }

    fn owns(&self, identity: &&'static str, cover: &Cover) -> bool {
        *identity != "seven" || cover.root.as_ref().map(|r| r.value.to_vec()) == Some(vec![7; 16])
    }

    fn still_valid<'a>(&'a self, identity: &'a &'static str) -> BoxFuture<'a, bool> {
        let valid = !self.state.lock().unwrap().revoked.contains(*identity);
        Box::pin(async move { valid })
    }
}

impl AuditSink<&'static str> for Tokens {
    fn denied(&self, _principal: &&'static str, _arrival: Arrival, _denied: &Denied) {}
}

/// A read half serving every domain at loopback: the suites use whatever
/// domains they like.
pub struct Anywhere<R>(pub R);

impl<R> ServedDomains for Anywhere<R> {
    fn reach(&self, _domain: &str) -> Reach {
        Reach::Loopback
    }
}

impl<R: Queries> Queries for Anywhere<R> {
    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.0.events(query)
    }

    fn streams<'a>(
        &'a self,
        domain: Option<&'a str>,
    ) -> Option<BoxFuture<'a, Result<Vec<Cover>, ReadError>>> {
        self.0.streams(domain)
    }
}

/// The writer's store and what serves it: the directory its file is in, the
/// gate, the hub the kernel's projector step publishes to, and where to
/// connect. Dropping it stops the server and removes the file, so a test
/// holds it for as long as it uses the stores.
pub struct Served {
    pub dir: TestDir,
    pub database: PathBuf,
    pub tokens: Tokens,
    pub hub: Arc<TailHub>,
    pub addr: SocketAddr,
    pub writer: Writer,
    running: Option<Running>,
}

/// The writer: the store's one writer, publishing each committed book to the
/// remote projector's hub as the kernel's projector step does (after the
/// commit, in commit order per stream). Writing is never held up by a
/// subscriber.
pub struct Writer {
    pub store: SqliteStore,
    hub: Arc<TailHub>,
}

impl Writer {
    /// `count` events appended to `stream` at its head, as one commit, then
    /// published as the committed book.
    pub async fn append(&self, stream: StreamRef<'_>, count: u64) {
        self.append_sized(stream, count, 0).await;
    }

    /// As [`Writer::append`], each event carrying `bulk` bytes more: books
    /// larger than a default HTTP/2 window, so a subscriber that reads
    /// nothing closes it.
    pub async fn append_sized(&self, stream: StreamRef<'_>, count: u64, bulk: usize) {
        let head = EventStore::head(&self.store, stream)
            .await
            .unwrap()
            .next_sequence;
        let pages: Vec<_> = (head..head + count)
            .map(|n| {
                let mut event = page(n, 1);
                if let Some(angzarr_proto::v1::event_page::Body::Event(any)) = &mut event.body {
                    any.value.resize(bulk.max(any.value.len()), 0);
                }
                event
            })
            .collect();
        self.store
            .write(Write::append(stream.domain, stream, head, &pages))
            .await
            .unwrap();
        self.hub.publish(&EventBook {
            cover: Some(stream.to_cover()),
            pages,
            next_sequence: head + count,
            notices: Vec::new(),
            snapshot: None,
        });
    }

    /// Purge `stream` at its head: its events deleted, ONE tombstone event
    /// recorded at the next sequence (sequences never restart), published
    /// as the committed book it is.
    #[cfg(feature = "purge")]
    pub async fn purge(&self, stream: StreamRef<'_>) {
        let head = EventStore::head(&self.store, stream)
            .await
            .unwrap()
            .next_sequence;
        self.store.purge(stream, head).await.unwrap();
        let tombstone = EventStore::read(&self.store, stream, head, None)
            .await
            .unwrap();
        assert_eq!(
            tombstone.pages.len(),
            1,
            "a purge records one tombstone event"
        );
        self.hub.publish(&EventBook {
            cover: Some(stream.to_cover()),
            next_sequence: tombstone.next_sequence,
            pages: tombstone.pages,
            notices: Vec::new(),
            snapshot: None,
        });
    }
}

/// A fresh store file, served on a loopback port, each subscriber allowed
/// `credit` unsent books.
pub async fn serve_with(name: &str, credit: usize) -> Served {
    let dir = TestDir::new(name);
    let database = dir.path().join("state.db");
    let tokens = Tokens::default();
    let store = SqliteStore::open(&database).await.expect("the file opens");
    let hub = Arc::new(TailHub::new(NonZeroUsize::new(credit).unwrap()));
    let reads = WithTail::new(
        Anywhere(ServedReads::new(
            Reads::new(SqliteStore::open(&database).await.unwrap()),
            Default::default(),
        )),
        Arc::clone(&hub),
    );
    let coordinator =
        Coordinator::new(NoCommands, reads, tokens.clone()).with_audit(Arc::new(tokens.clone()));
    let edge = Edge::new(Arc::new(coordinator));
    let running = Server::builder()
        .add_edge(edge.clone())
        .add_remote_projector(edge)
        .listen(Listener::tcp("127.0.0.1:0".parse().unwrap()))
        .bind()
        .await
        .expect("binds");
    let addr = match running.bound().endpoints() {
        [angzarr_coordinator_grpc::BoundEndpoint::Tcp { addr, .. }] => *addr,
        other => panic!("one tcp listener, not {other:?}"),
    };
    Served {
        dir,
        database,
        tokens,
        writer: Writer {
            store,
            hub: Arc::clone(&hub),
        },
        hub,
        addr,
        running: Some(running),
    }
}

/// A fresh store file served with the default credit (16 books).
pub async fn serve(name: &str) -> Served {
    serve_with(name, 16).await
}

/// The follower's bearer.
pub fn bearer() -> Bearer {
    Bearer::new(FOLLOWER)
}

impl Served {
    /// A channel to the server.
    pub async fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect()
            .await
            .expect("connects over loopback")
    }

    /// The writer's store as `token` reads it from another process.
    pub async fn remote_as(&self, token: &str) -> RemoteStore {
        RemoteStore::new(self.channel().await, Some(Bearer::new(token)))
    }

    /// The writer's store as the follower reads it.
    pub async fn remote(&self) -> RemoteStore {
        RemoteStore::new(self.channel().await, Some(bearer()))
    }

    /// Stop the server (and keep the file).
    pub async fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            running.shutdown().await.expect("stops");
        }
    }
}
