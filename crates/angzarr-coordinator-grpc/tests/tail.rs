//! The remote projector's push (`Follow`) and `ListStreams`, over loopback
//! TCP behind a gate of bearer tokens, on an in-memory store the test writes
//! and publishes to the hub as the kernel's projector step does. This crate
//! kills its own mutants of the tail with these; the end-to-end contract
//! over a real subscriber is angzarr-store-remote's.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::RemoteProjector;
use angzarr_coordinator::{
    Allowlist, Arrival, AuditSink, Coordinator, Credential, Denied, Gate, NoCommands, Principal,
    Reach, ReadOp, Served as Domains, Unauthenticated,
};
use angzarr_coordinator_grpc::{
    BoundEndpoint, Edge, Listener, Queries, Running, ServedReads, Server, TailHub, WithTail,
};
use angzarr_ports::contract::{main_stream, page};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, EventStore, StreamRef, Write};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_tail::v1::remote_projector_service_client::RemoteProjectorServiceClient;
use angzarr_proto_transport_tail::v1::{FollowRequest, ListStreamsRequest};
use angzarr_reads::{Query, ReadError, Reads};
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Streaming};

const FOLLOWER: &str = "follower-secret";
const SEVEN: &str = "seven-secret";
const READER: &str = "reader-secret";
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
struct Tokens {
    revoked: Arc<Mutex<bool>>,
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
        let valid = !(*self.revoked.lock().unwrap() && *identity == "follower");
        Box::pin(async move { valid })
    }
}

impl AuditSink<&'static str> for Tokens {
    fn denied(&self, _principal: &&'static str, _arrival: Arrival, _denied: &Denied) {}
}

/// A read half serving every domain at loopback.
struct Anywhere<R>(R);

impl<R> Domains for Anywhere<R> {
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

struct Served {
    store: MemoryStore,
    hub: Arc<TailHub>,
    tokens: Tokens,
    addr: SocketAddr,
    _running: Running,
}

async fn serve(max_credit: usize) -> Served {
    let store = MemoryStore::default();
    let hub = Arc::new(TailHub::new(NonZeroUsize::new(max_credit).unwrap()));
    let tokens = Tokens::default();
    let reads = WithTail::new(
        Anywhere(ServedReads::new(
            Reads::new(store.clone()),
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
        [BoundEndpoint::Tcp { addr, .. }] => *addr,
        other => panic!("one tcp listener, not {other:?}"),
    };
    Served {
        store,
        hub,
        tokens,
        addr,
        _running: running,
    }
}

impl Served {
    async fn channel(&self) -> Channel {
        Endpoint::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect()
            .await
            .expect("connects")
    }

    /// `count` events appended to `stream`, then published as committed.
    async fn append(&self, stream: StreamRef<'_>, count: u64) {
        let head = EventStore::head(&self.store, stream)
            .await
            .unwrap()
            .next_sequence;
        let pages: Vec<_> = (head..head + count).map(|n| page(n, 1)).collect();
        self.store
            .write(Write::append(stream, head, &pages))
            .await
            .unwrap();
        self.hub.publish(&EventBook {
            cover: Some(stream.to_cover()),
            pages,
            next_sequence: head + count,
            snapshot: None,
            notices: Vec::new(),
        });
    }
}

fn account(n: u8) -> StreamRef<'static> {
    main_stream("account", n)
}

fn presenting<T>(message: T, token: Option<&str>) -> Request<T> {
    let mut request = Request::new(message);
    if let Some(token) = token {
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
        );
    }
    request
}

fn follow(domains: &[&str], credit: u32) -> FollowRequest {
    FollowRequest {
        name: "t".to_string(),
        domains: domains.iter().map(|d| d.to_string()).collect(),
        credit,
    }
}

async fn joined(served: &Served, token: &str, request: FollowRequest) -> Streaming<EventBook> {
    RemoteProjectorServiceClient::new(served.channel().await)
        .follow(presenting(request, Some(token)))
        .await
        .expect("joins")
        .into_inner()
}

async fn next(books: &mut Streaming<EventBook>) -> EventBook {
    tokio::time::timeout(PATIENCE, books.message())
        .await
        .expect("in time")
        .expect("no error")
        .expect("open")
}

async fn listed(served: &Served, token: &str, domain: Option<&str>) -> Vec<Cover> {
    let mut covers = RemoteProjectorServiceClient::new(served.channel().await)
        .list_streams(presenting(
            ListStreamsRequest {
                domain: domain.map(str::to_string),
            },
            Some(token),
        ))
        .await
        .expect("lists")
        .into_inner();
    let mut out = Vec::new();
    while let Some(cover) = covers.message().await.unwrap() {
        out.push(cover);
    }
    out
}

/// Why: ListStreams answers every stream, one domain's with the filter, and
/// only what the identity owns; the query service lists the same.
#[tokio::test]
async fn list_streams_answers_the_owned_streams_and_a_domain() {
    let served = serve(8).await;
    for stream in [main_stream("ledger", 1), account(2), account(1), account(7)] {
        served.append(stream, 1).await;
    }
    let all = listed(&served, FOLLOWER, None).await;
    assert_eq!(all.len(), 4);
    let accounts = listed(&served, FOLLOWER, Some("account")).await;
    assert_eq!(accounts, all[..3]);
    assert!(listed(&served, FOLLOWER, Some("none")).await.is_empty());
    assert_eq!(
        listed(&served, SEVEN, None).await,
        [account(7).to_cover()],
        "owned only"
    );
    let mut query = EventQueryServiceClient::new(served.channel().await);
    let mut covers = query
        .list_streams(presenting((), Some(FOLLOWER)))
        .await
        .unwrap()
        .into_inner();
    let mut over_query = Vec::new();
    while let Some(cover) = covers.message().await.unwrap() {
        over_query.push(cover);
    }
    assert_eq!(over_query, all);
}

/// Why: pushed books keep each stream's commit order, whole, no snapshot,
/// and only the followed domains' and the owned streams'.
#[tokio::test]
async fn the_push_is_ordered_scoped_and_owned() {
    let served = serve(16).await;
    let mut books = joined(&served, SEVEN, follow(&["account"], 8)).await;
    assert_eq!(served.hub.subscribers(), 1);
    served.append(main_stream("ledger", 7), 1).await;
    served.append(account(1), 1).await;
    served.append(account(7), 2).await;
    served.append(account(7), 1).await;
    let first = next(&mut books).await;
    assert_eq!(first.cover, Some(account(7).to_cover()));
    assert_eq!(
        first.pages.iter().map(|p| p.sequence).collect::<Vec<_>>(),
        [0, 1]
    );
    assert!(first.snapshot.is_none());
    let second = next(&mut books).await;
    assert_eq!(second.pages[0].sequence, 2);
}

/// Why: credit is what a join may be sent: a request of 0 takes the default
/// (capped by the hub's maximum), a larger one is capped, and past it the
/// subscriber is dropped RESOURCE_EXHAUSTED after what it was sent, the
/// writer never held up.
#[tokio::test]
async fn credit_is_defaulted_capped_and_spent() {
    let served = serve(3).await;
    for asked in [0, 100] {
        let mut books = joined(&served, FOLLOWER, follow(&["account"], asked)).await;
        let mut held = 0;
        tokio::time::timeout(PATIENCE, async {
            for _ in 0..5 {
                served.append(account(1), 1).await;
            }
        })
        .await
        .expect("the writer is not held up");
        let ended = loop {
            match books.message().await {
                Ok(Some(_)) => held += 1,
                Ok(None) => panic!("ended with no status"),
                Err(status) => break status,
            }
        };
        assert_eq!(
            (held, ended.code()),
            (3, Code::ResourceExhausted),
            "{asked}"
        );
        assert_eq!(served.hub.subscribers(), 0);
    }
}

/// Why: a subscriber that went away is forgotten, and one that follows no
/// domain is refused.
#[tokio::test]
async fn a_gone_subscriber_is_forgotten_and_a_scopeless_one_refused() {
    let served = serve(8).await;
    let books = joined(&served, FOLLOWER, follow(&["account"], 4)).await;
    assert_eq!(served.hub.subscribers(), 1);
    drop(books);
    tokio::time::timeout(PATIENCE, async {
        loop {
            served.append(account(1), 1).await;
            if served.hub.subscribers() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("forgotten");
    let refused = RemoteProjectorServiceClient::new(served.channel().await)
        .follow(presenting(follow(&[], 4), Some(FOLLOWER)))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
}

/// Why: the bearer gate: none or wrong is UNAUTHENTICATED, a valid one
/// without the operation PERMISSION_DENIED, on both RPCs; a revoked
/// subscriber is ended UNAUTHENTICATED at its next book.
#[tokio::test]
async fn the_gate_refuses_by_kind() {
    let served = serve(8).await;
    let mut client = RemoteProjectorServiceClient::new(served.channel().await);
    for (token, code) in [
        (None, Code::Unauthenticated),
        (Some("wrong"), Code::Unauthenticated),
        (Some(READER), Code::PermissionDenied),
    ] {
        let refused = client
            .follow(presenting(follow(&["account"], 2), token))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), code, "follow {token:?}");
        let refused = client
            .list_streams(presenting(ListStreamsRequest { domain: None }, token))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), code, "list {token:?}");
    }
    assert_eq!(served.hub.subscribers(), 0);

    let mut books = joined(&served, FOLLOWER, follow(&["account"], 8)).await;
    served.append(account(1), 1).await;
    next(&mut books).await;
    *served.tokens.revoked.lock().unwrap() = true;
    served.append(account(1), 1).await;
    let ended = tokio::time::timeout(PATIENCE, books.message())
        .await
        .expect("in time")
        .unwrap_err();
    assert_eq!(ended.code(), Code::Unauthenticated);
}

/// Why: the hub's name and count are what the registry and a test see.
#[tokio::test]
async fn the_hub_names_itself_and_ignores_a_book_with_no_cover() {
    let served = serve(2).await;
    assert_eq!(served.hub.name(), "tail");
    let _books = joined(&served, FOLLOWER, follow(&["account"], 2)).await;
    served.hub.publish(&EventBook::default());
    assert_eq!(served.hub.subscribers(), 1, "nothing to send, none dropped");
}

/// Why: credit is spent a book at a time, whether or not the subscriber keeps
/// up: one that reads every book as it comes still ends after its credit's
/// worth, and not before.
#[tokio::test]
async fn a_subscriber_that_keeps_up_is_still_dropped_when_its_credit_is_spent() {
    let served = serve(8).await;
    let mut books = joined(&served, FOLLOWER, follow(&["account"], 3)).await;
    for sequence in 0..3 {
        served.append(account(1), 1).await;
        assert_eq!(next(&mut books).await.pages[0].sequence, sequence);
        assert_eq!(served.hub.subscribers(), 1, "within its credit");
    }
    served.append(account(1), 1).await;
    let ended = tokio::time::timeout(PATIENCE, books.message())
        .await
        .expect("in time")
        .unwrap_err();
    assert_eq!(ended.code(), Code::ResourceExhausted);
    assert_eq!(served.hub.subscribers(), 0);
}
