//! subscriptions.feature's slow subscriber (C-0956), on the kernel's store
//! as an application serves it to subscribers: angzarr-coordinator-grpc's
//! `EventStreamService` (the edge an embedded application's reads are
//! served through), called in process. Its follow holds one book unsent
//! per subscriber, for 20 ms.
//!
//! Every wait is forced, never a sleep hoped long enough: the read half
//! counts the server's reads, so a write is made only once the one before
//! it has been read (each travels as a book of its own), and the gate
//! keeps one token per subscriber's session, so the drop is seen when the
//! slow subscriber's session is let go.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cucumber::{given, then, when};

use angzarr_coordinator::{
    Allowlist, Arrival, Coordinator, Credential, Gate, NoCommands, Principal, Reach, ReadOp,
    Served, Unauthenticated,
};
use angzarr_coordinator_grpc::{error_info, Edge, Follow, Follows, Queries, ServedReads};
use angzarr_embedded::angzarr_ports::{BoxFuture, ChangeToken, CommitWait};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, EventBook, EventPage, Sequence};
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, StreamCursor, SubscribeRequest,
};
use angzarr_reads::{Query, ReadError, Reads};
use tonic::codegen::tokio_stream::{Stream, StreamExt as _};
use tonic::{Request, Status};

use crate::tests::world::Coordinator as World;

/// The served stream of one subscription.
type Books = Pin<Box<dyn Stream<Item = Result<EventBook, Status>> + Send>>;

/// How long a forced wait may take before the step fails.
const PATIENCE: Duration = Duration::from_secs(60);

/// The most commits made while the slow subscriber reads nothing.
const STALL_WRITES: usize = 64;

/// The bearer the slow subscriber presents; any other is another
/// subscriber's.
const SLOW: &[u8] = b"slow";

/// A gate admitting everyone to subscribe, whose identity for the
/// slow subscriber holds a token: while its count is above one, a session
/// of the slow subscriber is open.
#[derive(Clone, Default)]
struct Sessions {
    slow: Arc<()>,
}

impl Gate for Sessions {
    type Identity = Option<Arc<()>>;

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<Option<Arc<()>>>, Unauthenticated>> {
        let slow = credential.is_some_and(|c| c.secret_matches(SLOW));
        let identity = slow.then(|| Arc::clone(&self.slow));
        Box::pin(async move {
            Ok(Principal::new(
                identity,
                Allowlist::none().read(ReadOp::Subscribe),
            ))
        })
    }

    fn owns(&self, _identity: &Option<Arc<()>>, _cover: &Cover) -> bool {
        true
    }
}

/// The served reads of the kernel's store, counting the server's reads.
struct Counted {
    reads: ServedReads<MemoryStore>,
    events: Arc<AtomicUsize>,
}

impl Served for Counted {
    fn reach(&self, aggregate: &str) -> Reach {
        self.reads.reach(aggregate)
    }
}

impl Queries for Counted {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<Cover>, ReadError>> {
        self.reads.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.events.fetch_add(1, Ordering::SeqCst);
        self.reads.events(query)
    }
}

impl Follows for Counted {
    fn next_commit(&self) -> Option<CommitWait> {
        self.reads.next_commit()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.reads.change_token()
    }
}

/// The served edge, its subscribers, and the runtime they run on.
pub(crate) struct Subscribed {
    runtime: tokio::runtime::Runtime,
    edge: Edge<NoCommands, Counted, Sessions>,
    sessions: Sessions,
    /// How many hold the slow token with no session open.
    baseline: usize,
    events: Arc<AtomicUsize>,
    slow: Option<Books>,
    /// What the other subscriber is sent, as it reads on, all along.
    other: Option<tokio::sync::mpsc::UnboundedReceiver<u64>>,
    /// The sequences the slow subscriber received, in order.
    received: Vec<u64>,
    /// How its stream ended.
    ended: Option<Status>,
}

impl std::fmt::Debug for Subscribed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscribed")
            .field("received", &self.received)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

/// A subscription to every stream of `aggregate`, from `seen`, presenting
/// `bearer`.
fn aggregate_from(
    aggregate: &str,
    seen: Vec<StreamCursor>,
    bearer: &[u8],
) -> Request<SubscribeRequest> {
    let mut request = Request::new(SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: aggregate.to_string(),
            edition: None,
            seen,
        })),
    });
    let value = format!("Bearer {}", String::from_utf8_lossy(bearer));
    request
        .metadata_mut()
        .insert("authorization", value.parse().expect("ascii"));
    request
}

/// The next `count` sequences `books` delivers, in time.
async fn take(books: &mut Books, count: usize) -> Vec<u64> {
    let mut got = Vec::new();
    while got.len() < count {
        let next = tokio::time::timeout(PATIENCE, books.next()).await;
        let book = next.expect("in time").expect("open").expect("a book");
        got.extend(book.pages.iter().map(EventPage::plain_sequence));
    }
    got
}

impl Subscribed {
    /// The edge over `store`, serving `aggregate`.
    fn serve(store: &MemoryStore, aggregate: &str) -> Subscribed {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime");
        let served: BTreeMap<String, Reach> = [(aggregate.to_string(), Reach::Ip)].into();
        let events = Arc::new(AtomicUsize::new(0));
        let reads = Counted {
            reads: ServedReads::new(Reads::new(store.clone()), served),
            events: Arc::clone(&events),
        };
        let sessions = Sessions::default();
        let coordinator = Coordinator::new(NoCommands, reads, sessions.clone());
        let follow = Follow {
            poll: Duration::from_secs(3600),
            revalidate_every: NonZeroU32::new(1000).expect("non-zero"),
            buffer: NonZeroUsize::new(1).expect("non-zero"),
            patience: Duration::from_millis(20),
        };
        let edge = Edge::new(Arc::new(coordinator)).with_follow(follow);
        let baseline = Arc::strong_count(&sessions.slow);
        Subscribed {
            runtime,
            edge,
            sessions,
            baseline,
            events,
            slow: None,
            other: None,
            received: Vec::new(),
            ended: None,
        }
    }

    fn subscribe(&self, request: Request<SubscribeRequest>) -> Books {
        let edge = self.edge.clone();
        let subscribed = self
            .runtime
            .block_on(async move { edge.subscribe(request).await });
        subscribed.expect("subscribed").into_inner()
    }

    /// Whether the slow subscriber's every session is let go.
    fn let_go(&self) -> bool {
        Arc::strong_count(&self.sessions.slow) <= self.baseline
    }

    /// Wait until the server has read `count` times.
    fn read_by_server(&self, count: usize) {
        self.runtime.block_on(async {
            let read = tokio::time::timeout(PATIENCE, async {
                while self.events.load(Ordering::SeqCst) < count {
                    tokio::task::yield_now().await;
                }
            });
            read.await.expect("the server reads the commit");
        });
    }
}

#[given(
    regex = r#"^a client subscribed to aggregate "([\w-]+)" and received order "([\w-]+)"'s pages (\d+) to (\d+)$"#
)]
fn subscribed_and_received(w: &mut World, aggregate: String, order: String, first: u64, last: u64) {
    let cover = w.cover(&aggregate, &order);
    assert_eq!(w.pages(&cover).len() as u64, last + 1, "the background's");
    let mut subscribed = Subscribed::serve(&w.store, &aggregate);
    let mut slow = subscribed.subscribe(aggregate_from(&aggregate, Vec::new(), SLOW));
    let mut other = subscribed.subscribe(aggregate_from(&aggregate, Vec::new(), b"other"));
    let count = usize::try_from(last - first + 1).expect("small");
    let received = subscribed.runtime.block_on(take(&mut slow, count));
    assert_eq!(received, (first..=last).collect::<Vec<_>>());
    // The other subscriber reads on, all along.
    let (sent, other_got) = tokio::sync::mpsc::unbounded_channel();
    subscribed.runtime.spawn(async move {
        while let Some(Ok(book)) = other.next().await {
            for page in &book.pages {
                let _ = sent.send(page.plain_sequence());
            }
        }
    });
    subscribed.other = Some(other_got);
    subscribed.slow = Some(slow);
    subscribed.received = received;
    w.subscribed = Some(subscribed);
}

/// The buffer holds one book: commits, each read before the next is made
/// (so each tends to travel as a book of its own), are made until the
/// server has let the slow subscriber go, at most `STALL_WRITES`: two
/// books are already more than it holds unsent.
#[given(
    regex = r#"^the client stopped reading while order "([\w-]+)" committed more events than the server holds unsent for one subscriber$"#
)]
fn stopped_reading(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    for _ in 0..STALL_WRITES {
        let subscribed = w.subscribed.as_ref().expect("subscribed");
        let reads = subscribed.events.load(Ordering::SeqCst);
        w.write(&cover, &["OrderNoteAdded"]);
        let subscribed = w.subscribed.as_ref().expect("subscribed");
        subscribed.read_by_server(reads + 1);
        if subscribed.let_go() {
            return;
        }
    }
}

#[when("the server drops the subscription")]
fn server_drops(w: &mut World) {
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    subscribed.runtime.block_on(async {
        let let_go = tokio::time::timeout(PATIENCE, async {
            while !subscribed.let_go() {
                tokio::task::yield_now().await;
            }
        });
        let_go
            .await
            .expect("the slow subscriber's session is let go");
    });
    let mut books = subscribed.slow.take().expect("the slow subscription");
    let ended = subscribed.runtime.block_on(async {
        loop {
            match tokio::time::timeout(PATIENCE, books.next()).await {
                Ok(Some(Ok(book))) => {
                    let pages = book.pages.iter().map(EventPage::plain_sequence);
                    subscribed.received.extend(pages);
                }
                Ok(Some(Err(status))) => break Some(status),
                Ok(None) => break None,
                Err(_) => panic!("not ended in time"),
            }
        }
    });
    subscribed.ended = ended;
}

#[then(regex = r"^the subscription ends RESOURCE_EXHAUSTED with reason (\w+)$")]
fn ends_exhausted(w: &mut World, reason: String) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let status = subscribed.ended.as_ref().expect("ended with a status");
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
    assert_eq!(error_info(status).map(|info| info.reason), Some(reason));
}

#[then(
    regex = r"^no committed event is lost: a new subscription from the client's cursors receives every page after sequence (\d+)$"
)]
fn resumes_losing_nothing(w: &mut World, after: u64) {
    let cover = w.order();
    let head = w.pages(&cover).len() as u64;
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let received = &subscribed.received;
    assert_eq!(*received, (0..received.len() as u64).collect::<Vec<_>>());
    let next = received.last().map_or(0, |last| last + 1);
    let cursor = StreamCursor {
        cover: Some(cover),
        next_sequence: Some(Sequence::at(next)),
    };
    let mut resumed = subscribed.subscribe(aggregate_from("order", vec![cursor], SLOW));
    let rest = usize::try_from(head - next).expect("small");
    let got = subscribed.runtime.block_on(take(&mut resumed, rest));
    let mut every: Vec<u64> = received.iter().copied().filter(|&s| s > after).collect();
    every.extend(got);
    assert_eq!(every, (after + 1..head).collect::<Vec<_>>());
}

/// The writer's commits all landed while the slow subscriber read
/// nothing, and the other subscriber was sent every page.
#[then("no other subscriber and no writer waited for the slow one")]
fn nobody_waited(w: &mut World) {
    let cover = w.order();
    let head = w.pages(&cover).len() as u64;
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    let mut other = subscribed.other.take().expect("the other subscriber");
    let got = subscribed.runtime.block_on(async {
        let mut got = Vec::new();
        while (got.len() as u64) < head {
            let next = tokio::time::timeout(PATIENCE, other.recv()).await;
            got.push(next.expect("in time").expect("still sent"));
        }
        got
    });
    assert_eq!(got, (0..head).collect::<Vec<_>>());
}
