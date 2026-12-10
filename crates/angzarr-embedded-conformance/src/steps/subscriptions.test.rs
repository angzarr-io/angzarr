//! subscriptions.feature's slow subscriber (C-0956), its aggregate
//! subscriptions across editions (C-1081, C-1082) and its ListStreams
//! refused a caller not allowed it (C-1086), on the kernel's store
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
use angzarr_embedded::angzarr_router::error::GrpcCode;
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{Cover, EventBook, EventPage, Sequence};
use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamService;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, OneEdition, StreamCursor, SubscribeRequest,
};
use angzarr_reads::{Query, ReadError, Reads};
use tonic::codegen::tokio_stream::{Stream, StreamExt as _};
use tonic::{Request, Status};

use crate::tests::world::Coordinator as World;

/// The served stream of one subscription.
type Books = Pin<Box<dyn Stream<Item = Result<EventBook, Status>> + Send>>;

/// How long a forced wait may take before the step fails.
const PATIENCE: Duration = Duration::from_secs(60);

/// The slow subscriber's follow: one book held unsent, for 20 ms; live by
/// the push alone.
const HOLDS_ONE: Follow = Follow {
    poll: Duration::from_secs(3600),
    revalidate_every: NonZeroU32::new(1000).expect("non-zero"),
    buffer: NonZeroUsize::new(1).expect("non-zero"),
    patience: Duration::from_millis(20),
};

/// A client that reads only when a step asks: its books are held, for as
/// long as a step may take; live by the push alone.
const PATIENT: Follow = Follow {
    poll: Duration::from_secs(3600),
    revalidate_every: NonZeroU32::new(1000).expect("non-zero"),
    buffer: NonZeroUsize::new(64).expect("non-zero"),
    patience: PATIENCE,
};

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
    /// A client's subscription (any but the slow subscriber), and the
    /// books it was sent so far, in order.
    client: Option<Books>,
    delivered: Vec<EventBook>,
}

impl std::fmt::Debug for Subscribed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscribed")
            .field("received", &self.received)
            .field("ended", &self.ended)
            .finish_non_exhaustive()
    }
}

/// A subscription to every stream of `aggregate` in every edition, from
/// `seen`, presenting `bearer`.
fn aggregate_from(
    aggregate: &str,
    seen: Vec<StreamCursor>,
    bearer: &[u8],
) -> Request<SubscribeRequest> {
    aggregate_in(aggregate, None, seen, bearer)
}

/// A subscription to every stream of `aggregate`, from `seen`, presenting
/// `bearer`: in every edition (`one` `None`), or on one edition's timeline.
fn aggregate_in(
    aggregate: &str,
    one: Option<OneEdition>,
    seen: Vec<StreamCursor>,
    bearer: &[u8],
) -> Request<SubscribeRequest> {
    let mut request = Request::new(SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: aggregate.to_string(),
            edition: one,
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
    fn serve(store: &MemoryStore, aggregate: &str, follow: Follow) -> Subscribed {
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
            client: None,
            delivered: Vec::new(),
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
    let mut subscribed = Subscribed::serve(&w.store, &aggregate, HOLDS_ONE);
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
/// server has let the slow subscriber go: two books are already more than
/// it holds unsent. No count of commits is enough on its own: a slow
/// subscription the scheduler starves reads every commit made meanwhile in
/// one book, which its buffer holds, so the commits go on until it is let
/// go, for at most `PATIENCE`.
#[given(
    regex = r#"^the client stopped reading while order "([\w-]+)" committed more events than the server holds unsent for one subscriber$"#
)]
fn stopped_reading(w: &mut World, order: String) {
    let cover = w.cover("order", &order);
    let start = std::time::Instant::now();
    while start.elapsed() < PATIENCE {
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

// ------------------------------------------- an aggregate across editions

/// `cover` in `edition` (`None`: main).
fn in_edition(cover: &Cover, edition: Option<&str>) -> Cover {
    crate::tests::editions::in_edition(cover, edition)
}

/// A fork from `parent` (`None`: main) into `edition` at `at`, then
/// `count` events of the stream's own after it, as ForkStream and the
/// stream's writers leave them.
fn fork_with_own(
    w: &mut World,
    order: &str,
    parent: Option<&str>,
    edition: &str,
    at: u64,
    count: usize,
) {
    let cover = in_edition(&w.cover("order", order), Some(edition));
    w.fork_from(&cover, parent, at).expect("forked");
    w.write(&cover, &vec!["OrderNoteAdded"; count]);
}

#[given(
    regex = r#"^order "([\w-]+)" is forked (?:from edition "([\w-]+)" )?into edition "([\w-]+)" at sequence (\d+), with (?:one event|events) of its own at (\d+)(?: and (\d+))?$"#
)]
fn forked_with_own(
    w: &mut World,
    order: String,
    parent: String,
    edition: String,
    at: u64,
    first: u64,
    second: String,
) {
    assert_eq!(first, at + 1, "its own events follow its fork");
    let count = if second.is_empty() { 1 } else { 2 };
    let parent = (!parent.is_empty()).then_some(parent.as_str());
    fork_with_own(w, &order, parent, &edition, at, count);
}

#[when(
    regex = r#"^a client subscribes to aggregate "(\w+)" (?:with no cursors and no edition|in edition "([\w-]+)" only, with no cursors)$"#
)]
fn client_subscribes(w: &mut World, aggregate: String, edition: String) {
    let one = (!edition.is_empty()).then_some(OneEdition {
        name: Some(edition),
    });
    let mut subscribed = Subscribed::serve(&w.store, &aggregate, PATIENT);
    let request = aggregate_in(&aggregate, one, Vec::new(), b"client");
    subscribed.client = Some(subscribed.subscribe(request));
    w.subscribed = Some(subscribed);
}

/// The fork and its event commit after the subscription opened: what
/// carries them to the client is the live half.
#[when(
    regex = r#"^order "([\w-]+)" is then forked into edition "([\w-]+)" at sequence (\d+), and gains one event of its own in "[\w-]+" at (\d+)$"#
)]
fn then_forked(w: &mut World, order: String, edition: String, at: u64, own: u64) {
    assert_eq!(own, at + 1, "its own event follows its fork");
    fork_with_own(w, &order, None, &edition, at, 1);
}

/// The pages of `cover`'s stream the client was sent under `cover`, in
/// order.
fn sent_under(subscribed: &Subscribed, cover: &Cover) -> Vec<EventPage> {
    subscribed
        .delivered
        .iter()
        .filter(|book| book.cover.as_ref() == Some(cover))
        .flat_map(|book| book.pages.iter().cloned())
        .collect()
}

/// The pages sent under `cover`, once at least `count` have come, in
/// time.
fn sent(w: &mut World, cover: &Cover, count: usize) -> Vec<EventPage> {
    let subscribed = w.subscribed.as_mut().expect("subscribed");
    let mut client = subscribed.client.take().expect("a client's subscription");
    while sent_under(subscribed, cover).len() < count {
        let next = subscribed
            .runtime
            .block_on(async { tokio::time::timeout(PATIENCE, client.next()).await });
        let book = next.expect("in time").expect("open").expect("a book");
        subscribed.delivered.push(book);
    }
    subscribed.client = Some(client);
    sent_under(subscribed, cover)
}

fn sequences(pages: &[EventPage]) -> Vec<u64> {
    pages.iter().map(EventPage::plain_sequence).collect()
}

#[then(
    regex = r#"^the client receives order "([\w-]+)"'s main pages (\d+) to (\d+), under covers naming the main timeline$"#
)]
fn receives_main(w: &mut World, order: String, first: u64, last: u64) {
    let cover = w.cover("order", &order);
    let count = usize::try_from(last - first + 1).expect("small");
    let got = sent(w, &cover, count);
    assert_eq!(sequences(&got), (first..=last).collect::<Vec<_>>());
    assert_eq!(got, w.pages(&cover)[first as usize..=last as usize]);
}

#[then(
    regex = r#"^it receives order "([\w-]+)"'s pages (\d+) and (\d+) of edition "([\w-]+)", under covers naming "[\w-]+"(?:, once each, after they commit)?$"#
)]
fn receives_editions(w: &mut World, order: String, first: u64, second: u64, edition: String) {
    let cover = in_edition(&w.cover("order", &order), Some(&edition));
    let got = sent(w, &cover, 2);
    assert_eq!(sequences(&got), [first, second], "once each");
    let own = w.pages(&cover);
    assert_eq!(
        got,
        [own[first as usize].clone(), own[second as usize].clone()]
    );
}

#[then("it receives no main page twice under an edition's cover")]
fn no_main_page_twice(w: &mut World) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    let mut seen = std::collections::BTreeSet::new();
    for book in &subscribed.delivered {
        let cover = book.cover.clone().expect("a cover");
        for page in &book.pages {
            let at = (
                cover.edition.clone(),
                cover.root.clone(),
                page.plain_sequence(),
            );
            assert!(seen.insert(format!("{at:?}")), "sent twice: {at:?}");
        }
    }
    let main: Vec<&EventPage> = subscribed
        .delivered
        .iter()
        .filter(|book| book.cover.as_ref().is_some_and(|c| c.edition.is_none()))
        .flat_map(|book| &book.pages)
        .collect();
    let under_editions = subscribed
        .delivered
        .iter()
        .filter(|book| book.cover.as_ref().is_some_and(|c| c.edition.is_some()))
        .flat_map(|book| &book.pages);
    for page in under_editions {
        assert!(
            !main.contains(&page),
            "a main page under an edition: {page:?}"
        );
    }
}

/// The stream is the one the background spoke of.
#[then(
    regex = r#"^the client receives order "[\w-]+"'s main pages 0 to (\d+), edition "([\w-]+)"'s pages (\d+ and \d+), then edition "([\w-]+)"'s fork event at (\d+) and its own page (\d+), in that order$"#
)]
fn receives_through_ancestors(
    w: &mut World,
    last_main: u64,
    parent: String,
    parent_pages: String,
    edition: String,
    fork: u64,
    own: u64,
) {
    let main = w.order();
    let cover = in_edition(&main, Some(&edition));
    let count = usize::try_from(own + 1).expect("small");
    let got = sent(w, &cover, count);
    assert_eq!(sequences(&got), (0..=own).collect::<Vec<_>>(), "in order");
    assert_eq!(got, w.pages(&cover), "the edition's timeline as it reads");
    let at = |n: u64| &got[n as usize];
    let mains = w.pages(&main);
    assert_eq!(&got[..=last_main as usize], &mains[..=last_main as usize]);
    let parents = w.pages(&in_edition(&main, Some(&parent)));
    for n in parent_pages.split(" and ") {
        let n: u64 = n.parse().expect("a sequence");
        assert_eq!(at(n), &parents[n as usize], "the parent's page {n}");
    }
    assert!(
        angzarr_embedded::angzarr_ports::is_fork(at(fork)),
        "its fork"
    );
    assert_ne!(
        parents.get(own as usize),
        Some(at(own)),
        "its own, not its parent's"
    );
}

#[then(regex = r#"^every book's cover names edition "([\w-]+)"$"#)]
fn every_cover_names(w: &mut World, edition: String) {
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    assert!(!subscribed.delivered.is_empty());
    for book in &subscribed.delivered {
        let named = book.cover.as_ref().and_then(|c| c.edition.as_deref());
        assert_eq!(named, Some(edition.as_str()), "{book:?}");
    }
}

#[then(regex = r#"^it receives no page of edition "([\w-]+)" at or after sequence (\d+)$"#)]
fn receives_no_later_page_of(w: &mut World, edition: String, from: u64) {
    let cover = in_edition(&w.order(), Some(&edition));
    let later: Vec<EventPage> = w.pages(&cover).split_off(from as usize);
    assert!(!later.is_empty(), "the edition has pages from {from}");
    let subscribed = w.subscribed.as_ref().expect("subscribed");
    for book in &subscribed.delivered {
        for page in &book.pages {
            assert!(!later.contains(page), "{page:?}");
        }
    }
}

// ------------------------------------------------- ListStreams, denied

/// A gate giving every caller the allowlist the scenario says: ListStreams
/// or nothing.
#[derive(Clone, Copy)]
struct Listers {
    may_list: bool,
}

impl Gate for Listers {
    type Identity = ();

    fn identify<'a>(
        &'a self,
        _arrival: Arrival,
        _credential: Option<&'a Credential>,
    ) -> BoxFuture<'a, Result<Principal<()>, Unauthenticated>> {
        let allowlist = match self.may_list {
            true => Allowlist::none().read(ReadOp::ListStreams),
            false => Allowlist::none(),
        };
        Box::pin(async move { Ok(Principal::new((), allowlist)) })
    }

    fn owns(&self, _identity: &(), _cover: &Cover) -> bool {
        true
    }
}

/// A caller of ListStreams on the kernel's store served through the edge:
/// whether it may list, and what it was answered.
#[derive(Debug)]
pub(crate) struct Listing {
    may_list: bool,
    answered: Option<Result<Vec<Cover>, Status>>,
}

#[given(regex = r#"^payment "([\w-]+)" has events on the main timeline$"#)]
fn payment_has_events(w: &mut World, payment: String) {
    let cover = w.cover("payment", &payment);
    w.write(&cover, &["PaymentNoted", "PaymentNoted"]);
}

#[given("the caller is not allowed to list streams")]
fn not_allowed_to_list(w: &mut World) {
    w.listing = Some(Listing {
        may_list: false,
        answered: None,
    });
}

#[when("the caller calls ListStreams")]
fn calls_list_streams(w: &mut World) {
    use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
    use angzarr_proto_transport_distributed::v1::ListStreamsRequest;

    let listing = w.listing.as_mut().expect("a caller");
    let served: BTreeMap<String, Reach> = ["order", "payment"]
        .into_iter()
        .map(|aggregate| (aggregate.to_string(), Reach::Ip))
        .collect();
    let reads = ServedReads::new(Reads::new(w.store.clone()), served);
    let gate = Listers {
        may_list: listing.may_list,
    };
    let edge = Edge::new(Arc::new(Coordinator::new(NoCommands, reads, gate)));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let request = Request::new(ListStreamsRequest { aggregate: None });
    listing.answered = Some(runtime.block_on(async {
        let covers = edge.list_streams(request).await?.into_inner();
        covers.collect::<Result<Vec<Cover>, Status>>().await
    }));
}

#[then(regex = r"^the call is refused (\w+)$")]
fn call_refused(w: &mut World, grpc: String) {
    let listing = w.listing.as_ref().expect("a caller");
    let status = match listing.answered.as_ref().expect("answered") {
        Err(status) => status,
        Ok(covers) => panic!("answered {covers:?}"),
    };
    let code = crate::tests::answer::status(&grpc);
    assert_eq!(
        GrpcCode::from_wire(status.code() as i32),
        Some(code),
        "{status:?}"
    );
}

/// The store holds streams the caller would otherwise be listed: the
/// refusal is no empty list standing for "none".
#[then("no Cover is answered")]
fn no_cover_answered(w: &mut World) {
    assert!(!w.pages(&w.cover("payment", "pay-1")).is_empty());
    let listing = w.listing.as_ref().expect("a caller");
    assert!(
        listing.answered.as_ref().is_some_and(Result::is_err),
        "{:?}",
        listing.answered
    );
}
