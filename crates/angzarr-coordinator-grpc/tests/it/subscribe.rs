//! `Subscribe` over a real Unix socket: one stream, or every stream of an
//! aggregate, as a subscriber that has only a socket path and a token sees it.
//! It is sent what commits once it is open, as the store tells of it, and
//! nothing older.

#![cfg(feature = "subscribe")]

use crate::counter;
use crate::support;

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Coordinator, Exposure, Reach, Served};
use angzarr_coordinator_base::{Code as WireCode, CodedError};
use angzarr_coordinator_grpc::{
    Edge, Follow, Follows, Listener, Queries, Running, ServedReads, Server,
};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, CommitSignal, Follower, StoreError, Touched, WeakCommitSignal};
use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence, Uuid};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, CorrelationFrom, OneEdition, StreamFrom, SubscribeRequest,
};
use angzarr_reads::{Query, ReadError, Reads};
use counter::{
    bearing, commands, counted, cover, Counter, Tokens, AGGREGATE, READER, SEVEN, WRITER,
};
use test_dir::TestDir;
use tokio::sync::Semaphore;
use tonic::transport::Channel;
use tonic::{Code, Status, Streaming};

/// Longer than any test.
const NEVER: Duration = Duration::from_secs(3600);
/// How long a test waits for what must come.
const PATIENCE: Duration = Duration::from_secs(20);
/// How long a test watches for what must not come.
const QUIET: Duration = Duration::from_millis(1500);

/// A subscriber never too slow in a test, and a gate asked again only for a
/// commit: neither span ends in one.
fn pushed() -> Follow {
    Follow {
        revalidate: NEVER,
        patience: NEVER,
        ..Follow::DEFAULT
    }
}

/// [`pushed`], one book held for the subscriber.
fn one_held() -> Follow {
    Follow {
        buffer: NonZeroUsize::MIN,
        ..pushed()
    }
}

/// The answer of a read that fails.
fn failed<T: Send + 'static>() -> BoxFuture<'static, Result<T, ReadError>> {
    let failure = ReadError::from(StoreError::malformed_stream(cover(1)));
    Box::pin(async move { Err(failure) })
}

/// A read half that answers nothing once `failing` is set.
struct Failing<R> {
    reads: R,
    failing: Arc<AtomicBool>,
}

impl<R: Served> Served for Failing<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R: Queries> Queries for Failing<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        if self.failing.load(Ordering::SeqCst) {
            return failed();
        }
        self.reads.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        if self.failing.load(Ordering::SeqCst) {
            return failed();
        }
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Failing<R> {
    fn follow(&self) -> Follower {
        self.reads.follow()
    }
}

/// What a read half was asked: each stream read, in order, and how many
/// times it was asked for a list of streams.
#[derive(Clone, Default)]
struct Asked {
    read: Arc<std::sync::Mutex<Vec<Cover>>>,
    lists: Arc<AtomicUsize>,
}

impl Asked {
    /// The streams read since the last call, in order.
    fn take(&self) -> Vec<Cover> {
        std::mem::take(&mut *self.read.lock().unwrap())
    }

    fn lists(&self) -> usize {
        self.lists.load(Ordering::SeqCst)
    }
}

/// A read half that keeps what it was asked.
struct Recorded<R> {
    reads: R,
    asked: Asked,
}

impl<R: Served> Served for Recorded<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R: Queries> Queries for Recorded<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.asked.lists.fetch_add(1, Ordering::SeqCst);
        self.reads.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.asked.read.lock().unwrap().push(query.cover.clone());
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Recorded<R> {
    fn follow(&self) -> Follower {
        self.reads.follow()
    }
}

/// A read half told of commits by the test's own signal, never the store's:
/// each subscription follows it, so the signal outlives
/// every subscription still served and no longer: `ended` tells, with no
/// sleep, when the server has let every subscription go.
struct Signalled<R> {
    reads: R,
    signal: WeakCommitSignal,
}

impl<R: Served> Served for Signalled<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R: Queries> Queries for Signalled<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.reads.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Signalled<R> {
    fn follow(&self) -> Follower {
        self.signal.upgrade().unwrap_or_default().follow()
    }
}

/// A served, followable counter: its store, its gate, a channel to it, and
/// the spawners the host gave its edge and its server.
struct Following {
    store: Arc<MemoryStore>,
    tokens: Tokens,
    channel: Channel,
    edge_spawner: Arc<support::Counting>,
    server_spawner: Arc<support::Counting>,
    _running: Running,
    _dir: TestDir,
}

/// Serve the counter on `listener` at `path`, its reads wrapped by `wrap`,
/// followed by `follow`.
async fn serve_as<R, W>(
    dir: TestDir,
    path: PathBuf,
    listener: Listener,
    follow: Follow,
    wrap: W,
) -> Following
where
    R: Follows + 'static,
    W: FnOnce(ServedReads<Arc<MemoryStore>>) -> R,
{
    let store = Arc::new(MemoryStore::new());
    let served = Exposure::new([(AGGREGATE, Reach::Loopback)]);
    let commands = Counter::new(Arc::clone(&store), served.clone());
    let reads = wrap(ServedReads::new(Reads::new(Arc::clone(&store)), served));
    let tokens = Tokens::default();
    let coordinator =
        Coordinator::new(commands, reads, tokens.clone()).with_audit(Arc::new(tokens.clone()));
    let edge_spawner = Arc::new(support::Counting::default());
    let server_spawner = Arc::new(support::Counting::default());
    let edge =
        Edge::new(Arc::new(coordinator), edge_spawner.clone(), support::time()).with_follow(follow);
    let running = Server::builder(server_spawner.clone(), support::time())
        .add_edge(edge.clone())
        .add_event_stream(edge)
        .listen(listener)
        .bind()
        .await
        .expect("binds");
    let channel = support::uds(&path).await;
    Following {
        store,
        tokens,
        channel,
        edge_spawner,
        server_spawner,
        _running: running,
        _dir: dir,
    }
}

async fn serve_wrapped<R, W>(name: &str, follow: Follow, wrap: W) -> Following
where
    R: Follows + 'static,
    W: FnOnce(ServedReads<Arc<MemoryStore>>) -> R,
{
    let dir = TestDir::new(name);
    let path = support::socket_in(&dir, "s.sock");
    serve_as(dir, path.clone(), Listener::uds(&path), follow, wrap).await
}

async fn serve(name: &str, follow: Follow) -> Following {
    serve_wrapped(name, follow, |reads| reads).await
}

impl Following {
    /// `n` facts appended to stream `stream`, each its own write.
    async fn write(&self, stream: u8, n: usize, tag: &str) {
        for i in 0..n {
            commands(&self.channel)
                .record(bearing(counted(stream, &format!("{tag}-{i}")), WRITER))
                .await
                .expect("applied");
        }
    }

    /// Stream `stream`'s head.
    async fn head(&self, stream: u8) -> u64 {
        let head = angzarr_ports::EventStore::head(&*self.store, stream_in(stream, None)).await;
        head.expect("read").next_sequence
    }

    /// One event appended to stream `stream` by the store's own hand, past
    /// the gate.
    async fn append(&self, stream: u8) {
        let head = self.head(stream).await;
        let stream = stream_in(stream, None);
        let page = angzarr_ports::contract::page(head, 0xB0);
        angzarr_ports::contract::append(&*self.store, stream, head, &[page])
            .await
            .expect("appended");
    }

    async fn subscribe(
        &self,
        token: &str,
        request: SubscribeRequest,
    ) -> Result<Streaming<EventBook>, Status> {
        subscribe_on(&self.channel, token, request).await
    }
}

async fn subscribe_on(
    channel: &Channel,
    token: &str,
    request: SubscribeRequest,
) -> Result<Streaming<EventBook>, Status> {
    let mut client = EventStreamServiceClient::new(channel.clone());
    Ok(client
        .subscribe(bearing(request, token))
        .await?
        .into_inner())
}

/// A subscription to `stream`.
fn to(stream: u8) -> SubscribeRequest {
    to_cover(Some(cover(stream)))
}

fn to_cover(cover: Option<Cover>) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover,
            ..StreamFrom::default()
        })),
    }
}

/// The next `count` sequences delivered, each book checked to be the
/// stream's; a test fails if they do not come in time.
async fn sequences(books: &mut Streaming<EventBook>, count: usize) -> Vec<u64> {
    let mut got = Vec::new();
    while got.len() < count {
        let book = tokio::time::timeout(PATIENCE, books.message())
            .await
            .unwrap_or_else(|_| panic!("only {got:?} came in time"))
            .expect("no error")
            .expect("the stream is still open");
        assert_eq!(
            book.cover.as_ref().map(|c| c.aggregate.as_str()),
            Some(AGGREGATE)
        );
        assert!(!book.pages.is_empty(), "no empty book is sent");
        got.extend(book.pages.iter().map(EventPage::plain_sequence));
    }
    got
}

/// Nothing is delivered for `QUIET`.
async fn quiet(books: &mut Streaming<EventBook>, what: &str) {
    if let Ok(got) = tokio::time::timeout(QUIET, books.message()).await {
        panic!("{what}: {got:?} came");
    }
}

/// The stream's next item, an error, in time.
async fn ended_with(books: &mut Streaming<EventBook>) -> Status {
    match tokio::time::timeout(PATIENCE, books.message()).await {
        Ok(Err(status)) => status,
        Ok(Ok(got)) => panic!("not ended: {got:?}"),
        Err(_) => panic!("not ended in time"),
    }
}

/// The reason a refusal is keyed by.
fn reason(status: &Status) -> String {
    from_status(status).key
}

// ------------------------------------------------- the host's tasks

/// Why: a subscription's served half runs for as long as its subscriber
/// stays, so it is a task, and angzarr is a library whose host is in
/// control (CLAUDE.md, IoC): the task is one the host's executor runs,
/// never one this crate starts on whatever runtime is ambient. Each
/// Subscribe hands exactly one task to the spawner the edge was given, and
/// it is that task that delivers; the server's spawner runs its one
/// listener and nothing of the subscriptions.
#[tokio::test]
async fn each_subscription_is_served_on_a_task_handed_to_the_edges_spawner() {
    let served = serve("sub-spawned", pushed()).await;
    assert_eq!(served.edge_spawner.handed(), 0, "no subscription yet");
    let mut first = served.subscribe(WRITER, to(1)).await.unwrap();
    let mut second = served.subscribe(WRITER, to(2)).await.unwrap();
    assert_eq!(served.edge_spawner.handed(), 2, "one task per subscription");
    served.write(1, 1, "one").await;
    served.write(2, 1, "two").await;
    assert_eq!(sequences(&mut first, 1).await, vec![0]);
    assert_eq!(sequences(&mut second, 1).await, vec![0]);
    assert_eq!(served.edge_spawner.handed(), 2, "a write spawns nothing");
    assert_eq!(served.server_spawner.handed(), 1, "the one listener's task");
}

// ------------------------------------------------------ what is sent

/// Why (rulings 77 and 80): connecting is no request for history. A daemon that
/// answered it with every event past every position would be brought down by
/// its own handlers coming back. Whatever is subscribed to, what commits once
/// the subscription is open is sent, each stream's first commit included, and
/// nothing older; and the store is asked for nothing until then.
#[tokio::test]
async fn a_subscription_is_sent_what_commits_once_it_is_open_and_nothing_older() {
    let (served, asked) = serve_recorded("sub-live-only").await;
    served.write(1, 3, "before").await;
    fork_with_own(&served.store, 1, None, "what-if", 3, 1).await;
    asked.take();
    for (what, request) in [
        ("one stream", to(1)),
        ("main's streams", aggregate(None)),
        ("every edition's", every_edition()),
    ] {
        let mut books = served.subscribe(WRITER, request).await.unwrap();
        quiet(&mut books, what).await;
        assert_eq!(asked.take(), [], "{what}: nothing read");
        let head = served.head(1).await;
        served.write(1, 2, what).await;
        assert_eq!(sequences(&mut books, 2).await, [head, head + 1], "{what}");
        drop(books);
        asked.take();
    }
    assert_eq!(asked.lists(), 0, "nor is it listed");
}

/// Why: a client that subscribes and one that writes do not wait for each
/// other. Whichever commit is the first to be sent, all after it are, once
/// each, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_racing_the_opening_are_sent_from_one_on_in_order() {
    let served = Arc::new(serve("sub-race", pushed()).await);
    let writer = {
        let served = Arc::clone(&served);
        tokio::spawn(async move { served.write(1, 40, "racing").await })
    };
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    writer.await.unwrap();
    served.write(1, 1, "last").await;
    let first = sequences(&mut books, 1).await[0];
    let got = sequences(&mut books, (40 - first) as usize).await;
    assert_eq!(got, (first + 1..=40).collect::<Vec<_>>());
}

/// Why: one commit may write several events, and a subscriber keeps no place
/// here: it is sent all that the commit wrote, not the last of it.
#[tokio::test]
async fn a_commit_of_several_events_is_sent_whole() {
    let served = serve("sub-whole", pushed()).await;
    served.append(1).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    let pages: Vec<EventPage> = (1..4)
        .map(|sequence| angzarr_ports::contract::page(sequence, 1))
        .collect();
    angzarr_ports::contract::append(&*served.store, stream_in(1, None), 1, &pages)
        .await
        .unwrap();
    assert_eq!(sequences(&mut books, 3).await, [1, 2, 3]);
}

/// Why: a subscription that starts before its stream exists waits for it,
/// and its first page comes as it commits.
#[tokio::test]
async fn a_subscription_to_an_empty_stream_gets_its_first_page_when_it_commits() {
    let served = serve("sub-empty", pushed()).await;
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    quiet(&mut books, "nothing committed").await;
    served.write(1, 1, "first").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
}

// --------------------------------------------------- an aggregate's streams

/// A subscription to every stream of the counter's aggregate on `edition`.
fn aggregate(edition: Option<&str>) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: AGGREGATE.to_string(),
            edition: Some(OneEdition {
                name: edition.map(str::to_string),
            }),
            ..AggregateFrom::default()
        })),
    }
}

/// The next `count` pages, keyed by their stream's root byte, each
/// stream's in the order they came.
async fn by_stream(books: &mut Streaming<EventBook>, count: usize) -> BTreeMap<u8, Vec<u64>> {
    let mut got: BTreeMap<u8, Vec<u64>> = BTreeMap::new();
    let mut seen = 0;
    while seen < count {
        let book = tokio::time::timeout(PATIENCE, books.message())
            .await
            .unwrap_or_else(|_| panic!("only {got:?} came in time"))
            .expect("no error")
            .expect("the stream is still open");
        let root = book
            .cover
            .as_ref()
            .and_then(|c| c.root.as_ref())
            .expect("a root");
        let pages = got.entry(root.value[0]).or_default();
        pages.extend(book.pages.iter().map(EventPage::plain_sequence));
        seen += book.pages.len();
    }
    got
}

/// Why (decision 14.128): a subscription to an aggregate is sent every stream
/// of it, one that begins after it opened included; another aggregate's
/// commits never reach it.
#[tokio::test]
async fn an_aggregate_subscription_is_sent_every_stream_of_it_and_no_others() {
    let served = serve("sub-aggregate", pushed()).await;
    served.write(1, 3, "one").await;
    let mut books = served.subscribe(WRITER, aggregate(None)).await.unwrap();
    let elsewhere = angzarr_ports::StreamRef {
        aggregate: "elsewhere",
        ..stream_in(1, None)
    };
    let page = angzarr_ports::contract::page(0, 1);
    angzarr_ports::contract::append(&*served.store, elsewhere, 0, &[page])
        .await
        .unwrap();
    served.write(3, 1, "begun").await;
    served.write(1, 1, "one-more").await;
    assert_eq!(
        by_stream(&mut books, 2).await,
        BTreeMap::from([(1, vec![3]), (3, vec![0])])
    );
}

/// Why (decision 14.142): a subscription to one edition is sent what commits
/// in that edition alone: not main's, which its streams were forked from, nor
/// what a deeper edition forked from it goes on to write.
#[tokio::test]
async fn an_aggregate_subscription_in_an_edition_is_sent_that_editions_commits_alone() {
    let served = serve("sub-aggregate-edition", pushed()).await;
    served.write(1, 2, "one").await;
    fork_with_own(&served.store, 1, None, "what-if", 2, 1).await;
    let mut books = served
        .subscribe(WRITER, aggregate(Some("what-if")))
        .await
        .unwrap();
    served.write(1, 1, "mains").await;
    fork_with_own(&served.store, 1, Some("what-if"), "deeper", 4, 1).await;
    let own = angzarr_ports::contract::page(4, 0xB0);
    angzarr_ports::contract::append(&*served.store, stream_in(1, Some("what-if")), 4, &[own])
        .await
        .unwrap();
    fork_with_own(&served.store, 2, None, "what-if", 0, 0).await;
    let what_if = |root| (root, Some("what-if".to_string()));
    assert_eq!(
        by_timeline(&mut books, 2).await,
        BTreeMap::from([(what_if(1), vec![4]), (what_if(2), vec![0])])
    );
    quiet(&mut books, "another edition's").await;
}

/// Stream `stream` of the counter in `edition` (`None`: main), as a
/// store's reference.
fn stream_in(stream: u8, edition: Option<&'static str>) -> angzarr_ports::StreamRef<'static> {
    let root = angzarr_proto::uuid::Uuid::try_from(&cover(stream).root.unwrap()).unwrap();
    angzarr_ports::StreamRef {
        aggregate: AGGREGATE,
        root,
        edition,
    }
}

/// Fork stream `stream` into `edition` from `parent` (`None`: main) at
/// `at`, then append `own` events of its own after the fork.
async fn fork_with_own(
    store: &MemoryStore,
    stream: u8,
    parent: Option<&str>,
    edition: &'static str,
    at: u64,
    own: u64,
) {
    use angzarr_ports::contract;
    let forked = stream_in(stream, Some(edition));
    let fork = match parent {
        Some(parent) => contract::created_from(at, parent),
        None => contract::created_page(at),
    };
    let pages: Vec<EventPage> = std::iter::once(fork)
        .chain((1..=own).map(|n| contract::page(at + n, 0xA0 + n as u8)))
        .collect();
    contract::append(store, forked, at, &pages)
        .await
        .expect("forked");
}

/// A subscription to every stream of the counter's aggregate in every
/// edition: no `OneEdition`.
fn every_edition() -> SubscribeRequest {
    let mut request = aggregate(None);
    if let Some(subscribe_request::Target::Aggregate(from)) = request.target.as_mut() {
        from.edition = None;
    }
    request
}

/// The next `count` pages, keyed by their stream's root byte and the
/// edition their book's cover names, each stream's in the order they
/// came.
async fn by_timeline(
    books: &mut Streaming<EventBook>,
    count: usize,
) -> BTreeMap<(u8, Option<String>), Vec<u64>> {
    let mut got: BTreeMap<(u8, Option<String>), Vec<u64>> = BTreeMap::new();
    let mut seen = 0;
    while seen < count {
        let book = tokio::time::timeout(PATIENCE, books.message())
            .await
            .unwrap_or_else(|_| panic!("only {got:?} came in time"))
            .expect("no error")
            .expect("the stream is still open");
        let cover = book.cover.expect("a cover");
        let root = cover.root.as_ref().expect("a root").value[0];
        let pages = got.entry((root, cover.edition)).or_default();
        pages.extend(book.pages.iter().map(EventPage::plain_sequence));
        seen += book.pages.len();
    }
    got
}

/// Why (decision 14.142): an aggregate subscription naming no edition covers
/// every edition, one forked while it is open included: main's commits under
/// main's cover, each edition's from its fork on under its own, and no page of
/// main's sent again under an edition's.
#[tokio::test]
async fn an_aggregate_subscription_with_no_edition_is_sent_every_edition_one_forked_live_included()
{
    let served = serve("sub-every-edition", pushed()).await;
    served.write(1, 3, "one").await;
    fork_with_own(&served.store, 1, None, "what-if", 3, 1).await;

    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    fork_with_own(&served.store, 1, None, "later", 3, 1).await;
    served.write(1, 1, "one-more").await;
    let own = angzarr_ports::contract::page(5, 0xB0);
    angzarr_ports::contract::append(&*served.store, stream_in(1, Some("what-if")), 5, &[own])
        .await
        .unwrap();
    assert_eq!(
        by_timeline(&mut books, 4).await,
        BTreeMap::from([
            ((1, None), vec![3]),
            ((1, Some("what-if".to_string())), vec![5]),
            ((1, Some("later".to_string())), vec![3, 4]),
        ])
    );
    quiet(&mut books, "a page sent twice").await;
}

/// Why: a stream not forked into an edition that exists reads there as
/// main's, so a commit to main's stream is one to it, told of under main's
/// cover. Matched by cover alone, the subscription would hear of nothing.
/// Once it is forked, main's later events are not its own, though its own are
/// at the same sequences.
#[tokio::test]
async fn a_stream_not_forked_into_its_edition_follows_mains() {
    let served = serve("sub-unforked", pushed()).await;
    served.write(2, 1, "elsewhere").await;
    fork_with_own(&served.store, 2, None, "what-if", 1, 0).await;
    served.write(1, 1, "before").await;
    let in_edition = Cover {
        edition: Some("what-if".to_string()),
        ..cover(1)
    };
    let request = to_cover(Some(in_edition.clone()));
    let mut books = served.subscribe(WRITER, request).await.unwrap();
    served.write(1, 1, "mains").await;
    assert_eq!(
        by_timeline(&mut books, 1).await,
        BTreeMap::from([((1, in_edition.edition.clone()), vec![1])]),
        "under the cover it was asked for by"
    );
    fork_with_own(&served.store, 1, None, "what-if", 2, 1).await;
    assert_eq!(sequences(&mut books, 2).await, [2, 3]);
    served.write(1, 3, "mains-alone").await;
    quiet(&mut books, "main's later events").await;
}

/// C-0831: an aggregate subscription naming an edition nothing is forked into
/// is NOT_FOUND, as a read in it is: open, it would wait for ever.
#[tokio::test]
async fn an_aggregate_subscription_to_an_unknown_edition_is_refused() {
    let served = serve("sub-aggregate-refused", pushed()).await;
    served.write(1, 1, "one").await;
    let refused = served.subscribe(WRITER, aggregate(Some("what-if"))).await;
    assert_eq!(refused.unwrap_err().code(), Code::NotFound);
}

// --------------------------------------------- what a commit costs

/// The counter served, and what its read half is asked.
async fn serve_recorded(name: &str) -> (Following, Asked) {
    let asked = Asked::default();
    let kept = asked.clone();
    let served = serve_wrapped(name, pushed(), move |reads| Recorded { reads, asked: kept });
    (served.await, asked)
}

/// Why (the bus design's 9.1): the commit says which streams it wrote. A
/// subscription that listed the aggregate, or read every stream of it at each
/// commit, would cost the store more the more it holds, for every subscriber.
#[tokio::test]
async fn one_commit_reads_only_the_streams_it_wrote() {
    let (served, asked) = serve_recorded("sub-one-stream").await;
    for stream in 1..=3 {
        served.write(stream, 1, &format!("before-{stream}")).await;
    }
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.write(2, 1, "live").await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(2, vec![1])])
    );
    served.write(4, 1, "begun").await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(4, vec![0])])
    );
    assert_eq!(asked.take(), [cover(2), cover(4)]);
    assert_eq!(asked.lists(), 0);
}

// ------------------------------------------- the gate, asked again

/// Why: a subscription outlives the request that opened it, so the gate is
/// asked again as it runs: once revoked, the subscriber's stream ends
/// UNAUTHENTICATED.
#[tokio::test]
async fn a_revoked_subscriber_is_cut_unauthenticated() {
    let follow = Follow {
        revalidate: Duration::from_millis(20),
        ..pushed()
    };
    let served = serve("sub-revoked", follow).await;
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    served.write(1, 1, "seen").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
    served.tokens.revoke("writer");
    assert_eq!(ended_with(&mut books).await.code(), Code::Unauthenticated);
    let ended = tokio::time::timeout(PATIENCE, books.message()).await;
    assert!(
        matches!(ended, Ok(Ok(None))),
        "and nothing after: {ended:?}"
    );
}

/// Why: a credential dies when its run ends, and what is committed from then
/// on is not its holder's to see. The gate is asked when a commit is told
/// of, before anything of it is sent: here the time between two questions
/// never passes.
#[tokio::test]
async fn nothing_committed_after_a_revocation_is_sent() {
    let served = serve("sub-revoked-then", pushed()).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.write(1, 1, "seen").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
    served.tokens.revoke("writer");
    served.append(1).await;
    assert_eq!(ended_with(&mut books).await.code(), Code::Unauthenticated);
}

/// Why: a revoked caller whose streams are quiet still holds a connection
/// and the server's memory. It is cut with no commit to wake anything.
#[tokio::test]
async fn a_revoked_subscriber_is_cut_though_nothing_is_committed() {
    let follow = Follow {
        revalidate: Duration::from_millis(20),
        ..pushed()
    };
    let served = serve("sub-revoked-quiet", follow).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.tokens.revoke("writer");
    assert_eq!(ended_with(&mut books).await.code(), Code::Unauthenticated);
}

/// Why: a caller may lose a stream and keep its credential. An aggregate
/// subscription is a filter, so each stream is judged at each commit to it:
/// judged once, when first seen, it would be sent for as long as the
/// subscription lives.
#[tokio::test]
async fn a_stream_taken_from_its_subscriber_is_sent_no_more() {
    let served = serve("sub-taken", pushed()).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.write(1, 1, "its-own").await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(1, vec![0])])
    );
    served.tokens.take_away("writer", 1);
    served.append(1).await;
    served.write(2, 1, "still-its-own").await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(2, vec![0])])
    );
    // By this one's turn the commit to stream 1 has had its own.
    served.write(2, 1, "still-its-own-again").await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(2, vec![1])])
    );
    assert_eq!(served.tokens.denied(), Vec::<String>::new(), "a filter");
}

/// Why (decision 14.143): a caller that named a stream is told when it may
/// not have it, never left with one that seems not to grow. So too when it
/// loses the stream while it is subscribed.
#[tokio::test]
async fn a_subscription_to_a_stream_taken_away_ends_permission_denied() {
    let served = serve("sub-taken-named", pushed()).await;
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    served.write(1, 1, "its-own").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
    served.tokens.take_away("writer", 1);
    served.append(1).await;
    assert_eq!(ended_with(&mut books).await.code(), Code::PermissionDenied);
    assert_eq!(served.tokens.denied().len(), 1, "a refusal, audited");
}

/// Why: a revoked caller cannot open a subscription at all.
#[tokio::test]
async fn a_revoked_caller_cannot_subscribe() {
    let served = serve("sub-revoked-first", pushed()).await;
    served.tokens.revoke("writer");
    let status = served.subscribe(WRITER, to(1)).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}

/// Why: a credential the gate does not know is refused at the call.
#[tokio::test]
async fn an_unknown_credential_cannot_subscribe() {
    let served = serve("sub-unknown", pushed()).await;
    let status = served.subscribe("nobody", to(1)).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}

/// A read half whose reads wait at a door, the first `free` of them aside: the
/// test does what it will between the asking and the read.
struct Doored<R> {
    reads: R,
    free: AtomicUsize,
    door: Door,
}

#[derive(Clone)]
struct Door {
    /// One for each read that has come to it.
    come: Arc<Semaphore>,
    /// One for each it lets through.
    open: Arc<Semaphore>,
}

impl<R: Served> Served for Doored<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R: Queries> Queries for Doored<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.reads.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(async move {
            let (order, one_less) = (Ordering::SeqCst, |free: usize| free.checked_sub(1));
            if self.free.fetch_update(order, order, one_less).is_err() {
                self.door.come.add_permits(1);
                self.door.open.acquire().await.unwrap().forget();
            }
            self.reads.events(query).await
        })
    }
}

impl<R: Follows> Follows for Doored<R> {
    fn follow(&self) -> Follower {
        self.reads.follow()
    }
}

/// The counter served, its reads after the first `free` at a door.
async fn serve_doored(name: &str, free: usize) -> (Following, Door) {
    let door = Door {
        come: Arc::new(Semaphore::new(0)),
        open: Arc::new(Semaphore::new(0)),
    };
    let kept = door.clone();
    let served = serve_wrapped(name, pushed(), move |reads| Doored {
        reads,
        free: AtomicUsize::new(free),
        door: kept,
    });
    (served.await, door)
}

/// Why: a read shows what was committed up to the moment it is made: judged
/// only before it, a caller whose credential has died would be sent what was
/// committed after.
#[tokio::test]
async fn a_commit_whose_read_ends_after_a_revocation_is_not_sent() {
    let (served, door) = serve_doored("sub-door-revoked", 0).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.append(1).await;
    door.come.acquire().await.unwrap().forget();
    served.tokens.revoke("writer");
    door.open.add_permits(9);
    assert_eq!(ended_with(&mut books).await.code(), Code::Unauthenticated);
}

/// Why: so too for one stream taken from a caller whose credential is good:
/// asked only before the read, the gate would let through what was written
/// after it was taken, and no later question would stop it.
#[tokio::test]
async fn a_stream_taken_before_its_read_is_not_sent() {
    let (served, door) = serve_doored("sub-door-taken", 0).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.append(1).await;
    door.come.acquire().await.unwrap().forget();
    served.tokens.take_away("writer", 1);
    served.append(1).await;
    served.append(2).await;
    door.open.add_permits(9);
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(2, vec![0])])
    );
}

/// Why: a long commit is sent for as long as its subscriber takes to read it.
/// Judged once, at its beginning, it would be sent whole however early in it
/// the caller lost its stream.
#[tokio::test]
async fn a_long_commit_to_a_stream_taken_away_is_sent_no_further() {
    let (served, door) = serve_doored("sub-door-long", 1).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    let pages: Vec<EventPage> = (0..5000)
        .map(|sequence| angzarr_ports::contract::page(sequence, 1))
        .collect();
    angzarr_ports::contract::append(&*served.store, stream_in(1, None), 0, &pages)
        .await
        .unwrap();
    door.come.acquire().await.unwrap().forget();
    served.tokens.take_away("writer", 1);
    served.append(2).await;
    door.open.add_permits(99);
    let sent = by_stream(&mut books, 1001).await;
    assert_eq!(sent.get(&1).map(Vec::len), Some(1000), "the first read");
    assert_eq!(sent.get(&2), Some(&vec![0]), "and then the next stream");
}

/// Why: a subscription the caller may not have (no follow read allowed, or a
/// stream it does not own) is refused
/// PERMISSION_DENIED at the call (decision 14.143; the owner's ruling
/// 2026-12-10), never accepted as an absent stream that never grows; the
/// real reason is the audit's. Its own stream it follows, and an aggregate
/// subscription that names no stream is sent only the streams it owns.
#[tokio::test]
async fn a_subscription_the_caller_may_not_have_is_permission_denied() {
    let served = serve("sub-denied", pushed()).await;
    served.write(1, 2, "hidden").await;
    let denied_with = |status: Status| {
        assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
        let info = from_status(&status);
        assert_eq!(info.key, "angzarr-coordinator-permission-denied");
        assert_eq!(
            info.args.get("operation").map(String::as_str),
            Some("subscribe")
        );
    };
    denied_with(served.subscribe(READER, to(1)).await.unwrap_err());
    denied_with(served.subscribe(SEVEN, to(1)).await.unwrap_err());
    let denied = served.tokens.denied();
    assert!(
        denied.iter().any(|d| d.contains("SelectionNotAllowed")),
        "{denied:?}"
    );
    assert!(denied.iter().any(|d| d.contains("NotOwner")), "{denied:?}");
    // Its own stream it follows; an aggregate's, only those it owns.
    let mut owned = served.subscribe(SEVEN, to(7)).await.unwrap();
    let mut its_own = served.subscribe(SEVEN, aggregate(None)).await.unwrap();
    commands(&served.channel)
        .record(bearing(counted(7, "owned"), SEVEN))
        .await
        .unwrap();
    assert_eq!(sequences(&mut owned, 1).await, vec![0]);
    assert_eq!(
        by_stream(&mut its_own, 1).await,
        BTreeMap::from([(7, vec![0])])
    );
    served.write(1, 1, "still-not-seven's").await;
    quiet(&mut its_own, "a stream not owned").await;
}

/// Why (review r4 F15): an aggregate subscription that names no stream
/// asks for none, so the streams it is not sent are a filter, not refusals:
/// nothing of them reaches the audit sink; a subscription naming a stream the caller may not follow is
/// still refused and audited.
#[tokio::test]
async fn an_aggregate_subscriptions_filter_is_not_audited_and_a_refusal_is() {
    let served = serve("sub-filter-audit", pushed()).await;
    served.write(1, 2, "not-seven's").await;
    let mut its_own = served.subscribe(SEVEN, aggregate(None)).await.unwrap();
    commands(&served.channel)
        .record(bearing(counted(7, "owned"), SEVEN))
        .await
        .unwrap();
    assert_eq!(
        by_stream(&mut its_own, 1).await,
        BTreeMap::from([(7, vec![0])])
    );
    // Followed live: a new stream not its own, then its own again. The
    // second commit of its own is sent only once the stream before it has
    // been judged, so no wait is needed to see that it was judged silently.
    served.write(2, 1, "not-seven's-either").await;
    commands(&served.channel)
        .record(bearing(counted(7, "owned-again"), SEVEN))
        .await
        .unwrap();
    assert_eq!(
        by_stream(&mut its_own, 1).await,
        BTreeMap::from([(7, vec![1])])
    );
    assert_eq!(served.tokens.denied(), Vec::<String>::new());
    served.subscribe(SEVEN, to(1)).await.unwrap_err();
    assert_eq!(served.tokens.denied().len(), 1, "the refusal, audited");
}

// ------------------------------------------------------------ refusals

/// Why: what the spec refuses is refused at the call, keyed as the reads
/// engine keys it: no target, a cover with no aggregate, no root or a root
/// that is not 16 bytes, an empty edition name; an unknown edition is
/// NOT_FOUND; a correlation subscription is not served.
#[tokio::test]
async fn malformed_subscriptions_are_refused_at_the_call() {
    let served = serve("sub-refused", pushed()).await;
    let refused = |request| served.subscribe(WRITER, request);

    let none = refused(SubscribeRequest { target: None })
        .await
        .unwrap_err();
    assert_eq!(none.code(), Code::InvalidArgument);
    assert_eq!(reason(&none), "angzarr-reads-no-target");

    let no_cover = refused(to_cover(None)).await.unwrap_err();
    assert_eq!(reason(&no_cover), "angzarr-reads-no-aggregate");

    let no_aggregate = Cover {
        aggregate: String::new(),
        ..cover(1)
    };
    let status = refused(to_cover(Some(no_aggregate))).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-no-aggregate");

    let no_root = Cover {
        root: None,
        ..cover(1)
    };
    let status = refused(to_cover(Some(no_root))).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-bad-root");

    let short_root = Cover {
        root: Some(Uuid {
            value: vec![1; 3].into(),
        }),
        ..cover(1)
    };
    let status = refused(to_cover(Some(short_root))).await.unwrap_err();
    assert_eq!(reason(&status), "angzarr-reads-bad-root");

    let empty_edition = Cover {
        edition: Some(String::new()),
        ..cover(1)
    };
    let status = refused(to_cover(Some(empty_edition))).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-empty-edition");

    let unknown_edition = Cover {
        edition: Some("nope".to_string()),
        ..cover(1)
    };
    let status = refused(to_cover(Some(unknown_edition))).await.unwrap_err();
    assert_eq!(status.code(), Code::NotFound);

    let mut no_aggregate = every_edition();
    if let Some(subscribe_request::Target::Aggregate(from)) = no_aggregate.target.as_mut() {
        from.aggregate = String::new();
    }
    let status = refused(no_aggregate).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-no-aggregate");

    let status = refused(aggregate(Some(""))).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-empty-edition");

    let correlation = SubscribeRequest {
        target: Some(subscribe_request::Target::Correlation(
            CorrelationFrom::default(),
        )),
    };
    let status = refused(correlation).await.unwrap_err();
    assert_eq!(status.code(), Code::Unimplemented);
}

// ------------------------------------------------- cut; slow; gone; failed

/// Why: a connection closed under a subscription (the listener's age cap) ends
/// it, and the subscriber opens another. That one too is sent only what
/// commits once it is open: what committed between the two is a query's to
/// answer.
#[tokio::test]
async fn a_subscription_cut_by_the_connection_age_is_opened_again_live() {
    let dir = TestDir::new("sub-cut");
    let path = support::socket_in(&dir, "s.sock");
    let listener = Listener::uds(&path)
        .max_connection_age(Duration::from_millis(300))
        .max_connection_age_grace(Duration::from_millis(100));
    let served = serve_as(dir, path.clone(), listener, pushed(), |reads| reads).await;
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    let cut = tokio::time::timeout(PATIENCE, async {
        while let Ok(Some(_)) = books.message().await {}
    })
    .await;
    assert!(cut.is_ok(), "the connection's age cuts the stream");
    served.append(1).await;
    let channel = support::uds(&path).await;
    let mut again = subscribe_on(&channel, WRITER, to(1)).await.unwrap();
    served.append(1).await;
    assert_eq!(sequences(&mut again, 1).await, [1]);
}

/// Why: a subscriber slower than its buffer, but within its patience, is
/// held by backpressure, not dropped, and loses nothing: the subscription
/// reads no further until it takes a book, and then every page comes, in
/// order.
#[tokio::test]
async fn a_slow_subscriber_loses_nothing() {
    let served = serve("sub-slow", one_held()).await;
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    served.write(1, 30, "unread").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sequences(&mut books, 30).await, (0..30).collect::<Vec<_>>());
}

/// Why (C-0956; the owner's principle, the system over one subscriber): a
/// subscriber that stops reading is held to its buffer for the follow's
/// patience, then dropped RESOURCE_EXHAUSTED
/// DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW. Meanwhile every write completes and another
/// subscriber is sent everything: neither waits for the slow one. The
/// stall is forced: the slow subscriber reads nothing until the server has
/// let it go, which the test's signal outliving no subscription
/// tells. Each page, of 16 KiB, is told of on its own, so it travels as a
/// book of its own: far more books than the transport, the encoder and
/// the buffer hold between them.
#[tokio::test]
async fn a_subscriber_that_stops_reading_is_dropped_too_slow_and_nobody_waits_for_it() {
    const BIG: usize = 400;
    let signal = CommitSignal::new();
    let weak = signal.downgrade();
    let follow = Follow {
        patience: Duration::from_millis(50),
        ..one_held()
    };
    let served = serve_wrapped("sub-too-slow", follow, |reads| Signalled {
        reads,
        signal: weak.clone(),
    })
    .await;
    let mut slow = served.subscribe(WRITER, to(1)).await.unwrap();
    let mut other = served.subscribe(WRITER, to(1)).await.unwrap();
    drop(signal);
    let tell = |written: std::ops::Range<u64>| {
        let signal = weak.upgrade().expect("a subscription waits");
        signal.wrote(&[Touched {
            stream: cover(1),
            from: written.start,
            head: written.end,
        }]);
    };
    served.write(1, 5, "read").await;
    tell(0..5);
    assert_eq!(sequences(&mut slow, 5).await, (0..5).collect::<Vec<_>>());
    assert_eq!(sequences(&mut other, 5).await, (0..5).collect::<Vec<_>>());

    let total = 5 + BIG as u64;
    let everything: Vec<u64> = (5..total).collect();
    let reading = tokio::spawn(async move { sequences(&mut other, BIG).await });
    let page = "x".repeat(16 * 1024);
    for i in 0..BIG {
        served.write(1, 1, &format!("{page}{i}")).await;
        tell(5 + i as u64..6 + i as u64);
    }
    assert_eq!(reading.await.unwrap(), everything, "the other is sent all");
    let ended = tokio::time::timeout(Duration::from_secs(60), async {
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(ended.is_ok(), "the slow subscriber is let go");

    let mut got = Vec::new();
    let status = loop {
        match tokio::time::timeout(PATIENCE, slow.message()).await {
            Ok(Ok(Some(book))) => got.extend(book.pages.iter().map(EventPage::plain_sequence)),
            Ok(Err(status)) => break status,
            Ok(Ok(None)) => panic!("ended with no status after {got:?}"),
            Err(_) => panic!("not ended in time"),
        }
    };
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(reason(&status), "DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW");
    assert!(got.len() < BIG, "dropped before it was sent everything");
    let next = got.last().map_or(5, |last| last + 1);
    assert_eq!(got, (5..next).collect::<Vec<_>>(), "in order, no gap");
}

/// Why: a subscriber that leaves ends its subscription, and nothing of it
/// is left holding the store.
#[tokio::test]
async fn a_subscriber_that_leaves_ends_its_subscription() {
    let served = serve("sub-gone", pushed()).await;
    let baseline = Arc::strong_count(&served.store);
    let books = served.subscribe(WRITER, to(1)).await.unwrap();
    drop(books);
    let released = tokio::time::timeout(PATIENCE, async {
        while Arc::strong_count(&served.store) > baseline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(released.is_ok(), "the subscription let go of the store");
}

/// Why: a store that cannot be read can serve nobody: the subscription ends,
/// and says why as its last item.
#[tokio::test]
async fn a_read_that_fails_live_ends_the_stream_with_its_status() {
    let failing = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&failing);
    let served = serve_wrapped("sub-failed", pushed(), move |reads| Failing {
        reads,
        failing: flag,
    })
    .await;
    let mut books = served.subscribe(WRITER, to(1)).await.unwrap();
    served.write(1, 1, "read").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
    failing.store(true, Ordering::SeqCst);
    served.write(1, 1, "unread").await;
    let status = ended_with(&mut books).await;
    assert_ne!(status.code(), Code::Ok);
    let ended = tokio::time::timeout(PATIENCE, books.message()).await;
    assert!(
        matches!(ended, Ok(Ok(None))),
        "and nothing after: {ended:?}"
    );
}

/// A read half whose upcaster can make nothing of stream 1's events.
struct Untranslatable<R>(R);

impl<R: Served> Served for Untranslatable<R> {
    fn exposure(&self) -> &Exposure {
        self.0.exposure()
    }
}

impl<R: Queries> Queries for Untranslatable<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.0.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.0.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        if query.cover == cover(1) {
            let failure = CodedError::new(WireCode::Internal, "application-no-upcaster", []);
            return Box::pin(async move { Err(ReadError::Upcast(failure)) });
        }
        self.0.events(query)
    }
}

impl<R: Follows> Follows for Untranslatable<R> {
    fn follow(&self) -> Follower {
        self.0.follow()
    }
}

/// Why (ruling 81): an event the daemon cannot translate fails that event and
/// holds its stream, not the connection, on which every other stream of the
/// aggregate waits. The subscriber is told of the stream and where it ends,
/// with no page, so its own read fails and holds that one stream.
#[tokio::test]
async fn an_event_that_cannot_be_upcast_is_told_of_without_it_and_the_rest_goes_on() {
    let served = serve_wrapped("sub-untranslatable", pushed(), Untranslatable).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.append(1).await;
    let next = tokio::time::timeout(PATIENCE, books.message()).await;
    let told = next.expect("in time").expect("no error").expect("open");
    assert_eq!(
        (told.cover, told.pages, told.next_sequence),
        (Some(cover(1)), vec![], Some(Sequence::at(1)))
    );
    served.append(1).await;
    let next = tokio::time::timeout(PATIENCE, books.message()).await;
    let told = next.expect("in time").expect("no error").expect("open");
    assert_eq!(told.next_sequence, Some(Sequence::at(2)));
    served.append(2).await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(2, vec![0])])
    );
}

/// Why: that a stream has an event is itself something of it. A caller that has
/// lost the stream is told nothing of it, untranslatable or not.
#[tokio::test]
async fn an_event_that_cannot_be_upcast_is_not_told_of_to_one_that_may_not_have_it() {
    let served = serve_wrapped("sub-untranslatable-taken", pushed(), Untranslatable).await;
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    served.tokens.take_away("writer", 1);
    served.append(1).await;
    served.append(2).await;
    let next = tokio::time::timeout(PATIENCE, books.message()).await;
    let told = next.expect("in time").expect("no error").expect("open");
    assert_eq!(told.cover, Some(cover(2)), "the next it may have");
}

/// Why: main's later events are none of a stream forked into an edition, so
/// one of them that cannot be upcast is not either: told of it, the edition's
/// subscriber would hold a stream that has nothing wrong with it.
#[tokio::test]
async fn mains_event_that_cannot_be_upcast_is_not_told_of_to_a_forked_streams_subscriber() {
    let served = serve_wrapped("sub-untranslatable-main", pushed(), Untranslatable).await;
    served.append(1).await;
    fork_with_own(&served.store, 1, None, "what-if", 1, 1).await;
    let request = to_cover(Some(Cover {
        edition: Some("what-if".to_string()),
        ..cover(1)
    }));
    let mut books = served.subscribe(WRITER, request).await.unwrap();
    served.append(1).await;
    let own = angzarr_ports::contract::page(3, 0xB0);
    angzarr_ports::contract::append(&*served.store, stream_in(1, Some("what-if")), 3, &[own])
        .await
        .unwrap();
    assert_eq!(sequences(&mut books, 1).await, [3], "its own alone");
}
