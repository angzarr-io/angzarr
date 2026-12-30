//! `Subscribe` over a real Unix socket: one stream, or every stream of an
//! aggregate, as a subscriber that has only a socket path and a token sees it.
//! It is sent what commits once it is open, as the store tells of it, and
//! nothing older.

#![cfg(feature = "subscribe")]

use crate::counter;
use crate::support;
use angzarr_proto::time::{SignedDuration, TimeLimit};

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Coordinator, Exposure, Reach, Served};
use angzarr_coordinator_base::{Code as WireCode, CodedError};
use angzarr_coordinator_grpc::{
    Edge, Follow, Follows, ListenError, Listener, Queries, Running, ServedReads, Server,
};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{BoxFuture, CommitSignal, Follower, StoreError, Touched, WeakCommitSignal};
use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence, Uuid};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, subscribe_response, AggregateFrom, Connected, StreamFrom, SubscribeRequest,
    SubscribeResponse,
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
        revalidate: TimeLimit::from(NEVER).into(),
        patience: TimeLimit::from(NEVER).into(),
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

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.written(stream, pages)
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

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.asked.read.lock().unwrap().push(query.cover.clone());
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Recorded<R> {
    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.written(stream, pages)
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

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Signalled<R> {
    fn follow(&self) -> Follower {
        self.signal.upgrade().unwrap_or_default().follow()
    }

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.written(stream, pages)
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
    running: Running,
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
        running,
        _dir: dir,
    }
}

/// Why (ruling 538, point 26): a patience of zero drops a subscriber the first time
/// that its buffer is full, and the gate asked again after no time at all is asked
/// without a pause, for each subscription. Neither is meant, and either would show
/// only under load: the server does not start. A negative time counts as zero (544).
#[tokio::test]
async fn a_follow_with_a_time_of_zero_is_refused_at_bind() {
    let mut impatient = Follow::DEFAULT;
    impatient.patience = SignedDuration::ZERO;
    let mut restless = Follow::DEFAULT;
    restless.revalidate = SignedDuration::from_secs(-1);
    let cases = [
        ("Follow::patience", impatient),
        ("Follow::revalidate", restless),
    ];
    for (limit, follow) in cases {
        let dir = TestDir::new("grpc-follow-zero");
        let path = support::socket_in(&dir, "s.sock");
        let reads = Reads::new(Arc::new(MemoryStore::new()));
        let reads = ServedReads::new(reads, Exposure::default());
        let coordinator = Arc::new(Coordinator::new((), reads, Tokens::default()));
        let spawner = Arc::new(support::Counting::default());
        let edge = Edge::new(coordinator, spawner.clone(), support::time()).with_follow(follow);
        let bound = Server::builder(spawner, support::time())
            .add_event_stream(edge)
            .listen(Listener::uds(&path))
            .bind()
            .await;
        let refused = bound.err().expect(limit);
        assert_eq!(refused, ListenError::ZeroLimit { limit });
        assert!(!path.exists(), "nothing is bound");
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
        let head = angzarr_ports::EventStore::head(&*self.store, stored(stream)).await;
        head.expect("read").next_sequence
    }

    /// One event appended to stream `stream` by the store's own hand, past
    /// the gate.
    async fn append(&self, stream: u8) {
        self.append_all(stream, 1).await;
    }

    /// `count` events appended to it in one commit.
    async fn append_all(&self, stream: u8, count: u64) {
        let head = self.head(stream).await;
        let stream = stored(stream);
        let pages = (head..head + count).map(|at| angzarr_ports::contract::page(at, 0xB0));
        let pages: Vec<EventPage> = pages.collect();
        angzarr_ports::contract::append(&*self.store, stream, head, &pages)
            .await
            .expect("appended");
    }

    async fn subscribe(&self, token: &str, request: SubscribeRequest) -> Result<Books, Status> {
        subscribe_on(&self.channel, token, request).await
    }
}

async fn subscribe_on(
    channel: &Channel,
    token: &str,
    request: SubscribeRequest,
) -> Result<Books, Status> {
    let mut client = EventStreamServiceClient::new(channel.clone());
    let answers = client.subscribe(bearing(request, token)).await?;
    let mut books = Books(answers.into_inner());
    let first = tokio::time::timeout(PATIENCE, books.0.message()).await;
    let first = first.expect("answered at once")?.expect("open").what;
    let connected = subscribe_response::What::Connected(Connected {});
    assert_eq!(first, Some(connected), "told first that it is connected");
    Ok(books)
}

/// What a subscription is sent once it is connected.
#[derive(Debug)]
struct Books(Streaming<SubscribeResponse>);

impl Books {
    /// The next book; none where the stream is closed.
    async fn message(&mut self) -> Result<Option<EventBook>, Status> {
        let Some(answer) = self.0.message().await? else {
            return Ok(None);
        };
        match answer.what {
            Some(subscribe_response::What::Events(book)) => Ok(Some(book)),
            other => panic!("connected once, and then books: {other:?}"),
        }
    }
}

/// A subscription to `stream`.
fn to(stream: u8) -> SubscribeRequest {
    to_cover(Some(cover(stream)))
}

fn to_cover(cover: Option<Cover>) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom { cover })),
    }
}

/// The next `count` sequences delivered, each book checked to be the
/// stream's; a test fails if they do not come in time.
async fn sequences(books: &mut Books, count: usize) -> Vec<u64> {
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
async fn quiet(books: &mut Books, what: &str) {
    if let Ok(got) = tokio::time::timeout(QUIET, books.message()).await {
        panic!("{what}: {got:?} came");
    }
}

/// The stream's next item, an error, in time.
async fn ended_with(books: &mut Books) -> Status {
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
    asked.take();
    for (what, request) in [
        ("one stream", to(1)),
        ("every stream of the aggregate", every_stream()),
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
    // The first book may have several events.
    let mut got = sequences(&mut books, 1).await;
    let (first, last) = (got[0], got[got.len() - 1]);
    got.extend(sequences(&mut books, (40 - last) as usize).await);
    assert_eq!(got, (first..=40).collect::<Vec<_>>());
}

/// Why: one commit may write several events, and a subscriber keeps no place
/// here: it is sent all that the commit wrote, not the last of it.
#[tokio::test]
async fn a_commit_of_several_events_is_sent_whole() {
    let served = serve("sub-whole", pushed()).await;
    served.append(1).await;
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
    let pages: Vec<EventPage> = (1..4)
        .map(|sequence| angzarr_ports::contract::page(sequence, 1))
        .collect();
    angzarr_ports::contract::append(&*served.store, stored(1), 1, &pages)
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

/// A subscription to every stream of the counter's aggregate.
fn every_stream() -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: AGGREGATE.to_string(),
        })),
    }
}

/// The next `count` pages, keyed by their stream's root byte, each
/// stream's in the order they came.
async fn by_stream(books: &mut Books, count: usize) -> BTreeMap<u8, Vec<u64>> {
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
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
    let elsewhere = angzarr_ports::StreamRef {
        aggregate: "elsewhere",
        ..stored(1)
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

/// Stream `stream` of the counter, as a store's reference.
fn stored(stream: u8) -> angzarr_ports::StreamRef<'static> {
    let root = angzarr_proto::uuid::Uuid::try_from(&cover(stream).root.unwrap()).unwrap();
    angzarr_ports::StreamRef::main(AGGREGATE, root)
}

// --------------------------------------------- what a commit costs

/// The counter served, and what its read half is asked.
async fn serve_recorded(name: &str) -> (Following, Asked) {
    let asked = Asked::default();
    let kept = asked.clone();
    let served = serve_wrapped(name, pushed(), move |reads| Recorded { reads, asked: kept });
    (served.await, asked)
}

/// Why (the bus design's 9.1; ruling 442): the commit says which streams it
/// wrote, and brings the events. A subscription that listed the aggregate, or
/// read each commit's events back, would cost the store more with every
/// subscriber.
#[tokio::test]
async fn what_a_commit_recorded_is_sent_with_no_read_of_the_store() {
    let (served, asked) = serve_recorded("sub-no-read").await;
    for stream in 1..=3 {
        served.write(stream, 1, &format!("before-{stream}")).await;
    }
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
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
    assert_eq!(asked.take(), []);
    assert_eq!(asked.lists(), 0);
}

// ------------------------------------------- the gate, asked again

/// Why: a subscription outlives the request that opened it, so the gate is
/// asked again as it runs: once revoked, the subscriber's stream ends
/// UNAUTHENTICATED.
#[tokio::test]
async fn a_revoked_subscriber_is_cut_unauthenticated() {
    let follow = Follow {
        revalidate: SignedDuration::from_millis(20),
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
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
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
        revalidate: SignedDuration::from_millis(20),
        ..pushed()
    };
    let served = serve("sub-revoked-quiet", follow).await;
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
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
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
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

/// Why (C-2272): a subscription never ends of itself, so a stop that waited for one
/// would never end, and one that only dropped it would leave its subscriber to
/// guess. Each is told that the server stops, under the key a call then gets, and
/// may subscribe again elsewhere.
#[tokio::test]
async fn a_stop_ends_every_subscription_and_tells_why() {
    let served = serve("sub-stopped", pushed()).await;
    let mut streams = served.subscribe(WRITER, every_stream()).await.unwrap();
    let mut one = served.subscribe(WRITER, to(1)).await.unwrap();
    served.write(1, 1, "seen").await;
    assert_eq!(sequences(&mut one, 1).await, vec![0]);
    assert_eq!(sequences(&mut streams, 1).await, vec![0]);
    let stopping = tokio::spawn(served.running.shutdown());
    for books in [&mut streams, &mut one] {
        let told = ended_with(books).await;
        assert_eq!(told.code(), Code::Unavailable);
        assert_eq!(reason(&told), "ANGZARR_REASON_COMPONENT_STOPPED");
        assert_eq!(from_status(&told).args["component"], AGGREGATE);
    }
    let stopped = tokio::time::timeout(PATIENCE, stopping).await;
    let stopped = stopped.expect("the stop waits for no subscriber that reads");
    stopped.unwrap().expect("stops");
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

/// A read half whose books wait at a door, read or as they were written, the
/// first `free` of them aside: the test does what it will between the asking and
/// the answer.
struct Doored<R> {
    reads: R,
    free: AtomicUsize,
    door: Door,
}

#[derive(Clone)]
struct Door {
    /// One for each that has come to it.
    come: Arc<Semaphore>,
    /// One for each it lets through.
    open: Arc<Semaphore>,
}

impl<R: Served> Served for Doored<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R> Doored<R> {
    /// The door passed, or one of the free gone through.
    async fn passes(&self) {
        let (order, one_less) = (Ordering::SeqCst, |free: usize| free.checked_sub(1));
        if self.free.fetch_update(order, order, one_less).is_err() {
            self.door.come.add_permits(1);
            self.door.open.acquire().await.unwrap().forget();
        }
    }
}

impl<R: Queries> Queries for Doored<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        self.reads.streams(aggregate)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(async move {
            self.passes().await;
            self.reads.events(query).await
        })
    }
}

impl<R: Follows> Follows for Doored<R> {
    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(async move {
            self.passes().await;
            self.reads.written(stream, pages).await
        })
    }
}

/// The counter served, its books after the first `free` at a door.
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
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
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
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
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
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
    let pages: Vec<EventPage> = (0..5000)
        .map(|sequence| angzarr_ports::contract::page(sequence, 1))
        .collect();
    angzarr_ports::contract::append(&*served.store, stored(1), 0, &pages)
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
/// PERMISSION_DENIED at the call (decision 14.143; the owner's
/// ruling), never accepted as an absent stream that never grows; the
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
    let mut its_own = served.subscribe(SEVEN, every_stream()).await.unwrap();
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
    let mut its_own = served.subscribe(SEVEN, every_stream()).await.unwrap();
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
/// that is not 16 bytes, an edition (C-2291:
/// none is known; open, the subscription would wait for ever).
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

    for edition in ["what-if", ""] {
        let named = Cover {
            edition: Some(edition.to_string()),
            ..cover(1)
        };
        let status = refused(to_cover(Some(named))).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{edition:?}");
        assert_eq!(reason(&status), "angzarr-reads-unknown-edition");
    }

    let mut no_aggregate = every_stream();
    if let Some(subscribe_request::Target::Aggregate(from)) = no_aggregate.target.as_mut() {
        from.aggregate = String::new();
    }
    let status = refused(no_aggregate).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-no-aggregate");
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
        patience: SignedDuration::from_millis(50),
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
            pages: Vec::new(),
            causes: Default::default(),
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

/// A server and its one subscriber, which reads nothing: let go as too slow, so
/// that what ends its subscription waits behind more than the transport holds.
async fn stalled(name: &str) -> (Following, Books) {
    const WRITES: usize = 400;
    let signal = CommitSignal::new();
    let weak = signal.downgrade();
    let follow = Follow {
        patience: SignedDuration::from_millis(50),
        ..one_held()
    };
    let served = serve_wrapped(name, follow, |reads| Signalled {
        reads,
        signal: weak.clone(),
    })
    .await;
    let books = served.subscribe(WRITER, to(1)).await.unwrap();
    drop(signal);
    let page = "x".repeat(16 * 1024);
    for i in 0..WRITES {
        served.write(1, 1, &format!("{page}{i}")).await;
        let from = i as u64;
        if let Some(signal) = weak.upgrade() {
            signal.wrote(&[Touched {
                stream: cover(1),
                from,
                head: from + 1,
                pages: Vec::new(),
                causes: Default::default(),
            }]);
        }
    }
    let ended = tokio::time::timeout(PATIENCE, async {
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });
    ended.await.expect("the subscriber is let go");
    (served, books)
}

/// Why: what a subscriber is told last comes after what it was sent before, so a
/// stop with no grace waits for one that does not read, for as long as it does
/// not. A host that has to be done by some time gives a grace, and nobody holds
/// that stop up.
#[tokio::test]
async fn a_subscriber_that_does_not_read_holds_up_a_stop_with_no_grace_alone() {
    let (served, mut books) = stalled("sub-unread").await;
    let mut stopping = tokio::spawn(served.running.shutdown());
    let early = tokio::time::timeout(QUIET, &mut stopping).await;
    assert!(early.is_err(), "it waits for the subscriber");
    while let Ok(Some(_)) = books.message().await {}
    let stopped = tokio::time::timeout(PATIENCE, stopping).await;
    let stopped = stopped.expect("it ends once the subscriber has read");
    stopped.unwrap().expect("stops");

    let (served, _books) = stalled("sub-unread-grace").await;
    let stopping = served.running.shutdown_within(Duration::from_millis(100));
    let stopped = tokio::time::timeout(PATIENCE, stopping).await;
    stopped.expect("the grace ends it").expect("stops");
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
    // Too large to be told of: it is to be read.
    served.write(1, 1, &"x".repeat(1 << 20)).await;
    let status = ended_with(&mut books).await;
    assert_ne!(status.code(), Code::Ok);
    let ended = tokio::time::timeout(PATIENCE, books.message()).await;
    assert!(
        matches!(ended, Ok(Ok(None))),
        "and nothing after: {ended:?}"
    );
}

/// What the upcaster can make nothing of.
fn untranslated<T: Send + 'static>() -> BoxFuture<'static, Result<T, ReadError>> {
    let failure = CodedError::new(WireCode::Internal, "application-no-upcaster", []);
    Box::pin(async move { Err(ReadError::Upcast(failure)) })
}

/// A read half whose upcaster can make nothing of stream 1's events, nor of the one
/// of stream 3 at 1.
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

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        let holds_it = query.select.bounds();
        let holds_it = holds_it.0 <= 1 && holds_it.1.is_none_or(|to| to > 1);
        if query.cover == cover(1) || query.cover == cover(3) && holds_it {
            return untranslated();
        }
        self.0.events(query)
    }
}

impl<R: Follows> Follows for Untranslatable<R> {
    fn follow(&self) -> Follower {
        self.0.follow()
    }

    fn written<'a>(
        &'a self,
        stream: &'a Cover,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        let holds_it = pages.iter().any(|page| page.plain_sequence() == 1);
        if *stream == cover(1) || *stream == cover(3) && holds_it {
            return untranslated();
        }
        self.0.written(stream, pages)
    }
}

/// The event of stream `stream` at `sequence`, told of with no body.
fn bodyless(stream: u8, sequence: u64) -> EventBook {
    EventBook {
        cover: Some(cover(stream)),
        pages: vec![EventPage {
            sequence: Some(Sequence::at(sequence)),
            ..EventPage::default()
        }],
    }
}

/// Why (ruling 81): an event the daemon cannot translate fails that event and
/// holds its stream, not the connection, on which every other stream of the
/// aggregate waits. The subscriber is told of the event's place, with no body, so
/// its own read fails and holds that one stream.
#[tokio::test]
async fn an_event_that_cannot_be_upcast_is_told_of_without_it_and_the_rest_goes_on() {
    let served = serve_wrapped("sub-untranslatable", pushed(), Untranslatable).await;
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
    served.append(1).await;
    let next = tokio::time::timeout(PATIENCE, books.message()).await;
    let told = next.expect("in time").expect("no error").expect("open");
    assert_eq!(told, bodyless(1, 0));
    served.append(1).await;
    let next = tokio::time::timeout(PATIENCE, books.message()).await;
    let told = next.expect("in time").expect("no error").expect("open");
    assert_eq!(told, bodyless(1, 1));
    served.append(2).await;
    assert_eq!(
        by_stream(&mut books, 1).await,
        BTreeMap::from([(2, vec![0])])
    );
}

/// Why: of the events that one commit writes, only the one that cannot be
/// translated is told of without its body; were they all, the subscriber would
/// read each of the others from the store.
#[tokio::test]
async fn the_events_beside_one_that_cannot_be_upcast_are_sent() {
    let served = serve_wrapped("sub-untranslatable-one", pushed(), Untranslatable).await;
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
    served.append_all(3, 3).await;
    for sequence in 0..3 {
        let next = tokio::time::timeout(PATIENCE, books.message()).await;
        let told = next.expect("in time").expect("no error").expect("open");
        if sequence == 1 {
            assert_eq!(told, bodyless(3, 1));
            continue;
        }
        assert_eq!(told.pages.len(), 1);
        assert_eq!(told.pages[0].plain_sequence(), sequence);
        assert!(told.pages[0].body.is_some());
    }
}

/// Why: that a stream has an event is itself something of it. A caller that has
/// lost the stream is told nothing of it, untranslatable or not.
#[tokio::test]
async fn an_event_that_cannot_be_upcast_is_not_told_of_to_one_that_may_not_have_it() {
    let served = serve_wrapped("sub-untranslatable-taken", pushed(), Untranslatable).await;
    let mut books = served.subscribe(WRITER, every_stream()).await.unwrap();
    served.tokens.take_away("writer", 1);
    served.append(1).await;
    served.append(2).await;
    let next = tokio::time::timeout(PATIENCE, books.message()).await;
    let told = next.expect("in time").expect("no error").expect("open");
    assert_eq!(told.cover, Some(cover(2)), "the next it may have");
}
