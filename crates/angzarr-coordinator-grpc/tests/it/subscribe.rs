//! `Subscribe` over a real Unix socket: one stream, or every stream of an
//! aggregate, caught up from the subscriber's resume point and then followed
//! live, as a subscriber that has only a socket path and a token sees it. Live is pushed by the
//! store's commit signal; a commit the push cannot see (another process's)
//! is found by the change token's poll. Each test names its follow policy,
//! so which of the two delivered a page is never in doubt.

#![cfg(feature = "subscribe")]

use crate::counter;
use crate::support;

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroUsize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Coordinator, Exposure, Reach, Served};
use angzarr_coordinator_grpc::{
    Edge, Follow, Follows, Listener, Queries, Running, ServedReads, Server,
};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    BoxFuture, ChangeToken, CommitSignal, CommitWait, Follower, StoreError, WeakCommitSignal,
};
use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence, Uuid};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, CorrelationFrom, OneEdition, StreamCursor, StreamFrom,
    SubscribeRequest,
};
use angzarr_reads::{Query, ReadError, Reads};
use counter::{
    bearing, commands, counted, cover, Counter, Tokens, AGGREGATE, READER, SEVEN, WRITER,
};
use test_dir::TestDir;
use tonic::transport::Channel;
use tonic::{Code, Status, Streaming};

/// Longer than any test: a policy whose poll never comes round in one.
const NEVER: Duration = Duration::from_secs(3600);
/// How long a test waits for what must come.
const PATIENCE: Duration = Duration::from_secs(20);
/// How long a test watches for what must not come.
const QUIET: Duration = Duration::from_millis(1500);

/// A follow policy whose subscriber is never too slow: its patience never
/// runs out in a test.
fn policy(poll: Duration, revalidate_every: u32, buffer: usize) -> Follow {
    Follow {
        poll,
        revalidate_every: NonZeroU32::new(revalidate_every).unwrap(),
        revalidate: NEVER,
        buffer: NonZeroUsize::new(buffer).unwrap(),
        patience: NEVER,
    }
}

/// Pushed only: the poll never comes round.
fn pushed() -> Follow {
    policy(NEVER, 1000, 16)
}

/// A read half whose store does not push: its followers poll alone (what a
/// commit from another process looks like to this one).
struct Unpushed<R>(R);

impl<R: Served> Served for Unpushed<R> {
    fn exposure(&self) -> &Exposure {
        self.0.exposure()
    }
}

impl<R: Queries> Queries for Unpushed<R> {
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
        self.0.events(query)
    }
}

impl<R: Follows> Follows for Unpushed<R> {
    fn next_commit(&self) -> Option<CommitWait> {
        None
    }

    fn follow(&self) -> Follower {
        CommitSignal::new().follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.0.change_token()
    }
}

/// A read half whose change token fails once `failing` is set.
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
        self.reads.streams(aggregate)
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Failing<R> {
    fn next_commit(&self) -> Option<CommitWait> {
        self.reads.next_commit()
    }

    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        if self.failing.load(Ordering::SeqCst) {
            let failure = ReadError::from(StoreError::malformed_stream(cover(1)));
            return Box::pin(async move { Err(failure) });
        }
        self.reads.change_token()
    }
}

/// A read half that counts its catch-up reads.
struct Counting<R> {
    reads: R,
    events: Arc<AtomicUsize>,
}

impl<R: Served> Served for Counting<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R: Queries> Queries for Counting<R> {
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
        self.events.fetch_add(1, Ordering::SeqCst);
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for Counting<R> {
    fn next_commit(&self) -> Option<CommitWait> {
        self.reads.next_commit()
    }

    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.reads.change_token()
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
    fn next_commit(&self) -> Option<CommitWait> {
        self.reads.next_commit()
    }

    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.reads.change_token()
    }
}

/// A read half pushed by the test's own signal, never the store's: a
/// subscription waiting live holds a wait on it, so the signal outlives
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
    fn next_commit(&self) -> Option<CommitWait> {
        self.signal.upgrade().map(|signal| signal.wait())
    }

    fn follow(&self) -> Follower {
        self.signal.upgrade().expect("the test's signal").follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.reads.change_token()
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

    /// One event appended to stream `stream` by the store's own hand, past
    /// the gate.
    async fn append(&self, stream: u8) {
        let stream = stream_in(stream, None);
        let head = angzarr_ports::EventStore::head(&*self.store, stream).await;
        let head = head.expect("read").next_sequence;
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

/// A subscription to `stream` from `from`.
fn from(stream: u8, from: u64) -> SubscribeRequest {
    from_cover(Some(cover(stream)), from)
}

fn from_cover(cover: Option<Cover>, from_sequence: u64) -> SubscribeRequest {
    SubscribeRequest {
        target: Some(subscribe_request::Target::Stream(StreamFrom {
            cover,
            from_sequence: Some(Sequence::at(from_sequence)),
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
    let mut first = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    let mut second = served.subscribe(WRITER, from(2, 0)).await.unwrap();
    assert_eq!(served.edge_spawner.handed(), 2, "one task per subscription");
    served.write(1, 1, "one").await;
    served.write(2, 1, "two").await;
    assert_eq!(sequences(&mut first, 1).await, vec![0]);
    assert_eq!(sequences(&mut second, 1).await, vec![0]);
    assert_eq!(served.edge_spawner.handed(), 2, "a write spawns nothing");
    assert_eq!(served.server_spawner.handed(), 1, "the one listener's task");
}

// ------------------------------------------------- catch-up, then live

/// Why: a subscriber resuming from a position gets every page from it
/// (inclusive), none before it, then each page as it commits, with no gap
/// or repeat at the seam; the push delivers it, since this policy's poll
/// never comes round.
#[tokio::test]
async fn catch_up_from_the_resume_point_then_live_pages_as_they_commit() {
    let served = serve("sub-catch-up", pushed()).await;
    served.write(1, 3, "before").await;
    served.write(2, 1, "elsewhere").await;
    let mut books = served.subscribe(WRITER, from(1, 1)).await.unwrap();
    assert_eq!(sequences(&mut books, 2).await, vec![1, 2]);
    served.write(1, 2, "after").await;
    assert_eq!(sequences(&mut books, 2).await, vec![3, 4]);
    served.write(2, 1, "elsewhere-again").await;
    quiet(&mut books, "another stream's commit").await;
}

/// Why: a subscription that starts before its stream exists waits for it,
/// and its first page comes by push, not after a poll.
#[tokio::test]
async fn a_subscription_to_an_empty_stream_gets_its_first_page_when_it_commits() {
    let served = serve("sub-empty", pushed()).await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    quiet(&mut books, "nothing committed").await;
    served.write(1, 1, "first").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
}

/// Why: a resume point past the head is a position still owed: nothing
/// below it comes, the pages from it do.
#[tokio::test]
async fn a_resume_point_past_the_head_waits_for_its_page() {
    let served = serve("sub-ahead", pushed()).await;
    served.write(1, 1, "a").await;
    let mut books = served.subscribe(WRITER, from(1, 3)).await.unwrap();
    served.write(1, 2, "b").await;
    quiet(&mut books, "pages below the resume point").await;
    served.write(1, 1, "c").await;
    assert_eq!(sequences(&mut books, 1).await, vec![3]);
}

/// Why: the race between the catch-up and live is where a gap or a repeat
/// would hide: writes landing all through the subscription's start are
/// delivered once each, in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_racing_the_catch_up_are_delivered_once_each_in_order() {
    let served = Arc::new(serve("sub-race", pushed()).await);
    served.write(1, 5, "seed").await;
    let writer = {
        let served = Arc::clone(&served);
        tokio::spawn(async move { served.write(1, 40, "racing").await })
    };
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    let got = sequences(&mut books, 45).await;
    writer.await.unwrap();
    assert_eq!(got, (0..45).collect::<Vec<_>>());
    quiet(&mut books, "a repeat").await;
}

// --------------------------------------------------- an aggregate's streams

/// A subscription to every stream of the counter's aggregate on `edition`,
/// each listed stream from its cursor.
fn aggregate(seen: &[(u8, u64)], edition: Option<&str>) -> SubscribeRequest {
    let seen = seen
        .iter()
        .map(|&(stream, next)| StreamCursor {
            cover: Some(Cover {
                edition: edition.map(str::to_string),
                ..cover(stream)
            }),
            next_sequence: Some(Sequence::at(next)),
        })
        .collect();
    SubscribeRequest {
        target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
            aggregate: AGGREGATE.to_string(),
            seen,
            edition: Some(OneEdition {
                name: edition.map(str::to_string),
            }),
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

/// C-0953: an aggregate subscription catches up every stream of the aggregate,
/// each in sequence order, then goes live, a stream that starts after it
/// opened included; another aggregate's commits never reach it.
#[tokio::test]
async fn an_aggregate_subscription_catches_up_every_stream_then_goes_live() {
    let served = serve("sub-aggregate", pushed()).await;
    served.write(1, 3, "one").await;
    served.write(2, 2, "two").await;
    let mut books = served
        .subscribe(WRITER, aggregate(&[], None))
        .await
        .unwrap();
    assert_eq!(
        by_stream(&mut books, 5).await,
        BTreeMap::from([(1, vec![0, 1, 2]), (2, vec![0, 1])])
    );
    served.write(3, 1, "three").await;
    served.write(1, 1, "one-more").await;
    assert_eq!(
        by_stream(&mut books, 2).await,
        BTreeMap::from([(1, vec![3]), (3, vec![0])])
    );
}

/// C-0954: each listed stream resumes from its cursor, inclusive; a stream
/// not listed is read from its start.
#[tokio::test]
async fn an_aggregate_subscription_resumes_each_stream_from_its_cursor() {
    let served = serve("sub-aggregate-cursor", pushed()).await;
    served.write(1, 4, "one").await;
    served.write(2, 2, "two").await;
    let mut books = served
        .subscribe(WRITER, aggregate(&[(1, 3)], None))
        .await
        .unwrap();
    assert_eq!(
        by_stream(&mut books, 3).await,
        BTreeMap::from([(1, vec![3]), (2, vec![0, 1])])
    );
    quiet(&mut books, "a page below the cursor").await;
}

/// C-0955: an aggregate subscription in an edition reads only the streams
/// forked into it, as the edition reads them.
#[tokio::test]
async fn an_aggregate_subscription_in_an_edition_reads_only_its_forked_streams() {
    let served = serve("sub-aggregate-edition", pushed()).await;
    served.write(1, 2, "one").await;
    served.write(2, 2, "two").await;
    let root = angzarr_proto::uuid::Uuid::try_from(&cover(1).root.unwrap()).unwrap();
    let forked = angzarr_ports::StreamRef {
        aggregate: AGGREGATE,
        root,
        edition: Some("what-if"),
    };
    angzarr_ports::contract::fork(&*served.store, forked).await;
    let as_read = counter::events(
        &served.channel,
        WRITER,
        angzarr_proto_transport_distributed::v1::Query {
            cover: Some(Cover {
                edition: Some("what-if".to_string()),
                ..cover(1)
            }),
            ..counter::from_sequence(1, 0)
        },
    )
    .await
    .unwrap();
    let expected: Vec<u64> = as_read[0]
        .pages
        .iter()
        .map(EventPage::plain_sequence)
        .collect();

    let mut books = served
        .subscribe(WRITER, aggregate(&[], Some("what-if")))
        .await
        .unwrap();
    assert_eq!(
        by_stream(&mut books, expected.len()).await,
        BTreeMap::from([(1, expected)])
    );
    quiet(&mut books, "a stream not forked into the edition").await;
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
    let mut request = aggregate(&[], None);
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

/// A read half that, the first time it lists the aggregate's streams,
/// forks stream 1 into edition "later" with an event of its own, AFTER
/// the listing was read: the subscription's catch-up has armed its push
/// and listed, so the new edition's stream is in no listing that
/// subscription has made, and only the push can bring it in. The fork
/// lands in the one moment a subscription that lists before arming would
/// miss for good.
struct ForkingOnList<R> {
    reads: R,
    store: Arc<std::sync::Mutex<Option<Arc<MemoryStore>>>>,
}

impl<R: Served> Served for ForkingOnList<R> {
    fn exposure(&self) -> &Exposure {
        self.reads.exposure()
    }
}

impl<R: Queries> Queries for ForkingOnList<R> {
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        Box::pin(async move {
            let listed = self.reads.streams(aggregate).await;
            let store = self.store.lock().unwrap().take();
            if let Some(store) = store {
                let at = angzarr_ports::EventStore::head(&*store, stream_in(1, None))
                    .await
                    .unwrap()
                    .next_sequence;
                fork_with_own(&store, 1, None, "later", at, 1).await;
            }
            listed
        })
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        self.reads.edition_known(name)
    }

    fn events<'a>(&'a self, query: &'a Query) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        self.reads.events(query)
    }
}

impl<R: Follows> Follows for ForkingOnList<R> {
    fn next_commit(&self) -> Option<CommitWait> {
        self.reads.next_commit()
    }

    fn follow(&self) -> Follower {
        self.reads.follow()
    }

    fn change_token(&self) -> BoxFuture<'_, Result<ChangeToken, ReadError>> {
        self.reads.change_token()
    }
}

/// C-1081 (decision 14.142): an aggregate subscription naming no edition
/// covers every edition: main's streams under main's cover, each edition
/// stream's own pages (its fork and after) under its edition's, an
/// edition forked while the subscription is live included, once each and
/// with no main page sent again under an edition's cover. The fork of
/// "later" is forced into the gap between the catch-up's listing and its
/// read, so it is found by the push armed before the listing.
#[tokio::test]
async fn an_aggregate_subscription_with_no_edition_reads_every_edition_one_forked_live_included() {
    let store = Arc::new(std::sync::Mutex::new(None));
    let wrapped = Arc::clone(&store);
    let served = serve_wrapped("sub-every-edition", pushed(), move |reads| ForkingOnList {
        reads,
        store: wrapped,
    })
    .await;
    served.write(1, 3, "one").await;
    fork_with_own(&served.store, 1, None, "what-if", 3, 1).await;
    *store.lock().unwrap() = Some(Arc::clone(&served.store));

    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    let what_if = Some("what-if".to_string());
    let later = Some("later".to_string());
    assert_eq!(
        by_timeline(&mut books, 7).await,
        BTreeMap::from([
            ((1, None), vec![0, 1, 2]),
            ((1, what_if.clone()), vec![3, 4]),
            ((1, later.clone()), vec![3, 4]),
        ])
    );
    assert!(store.lock().unwrap().is_none(), "forked after the listing");
    quiet(&mut books, "a page sent twice").await;
    served.write(1, 1, "one-more").await;
    assert_eq!(
        by_timeline(&mut books, 1).await,
        BTreeMap::from([((1, None), vec![3])]),
        "main's later event reaches no edition"
    );
}

/// C-1082 (decision 14.142): a subscription to one edition forked from an
/// edition is sent its timeline as it reads: main's pages below the
/// parent's fork, the parent's below its own fork, then its own, every
/// book under its cover, and none of the parent's later events.
#[tokio::test]
async fn a_subscription_to_an_edition_forked_from_an_edition_walks_back_through_its_ancestors() {
    let served = serve("sub-deeper", pushed()).await;
    served.write(1, 3, "one").await;
    fork_with_own(&served.store, 1, None, "what-if", 3, 2).await;
    fork_with_own(&served.store, 1, Some("what-if"), "deeper", 5, 1).await;
    let more = angzarr_ports::contract::page(6, 0xB0);
    angzarr_ports::contract::append(&*served.store, stream_in(1, Some("what-if")), 6, &[more])
        .await
        .expect("the parent's later event");

    let mut books = served
        .subscribe(WRITER, aggregate(&[], Some("deeper")))
        .await
        .unwrap();
    let got = by_timeline(&mut books, 7).await;
    assert_eq!(
        got,
        BTreeMap::from([((1, Some("deeper".to_string())), (0..7).collect())])
    );
    quiet(&mut books, "the parent's later event").await;
}

/// C-0831, C-0830: an aggregate subscription naming an edition nothing is
/// forked into is NOT_FOUND; one whose cursor is of another aggregate is
/// INVALID_ARGUMENT; neither delivers anything.
#[tokio::test]
async fn an_aggregate_subscription_to_an_unknown_edition_or_with_a_foreign_cursor_is_refused() {
    let served = serve("sub-aggregate-refused", pushed()).await;
    served.write(1, 1, "one").await;
    let status = served
        .subscribe(WRITER, aggregate(&[], Some("what-if")))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);

    let mut foreign = aggregate(&[(1, 0)], None);
    if let Some(subscribe_request::Target::Aggregate(from)) = foreign.target.as_mut() {
        from.seen[0].cover.as_mut().unwrap().aggregate = "payment".to_string();
    }
    let status = served.subscribe(WRITER, foreign).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        reason(&status),
        "angzarr-coordinator-grpc-subscribe-bad-cursor"
    );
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
/// subscription that listed the aggregate and read every stream of it at
/// each commit would cost the store more the more it holds, for every
/// subscriber. The list is asked for once, at the start.
#[tokio::test]
async fn one_commit_reads_only_the_streams_it_wrote() {
    let (served, asked) = serve_recorded("sub-one-stream").await;
    for stream in 1..=3 {
        served.write(stream, 1, &format!("before-{stream}")).await;
    }
    let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
    by_stream(&mut books, 3).await;
    asked.take();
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
    assert_eq!(asked.lists(), 1, "at the start alone");
}

/// Why: a daemon has a subscriber for each session and each browser. What
/// one commit costs the store must not grow with them: its events are read
/// once, and sent to each subscriber that is where the others are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_commit_is_read_once_however_many_subscribers() {
    const COMMITS: u64 = 20;
    let (served, asked) = serve_recorded("sub-one-read").await;
    served.write(1, 1, "before").await;
    let mut subscribers = Vec::new();
    for _ in 0..8 {
        let mut books = served.subscribe(WRITER, every_edition()).await.unwrap();
        assert_eq!(sequences(&mut books, 1).await, vec![0]);
        subscribers.push(books);
    }
    asked.take();
    for commit in 1..=COMMITS {
        served.write(1, 1, &format!("live-{commit}")).await;
        for books in &mut subscribers {
            assert_eq!(sequences(books, 1).await, vec![commit]);
        }
    }
    assert_eq!(asked.take(), vec![cover(1); 20], "one read a commit");
}

/// Why: a handler that comes back sends its position on every stream it
/// knows, thousands for a session of any age. Only those with something past
/// it are read.
#[tokio::test]
async fn a_subscriber_that_comes_back_costs_only_the_streams_past_its_cursors() {
    let (served, asked) = serve_recorded("sub-comes-back").await;
    for stream in 1..=4 {
        served.write(stream, 2, &format!("before-{stream}")).await;
    }
    asked.take();
    let seen = [(1, 2), (2, 2), (3, 1)];
    let mut books = served
        .subscribe(WRITER, aggregate(&seen, None))
        .await
        .unwrap();
    assert_eq!(
        by_stream(&mut books, 3).await,
        BTreeMap::from([(3, vec![1]), (4, vec![0, 1])])
    );
    served.write(1, 1, "live").await;
    by_stream(&mut books, 1).await;
    let mut read = asked.take();
    read.sort_by_key(|cover| cover.root.as_ref().map(|root| root.value.to_vec()));
    assert_eq!(read, [cover(1), cover(3), cover(4)]);
}

// ------------------------------------------------ the fallback: the poll

/// Why: a commit the push cannot see (another process's) is still
/// delivered: the change token's poll finds it.
#[tokio::test]
async fn a_commit_the_push_cannot_see_is_found_by_the_poll() {
    let served = serve_wrapped(
        "sub-poll",
        policy(Duration::from_millis(50), 1000, 16),
        Unpushed,
    )
    .await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    served.write(1, 2, "unpushed").await;
    assert_eq!(sequences(&mut books, 2).await, vec![0, 1]);
    served.write(1, 1, "again").await;
    assert_eq!(sequences(&mut books, 1).await, vec![2]);
}

/// Why: a poll that finds the change token unchanged reads nothing: the
/// stream is read again only when something was committed.
#[tokio::test]
async fn a_poll_that_sees_no_commit_reads_nothing() {
    let events = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&events);
    let served = serve_wrapped(
        "sub-quiet-poll",
        policy(Duration::from_millis(10), 1000, 16),
        move |reads| Counting {
            reads,
            events: count,
        },
    )
    .await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    quiet(&mut books, "nothing committed").await;
    assert_eq!(events.load(Ordering::SeqCst), 1, "the catch-up alone");
    served.write(1, 1, "read").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
    assert!(events.load(Ordering::SeqCst) >= 2, "the commit is read");
}

/// Why: with neither a push nor a poll that comes round, nothing wakes the
/// subscription: what the poll test delivers, the poll delivered.
#[tokio::test]
async fn with_no_push_and_no_poll_nothing_is_delivered_live() {
    let served = serve_wrapped("sub-nothing", pushed(), Unpushed).await;
    served.write(1, 1, "caught-up").await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    assert_eq!(
        sequences(&mut books, 1).await,
        vec![0],
        "the catch-up still reads"
    );
    served.write(1, 1, "unseen").await;
    quiet(&mut books, "a commit with nothing to wake on").await;
}

/// Why: the poll is the policy's: the default poll comes round well within
/// a quiet spell, so a test relying on a never-polling policy really is
/// relying on the policy it set.
#[tokio::test]
async fn the_default_policy_polls() {
    let served = serve_wrapped("sub-default", Follow::default(), Unpushed).await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    served.write(1, 1, "polled").await;
    assert_eq!(sequences(&mut books, 1).await, vec![0]);
}

// -------------------------------------------- the gate, every few wakes

/// Why: a subscription outlives the request that opened it, so the gate is
/// asked again as it runs: once revoked, the subscriber's stream ends
/// UNAUTHENTICATED.
#[tokio::test]
async fn a_revoked_subscriber_is_cut_unauthenticated() {
    let served = serve("sub-revoked", policy(Duration::from_millis(20), 2, 16)).await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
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

/// Why: the gate is asked every few wakes, not on every one: with a
/// policy of every thousandth wake, a revocation is not noticed in a quiet
/// spell of a few dozen.
#[tokio::test]
async fn the_gate_is_asked_only_every_few_wakes() {
    let served = serve("sub-few-wakes", policy(Duration::from_millis(20), 1000, 16)).await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    served.tokens.revoke("writer");
    quiet(&mut books, "a revocation before its wake").await;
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
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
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
    let status = served.subscribe(WRITER, from(1, 0)).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}

/// Why: a credential the gate does not know is refused at the call.
#[tokio::test]
async fn an_unknown_credential_cannot_subscribe() {
    let served = serve("sub-unknown", pushed()).await;
    let status = served.subscribe("nobody", from(1, 0)).await.unwrap_err();
    assert_eq!(status.code(), Code::Unauthenticated);
}

/// Why: a subscription the caller may not have (no follow read allowed, a
/// stream it does not own, or an aggregate cursor naming one) is refused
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
    denied_with(served.subscribe(READER, from(1, 0)).await.unwrap_err());
    denied_with(served.subscribe(SEVEN, from(1, 0)).await.unwrap_err());
    denied_with(
        served
            .subscribe(SEVEN, aggregate(&[(1, 0)], None))
            .await
            .unwrap_err(),
    );
    let denied = served.tokens.denied();
    assert!(
        denied.iter().any(|d| d.contains("SelectionNotAllowed")),
        "{denied:?}"
    );
    assert!(denied.iter().any(|d| d.contains("NotOwner")), "{denied:?}");
    // Its own stream it follows; an aggregate's, only those it owns.
    let mut owned = served.subscribe(SEVEN, from(7, 0)).await.unwrap();
    let mut its_own = served.subscribe(SEVEN, aggregate(&[], None)).await.unwrap();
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
/// nothing of them reaches the audit sink, at its catch-up or as it follows
/// new streams; a subscription naming a stream the caller may not follow is
/// still refused and audited.
#[tokio::test]
async fn an_aggregate_subscriptions_filter_is_not_audited_and_a_refusal_is() {
    let served = serve("sub-filter-audit", pushed()).await;
    served.write(1, 2, "not-seven's").await;
    let mut its_own = served.subscribe(SEVEN, aggregate(&[], None)).await.unwrap();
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
    served
        .subscribe(SEVEN, aggregate(&[(1, 0)], None))
        .await
        .unwrap_err();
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

    let no_cover = refused(from_cover(None, 0)).await.unwrap_err();
    assert_eq!(reason(&no_cover), "angzarr-reads-no-aggregate");

    let no_aggregate = Cover {
        aggregate: String::new(),
        ..cover(1)
    };
    let status = refused(from_cover(Some(no_aggregate), 0))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-no-aggregate");

    let no_root = Cover {
        root: None,
        ..cover(1)
    };
    let status = refused(from_cover(Some(no_root), 0)).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-bad-root");

    let short_root = Cover {
        root: Some(Uuid {
            value: vec![1; 3].into(),
        }),
        ..cover(1)
    };
    let status = refused(from_cover(Some(short_root), 0)).await.unwrap_err();
    assert_eq!(reason(&status), "angzarr-reads-bad-root");

    let empty_edition = Cover {
        edition: Some(String::new()),
        ..cover(1)
    };
    let status = refused(from_cover(Some(empty_edition), 0))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(reason(&status), "angzarr-reads-empty-edition");

    let unknown_edition = Cover {
        edition: Some("nope".to_string()),
        ..cover(1)
    };
    let status = refused(from_cover(Some(unknown_edition), 0))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);

    let correlation = SubscribeRequest {
        target: Some(subscribe_request::Target::Correlation(
            CorrelationFrom::default(),
        )),
    };
    let status = refused(correlation).await.unwrap_err();
    assert_eq!(status.code(), Code::Unimplemented);
}

// --------------------------------------- cut, resumed; slow; gone; failed

/// Why: a connection closed under a subscription (the listener's age cap)
/// ends it; the subscriber resumes from the last sequence it received + 1
/// on a new connection, and loses nothing and repeats nothing.
#[tokio::test]
async fn a_subscription_cut_by_the_connection_age_resumes_from_its_position() {
    let dir = TestDir::new("sub-cut");
    let path = support::socket_in(&dir, "s.sock");
    let listener = Listener::uds(&path)
        .max_connection_age(Duration::from_millis(300))
        .max_connection_age_grace(Duration::from_millis(100));
    let served = serve_as(dir, path.clone(), listener, pushed(), |reads| reads).await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    served.write(1, 2, "before-the-cut").await;
    let mut got = sequences(&mut books, 2).await;
    let cut = tokio::time::timeout(PATIENCE, async {
        while let Ok(Some(book)) = books.message().await {
            got.extend(book.pages.iter().map(EventPage::plain_sequence));
        }
    })
    .await;
    assert!(cut.is_ok(), "the connection's age cuts the stream");
    let resume = got.last().unwrap() + 1;
    let channel = support::uds(&path).await;
    let mut resumed = subscribe_on(&channel, WRITER, from(1, resume))
        .await
        .unwrap();
    commands(&channel)
        .record(bearing(counted(1, "after-the-cut"), WRITER))
        .await
        .unwrap();
    let missing = (3 - resume) as usize;
    got.extend(sequences(&mut resumed, missing).await);
    assert_eq!(got, vec![0, 1, 2]);
}

/// Why: a subscriber slower than its buffer, but within its patience, is
/// held by backpressure, not dropped, and loses nothing: the subscription
/// reads no further until it takes a book, and then every page comes, in
/// order.
#[tokio::test]
async fn a_slow_subscriber_loses_nothing() {
    let served = serve("sub-slow", policy(NEVER, 1000, 1)).await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    served.write(1, 30, "unread").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sequences(&mut books, 30).await, (0..30).collect::<Vec<_>>());
}

/// Why (C-0956; the owner's principle, the system over one subscriber): a
/// subscriber that stops reading is held to its buffer for the follow's
/// patience, then dropped RESOURCE_EXHAUSTED
/// DISTRIBUTED_REASON_SUBSCRIBER_TOO_SLOW; it resubscribes from its cursor
/// and loses nothing. Meanwhile every write completes and another
/// subscriber is sent everything: neither waits for the slow one. The
/// stall is forced: the slow subscriber reads nothing until the server has
/// let it go, which the test's push signal outliving no subscription
/// tells. Each page, of 16 KiB, is pushed on its own, so it travels as a
/// book of its own: far more books than the transport, the encoder and
/// the buffer hold between them.
#[tokio::test]
async fn a_subscriber_that_stops_reading_is_dropped_too_slow_and_resumes_losing_nothing() {
    const BIG: usize = 400;
    let signal = CommitSignal::new();
    let weak = signal.downgrade();
    let follow = Follow {
        patience: Duration::from_millis(50),
        ..policy(NEVER, 1000, 1)
    };
    let served = serve_wrapped("sub-too-slow", follow, |reads| Signalled {
        reads,
        signal: weak.clone(),
    })
    .await;
    let mut slow = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    let mut other = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    drop(signal);
    let notify = || weak.upgrade().expect("a subscription waits").notify();
    served.write(1, 5, "read").await;
    notify();
    assert_eq!(sequences(&mut slow, 5).await, (0..5).collect::<Vec<_>>());
    assert_eq!(sequences(&mut other, 5).await, (0..5).collect::<Vec<_>>());

    let total = 5 + BIG as u64;
    let everything: Vec<u64> = (5..total).collect();
    let reading = tokio::spawn(async move { sequences(&mut other, BIG).await });
    let page = "x".repeat(16 * 1024);
    for i in 0..BIG {
        served.write(1, 1, &format!("{page}{i}")).await;
        notify();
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
    let cursor = got.last().map_or(5, |last| last + 1);
    assert_eq!(got, (5..cursor).collect::<Vec<_>>(), "in order, no gap");

    let mut resumed = served.subscribe(WRITER, from(1, cursor)).await.unwrap();
    let rest = usize::try_from(total - cursor).unwrap();
    assert_eq!(
        sequences(&mut resumed, rest).await,
        (cursor..total).collect::<Vec<_>>(),
        "every page after its cursor"
    );
}

/// Why: a subscriber that leaves ends its subscription, and nothing of it
/// is left holding the store.
#[tokio::test]
async fn a_subscriber_that_leaves_ends_its_subscription() {
    let served = serve("sub-gone", pushed()).await;
    let baseline = Arc::strong_count(&served.store);
    let books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
    drop(books);
    let released = tokio::time::timeout(PATIENCE, async {
        while Arc::strong_count(&served.store) > baseline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(released.is_ok(), "the subscription let go of the store");
}

/// Why: a read that fails mid-stream is told as the stream's last item;
/// the subscriber resumes from its position on a new subscription.
#[tokio::test]
async fn a_read_that_fails_live_ends_the_stream_with_its_status() {
    let failing = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&failing);
    let served = serve_wrapped("sub-failed", pushed(), move |reads| Failing {
        reads,
        failing: flag,
    })
    .await;
    let mut books = served.subscribe(WRITER, from(1, 0)).await.unwrap();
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

/// Why: a read that fails at the start is the call's refusal.
#[tokio::test]
async fn a_read_that_fails_at_the_start_is_refused_at_the_call() {
    let served = serve_wrapped("sub-failed-first", pushed(), |reads| Failing {
        reads,
        failing: Arc::new(AtomicBool::new(true)),
    })
    .await;
    let status = served.subscribe(WRITER, from(1, 0)).await.unwrap_err();
    assert_ne!(status.code(), Code::Ok);
}
