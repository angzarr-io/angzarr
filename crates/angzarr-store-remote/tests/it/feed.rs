//! A handler of another process, whole: the daemon that owns the events
//! ([`Daemon`]), a real connection, [`SubscribeFeed`], and the hub that feeds
//! a handler of the daemon's own process as well. Only the connection is
//! different, so what is held here is what only it can get wrong: that a
//! handler that was away reads what it missed and nothing else, what it is sent
//! twice, and how it hears that the connection is gone.
//!
//! The runner is the other process: its handler, and a store of its own for
//! the positions. What the handler is given is told to the test as its step
//! ends, so no test waits for a time.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{
    positions_of, start, Answer, Book, Events, Feed, Handled, Handler, Hub, Notice, Parts,
    StreamKey, Turned,
};
use angzarr_coordinator_grpc::Follow;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    contract, tombstone, Backoff, BoxFuture, CommitSignal, EventRead, EventStore, Opaque,
    PositionKey, PositionStore, Purge, Slice, StoreError, StreamRef, Waiting, Write,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::split::splice;
use angzarr_proto::v1::{event_page, Cover, EventPage, Sequence, Uuid};
use angzarr_proto::{Any, CodedError};
use angzarr_reads::angzarr_coordinator_base::UpcastPages;
use angzarr_reads::Reads as Served;
use angzarr_store_remote::{RemoteStore, SubscribeFeed};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::daemon::{Address, Daemon, OnTestRuntime, AGGREGATE};
use crate::on_tokio::OnTokio;

/// The handler, as its positions name it.
const RUNNER: &str = "reactor-first-runner";

/// Bounds a wait for what must come.
const BOUND: Duration = Duration::from_secs(20);

async fn soon<T>(waited: impl std::future::Future<Output = T>) -> T {
    let came = tokio::time::timeout(BOUND, waited).await;
    came.expect("in time")
}

/// Stream `root` of the daemon's aggregate.
fn stream(root: u8) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// The same stream in edition `name`.
fn in_edition(root: u8, name: &str) -> Cover {
    Cover {
        edition: Some(name.to_string()),
        ..stream(root)
    }
}

async fn head(store: &MemoryStore, stream: &Cover) -> u64 {
    let stream = StreamRef::try_from(stream).expect("a stream");
    let head = EventStore::head(store, stream).await;
    head.expect("read").next_sequence
}

/// `count` more events on `stream`, each a commit of its own.
async fn commit(store: &MemoryStore, stream: &Cover, count: u64) {
    for _ in 0..count {
        let sequence = head(store, stream).await;
        write(store, stream, contract::page(sequence, 1)).await;
    }
}

async fn write(store: &MemoryStore, stream: &Cover, page: EventPage) {
    let at = StreamRef::try_from(stream).expect("a stream");
    let sequence = page.plain_sequence();
    let committed = contract::append(store, at, sequence, &[page]).await;
    committed.expect("committed");
}

/// The handler: it keeps its position in its own store, as a step does, and
/// says what it was given.
struct Runner {
    own: Arc<MemoryStore>,
    given: mpsc::UnboundedSender<Given>,
    /// What its next books of a root come to, if not to their end.
    next: Mutex<BTreeMap<u8, VecDeque<Does>>>,
}

/// One book the handler was given: its stream and its events.
type Given = (Cover, Vec<EventPage>);

enum Does {
    /// It says that it has begun, waits for the test, then handles the book.
    Waits(oneshot::Sender<()>, oneshot::Receiver<()>),
    Fails,
}

impl Handler for Runner {
    type Answer = ();

    fn wants(&self, stream: &Cover) -> bool {
        stream.aggregate == AGGREGATE
    }

    fn takes_books(&self) -> bool {
        true
    }

    fn paused<'a>(&'a self, _stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(async { Ok(false) })
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        Box::pin(async move {
            let stream = book.stream.cover().clone();
            let root = stream.root.as_ref().map_or(0, |root| root.value[0]);
            let does = (self.next.lock().unwrap().get_mut(&root)).and_then(VecDeque::pop_front);
            let pages = book.pages.iter().map(|page| page.encoded(&Opaque));
            let pages: Vec<EventPage> = pages.map(|page| page.expect("encoded")).collect();
            let given = || self.given.send((stream.clone(), pages.clone()));
            match does {
                Some(Does::Fails) => {
                    let _ = given();
                    return Handled::Failed(CodedError::new(Code::Unavailable, "away", []));
                }
                Some(Does::Waits(begun, gate)) => {
                    let _ = begun.send(());
                    let _ = gate.await;
                }
                None => {}
            }
            let marks = [book.mark(book.next())];
            let landed = self.own.write(Write::marks(RUNNER, &marks)).await;
            match landed {
                Ok(_) => {
                    let _ = given();
                    Handled::To {
                        next: book.next(),
                        answer: (),
                    }
                }
                Err(StoreError::PositionMoved { .. }) => Handled::Moved,
                Err(error) => Handled::Failed(self.coded(&error)),
            }
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        CodedError::new(Code::Unavailable, error.code(), [])
    }
}

/// The daemon's store as the hub reads it, and each stream it read.
struct Reads {
    remote: RemoteStore,
    read: Mutex<Vec<Cover>>,
}

impl EventRead for Reads {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.read.lock().unwrap().push(stream.to_cover());
        self.remote.read(stream, from, to).await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        panic!("{aggregate} is listed, and nothing asks for that")
    }
}

/// The runner's process: started, fed by nothing yet.
struct Process {
    hub: Hub<Runner>,
    runner: Arc<Runner>,
    reads: Arc<Reads>,
    remote: RemoteStore,
    given: mpsc::UnboundedReceiver<Given>,
}

/// An attachment, as it runs.
type Attachment = JoinHandle<Result<(), StoreError>>;

impl Process {
    /// The handler on its own tasks, its events read from `remote`, its
    /// positions in `own`.
    fn started(remote: RemoteStore, own: &Arc<MemoryStore>) -> Process {
        let (given, books) = mpsc::unbounded_channel();
        let runner = Arc::new(Runner {
            own: Arc::clone(own),
            given,
            next: Mutex::default(),
        });
        let reads = Arc::new(Reads {
            remote: remote.clone(),
            read: Mutex::default(),
        });
        let quick = Duration::from_millis(1);
        let parts = Parts {
            handler: Arc::clone(&runner),
            positions: positions_of(Arc::clone(own), RUNNER),
            events: Arc::new(Events::new(Arc::clone(&reads), Arc::new(Opaque))),
            commits: CommitSignal::new().follow(),
            instances: NonZeroUsize::new(2).expect("two"),
            retry: Backoff {
                initial: quick,
                multiplier: 1.0,
                max: quick,
                jitter: 0.0,
            },
        };
        let time = Arc::new(OnTokio::new());
        Process {
            hub: start(RUNNER, parts, &OnTestRuntime::here(), time),
            runner,
            reads,
            remote,
            given: books,
        }
    }

    /// Started, and attached: handed what commits from now on.
    async fn attached(daemon: &Daemon, own: &Arc<MemoryStore>) -> (Process, Attachment) {
        let process = Process::started(daemon.remote().await, own);
        let attachment = process.attach().await;
        (process, attachment)
    }

    /// A new connection.
    async fn attach(&self) -> Attachment {
        let feed = SubscribeFeed::open(&self.remote, AGGREGATE).await;
        tokio::spawn(self.hub.attach(feed.expect("subscribed")))
    }

    /// The streams the hub has read, each once.
    fn read(&self) -> BTreeSet<String> {
        self.reads.read.lock().unwrap().iter().map(name).collect()
    }

    /// The events the handler is given until it has had `count`, by stream,
    /// each stream's in the order they came.
    async fn given(&mut self, count: usize) -> BTreeMap<String, Vec<u64>> {
        let mut given: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        let mut had = 0;
        while had < count {
            let came = tokio::time::timeout(BOUND, self.given.recv()).await;
            let came = came.unwrap_or_else(|_| panic!("only {given:?} in time"));
            let (stream, pages) = came.expect("the handler lives");
            had += pages.len();
            let sequences = pages.iter().map(EventPage::plain_sequence);
            given.entry(name(&stream)).or_default().extend(sequences);
        }
        given
    }

    /// The process ends as it should, and nothing more was handed.
    async fn stop(mut self) {
        let _ = soon(self.hub.stop()).await.mark().await;
        let more = self.given.try_recv().ok();
        assert!(more.is_none(), "handed besides: {more:?}");
    }

    /// A book of `root` to come waits: the first answered says that it does,
    /// the second lets it go on.
    fn waits_on(&self, root: u8) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let ((begun, waits), (open, gate)) = (oneshot::channel(), oneshot::channel());
        self.does(root, Does::Waits(begun, gate));
        (waits, open)
    }

    /// `does`, after what the handler already does with `root`'s books.
    fn does(&self, root: u8, does: Does) {
        let mut next = self.runner.next.lock().unwrap();
        next.entry(root).or_default().push_back(does);
    }
}

/// `stream` as the tests write it: its root, and its edition.
fn name(stream: &Cover) -> String {
    let root = stream.root.as_ref().map_or(0, |root| root.value[0]);
    match &stream.edition {
        Some(edition) => format!("{root} in {edition}"),
        None => root.to_string(),
    }
}

/// What the handler was given, as a test writes it.
fn just<const N: usize>(streams: [(&str, Vec<u64>); N]) -> BTreeMap<String, Vec<u64>> {
    let streams = streams.into_iter();
    streams.map(|(name, had)| (name.to_string(), had)).collect()
}

/// Why it ended.
async fn ended(attachment: Attachment) -> String {
    let ended = soon(attachment).await.expect("no panic");
    ended.expect_err("it ended for a reason").to_string()
}

// ------------------------------------------------------------------- away

/// Why (ruling 77): a handler of an aggregate of thousands of streams comes back
/// and connects. Asking for all it missed would bring its daemon down, so it is
/// sent nothing until a stream is written; then the hub reads what is missing
/// of that stream, from the handler's position, and of no other. The rest wait
/// for an event of their own, or for management's backfill.
#[tokio::test(flavor = "multi_thread")]
async fn what_was_missed_of_a_stream_is_read_at_its_next_event_and_no_other_stream_is() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 2).await;
    assert_eq!(runner.given(2).await, just([("1", vec![0, 1])]));
    runner.stop().await;

    commit(&events, &stream(1), 3).await;
    for root in 2..=9 {
        commit(&events, &stream(root), 2).await;
    }
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 1).await;
    assert_eq!(runner.given(4).await, just([("1", vec![2, 3, 4, 5])]));
    assert_eq!(runner.read(), BTreeSet::from(["1".to_string()]));
    runner.stop().await;
}

/// `own` knows edition `name`: a store takes a position on an edition's stream
/// only once some stream of its own is forked in it (decision 14.107).
async fn knows(own: &MemoryStore, name: &str) {
    let other = in_edition(200, name);
    let other = StreamRef::try_from(&other).expect("a stream");
    contract::fork(own, other).await;
}

/// Why: a stream that began while the runner was away has no position of its,
/// and its next event is not its first. It is handed from the first; an
/// edition's, from its fork, for what is below is main's.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_begun_while_away_is_handed_from_its_first_event_at_its_next() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    knows(&own, "what-if").await;
    commit(&events, &stream(1), 2).await;
    commit(&events, &stream(2), 2).await;
    let forked = in_edition(1, "what-if");
    write(&events, &forked, contract::created_page(2)).await;
    commit(&events, &forked, 1).await;

    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(2), 1).await;
    commit(&events, &forked, 1).await;
    assert_eq!(
        runner.given(5).await,
        just([("2", vec![0, 1, 2]), ("1 in what-if", vec![3, 4])])
    );
    runner.stop().await;
}

/// Why: a purge erases a person, and a handler that keeps rows of its own must
/// be told. One it missed while it was away is still in the stream, and is
/// handed in its place when the stream is next written. (Where nothing is
/// written after it, management's backfill tells it.)
#[tokio::test(flavor = "multi_thread")]
async fn a_purge_while_away_is_told_at_the_streams_next_event() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 2).await;
    runner.given(2).await;
    runner.stop().await;

    commit(&events, &stream(1), 3).await;
    purge(&events, &stream(1)).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 1).await;
    let mut told = Vec::new();
    while told.len() < 2 {
        let (_, pages) = soon(runner.given.recv()).await.expect("told");
        let page = |page: &EventPage| (page.plain_sequence(), tombstone::is(page));
        told.extend(pages.iter().map(page));
    }
    assert_eq!(told, [(5, true), (6, false)]);
    runner.stop().await;
}

async fn purge(store: &MemoryStore, stream: &Cover) {
    let head = head(store, stream).await;
    let stream = StreamRef::try_from(stream).expect("a stream");
    Purge::purge(store, stream, head).await.expect("purged");
}

/// Why (ruling 66): a root the handler could not get past is marked in the
/// handler's own store, whatever feeds it, and a start carries on from the
/// mark. It does with the events in another process, and none of them new.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_root_carries_on_after_a_restart_with_no_new_event() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let died = Process::started(daemon.remote().await, &own);
    died.does(1, Does::Fails);
    let (tries_again, _never) = died.waits_on(1);
    let _attachment = died.attach().await;
    commit(&events, &stream(1), 2).await;
    soon(tries_again).await.expect("it tries again");
    // Its process dies in that attempt.
    let held = stream(1);
    let at = PositionKey {
        handler: RUNNER,
        stream: StreamRef::try_from(&held).expect("a stream"),
    };
    let left = own.position(at).await.expect("read");
    assert_eq!(left.waiting, Some(Waiting::Failed("away".to_string())));

    let mut runner = Process::started(daemon.remote().await, &own);
    runner.hub.take_up().await.expect("the marks are read");
    assert_eq!(runner.given(2).await, just([("1", vec![0, 1])]));
    runner.stop().await;
}

// ------------------------------------------------------------------- live

/// Why: the promise every attachment makes. Events committed while the
/// handler is attached reach it in each stream's order, once, an edition's
/// own under its edition, a stream that begins meanwhile and a purge as they
/// come.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_committed_is_handed_in_order_as_it_comes() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 1).await;
    assert_eq!(runner.given(1).await, just([("1", vec![0])]));
    knows(&own, "what-if").await;
    commit(&events, &stream(1), 20).await;
    commit(&events, &stream(2), 2).await;
    write(
        &events,
        &in_edition(1, "what-if"),
        contract::created_page(21),
    )
    .await;
    commit(&events, &in_edition(1, "what-if"), 2).await;
    assert_eq!(
        runner.given(24).await,
        just([
            ("1", (1..21).collect()),
            ("2", vec![0, 1]),
            ("1 in what-if", vec![22, 23]),
        ])
    );
    purge(&events, &stream(2)).await;
    assert_eq!(runner.given(1).await, just([("2", vec![2])]));
    runner.stop().await;
}

/// Why: a connection made again before the last one is known to be gone is
/// sent each commit besides it. The position drops the repeats.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_sent_twice_is_handed_once() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    let _again = runner.attach().await;
    commit(&events, &stream(1), 4).await;
    assert_eq!(runner.given(4).await, just([("1", vec![0, 1, 2, 3])]));
    runner.stop().await;
}

/// A feed that says when the hub has taken each thing it was told.
struct Heard {
    feed: SubscribeFeed,
    heard: mpsc::UnboundedSender<()>,
}

impl Feed for Heard {
    type Ticket = <SubscribeFeed as Feed>::Ticket;
    type Error = StoreError;

    async fn next(&self) -> Result<Notice<Self::Ticket>, StoreError> {
        let notice = self.feed.next().await?;
        let _ = self.heard.send(());
        Ok(notice)
    }

    async fn answer(&self, ticket: Self::Ticket, answer: Answer) -> Result<(), StoreError> {
        self.feed.answer(ticket, answer).await
    }
}

/// Why (the bus design's B1): one book can take the handler ten minutes. If
/// the hub stopped reading meanwhile, the daemon would drop it as too slow, and
/// it would miss what commits until it is attached again. So it is heard to the last while both of the handler's instances are
/// busy, and there is far more than the connection holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_handler_is_never_dropped_as_too_slow() {
    const ROOTS: u8 = 200;
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let follow = Follow {
        buffer: NonZeroUsize::MIN,
        ..Follow::DEFAULT
    };
    let daemon = Daemon::serve(&events, follow).await;
    let mut runner = Process::started(daemon.remote().await, &own);
    let gates = [runner.waits_on(1), runner.waits_on(2)];
    let (heard, mut told) = mpsc::unbounded_channel();
    let feed = SubscribeFeed::open(&runner.remote, AGGREGATE).await;
    let feed = feed.expect("subscribed");
    let attachment = tokio::spawn(runner.hub.attach(Heard { feed, heard }));
    let large = Any {
        type_url: "type.invalid/contract.v1.Large".to_string(),
        value: vec![7; 16 * 1024].into(),
    };
    for root in 1..=ROOTS {
        let mut page = contract::page(0, 1);
        page.body = Some(event_page::Body::Event(large.clone()));
        write(&events, &stream(root), page).await;
    }
    for _ in 0..ROOTS {
        soon(told.recv()).await.expect("heard while it is busy");
    }
    for (_, gate) in gates {
        gate.send(()).expect("it waits");
    }
    assert_eq!(runner.given(usize::from(ROOTS)).await.len(), 200);
    assert!(!attachment.is_finished(), "never cut");
    runner.stop().await;
}

/// An application's upcaster that makes two events of the first of each
/// stream, telling them apart by their value.
struct Splits;

impl UpcastPages for Splits {
    fn upcast_pages<'a>(
        &'a self,
        _aggregate: &'a str,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventPage>, CodedError>> {
        let answers = pages.iter().flat_map(|page| {
            let sequence = page.plain_sequence();
            let parts: u32 = if sequence == 0 { 2 } else { 1 };
            (0..parts).map(move |sub| {
                let at = Sequence {
                    sequence,
                    sub,
                    sub_count: (parts > 1 && sub == 0).then_some(parts),
                };
                let part = Any {
                    type_url: "type.invalid/contract.v1.Part".to_string(),
                    value: vec![sub as u8].into(),
                };
                (at, part)
            })
        });
        let upcast = splice(&pages, answers.collect::<Vec<_>>()).expect("each page is answered");
        Box::pin(std::future::ready(Ok(upcast)))
    }
}

/// Why (upcasting.md, section 7): a daemon serves its events upcast, and an
/// upcaster may split a stored one. In the handler's own process that never
/// shows; here both parts come at one sequence, and the position passes both,
/// so each has to have been handed, as itself.
#[tokio::test(flavor = "multi_thread")]
async fn each_part_of_an_event_the_daemon_splits_is_handed() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let reads = Served::new(Arc::clone(&events)).with_upcast(Arc::new(Splits));
    let daemon = Daemon::serve_reads(reads, Follow::DEFAULT).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 2).await;
    let mut given = Vec::new();
    while given.len() < 3 {
        let (_, pages) = soon(runner.given.recv()).await.expect("given");
        given.extend(pages.into_iter().map(|page| {
            let at = page.sequence.expect("a sequence");
            let Some(event_page::Body::Event(any)) = page.body else {
                panic!("an event");
            };
            (at.sequence, at.sub, any.value.to_vec())
        }));
    }
    let due = [(0, 0, vec![0]), (0, 1, vec![1]), (1, 0, vec![0])];
    assert_eq!(given, due);
    runner.stop().await;
}

/// Why (ruling 44): what cannot be handed holds up its own stream at most. An
/// event larger than a gRPC client takes by default would end the call, and
/// every call after it, at the same place, with every other stream of the
/// aggregate behind it. An event the store holds is one the client takes.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_event_is_handed_and_stops_no_other_stream() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let mut page = contract::page(0, 1);
    page.body = Some(event_page::Body::Event(Any {
        type_url: "type.invalid/contract.v1.Large".to_string(),
        value: vec![7; 5 << 20].into(),
    }));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let (mut runner, attachment) = Process::attached(&daemon, &own).await;
    write(&events, &stream(1), page).await;
    commit(&events, &stream(2), 1).await;
    assert_eq!(
        runner.given(2).await,
        just([("1", vec![0]), ("2", vec![0])])
    );
    assert!(!attachment.is_finished(), "still attached");
    runner.stop().await;
}

/// An application's upcaster that can make nothing of an event of three bytes.
struct Refuses;

impl UpcastPages for Refuses {
    fn upcast_pages<'a>(
        &'a self,
        _aggregate: &'a str,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventPage>, CodedError>> {
        let refused = pages.iter().any(
            |page| matches!(&page.body, Some(event_page::Body::Event(any)) if any.value.len() == 3),
        );
        let answer = match refused {
            true => Err(CodedError::new(Code::Internal, "no-upcaster", [])),
            false => Ok(pages),
        };
        Box::pin(std::future::ready(answer))
    }
}

/// Why (ruling 81): an event the daemon cannot translate is one stream's
/// trouble. Were the connection dropped for it, every other stream would stop
/// with it, at each attempt. The handler's own read of that stream fails, which
/// holds it and says why; the next stream's event comes on the same connection.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_the_daemon_cannot_translate_holds_its_stream_alone() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let reads = Served::new(Arc::clone(&events)).with_upcast(Arc::new(Refuses));
    let daemon = Daemon::serve_reads(reads, Follow::DEFAULT).await;
    let (mut runner, attachment) = Process::attached(&daemon, &own).await;
    let mut page = contract::page(0, 1);
    page.body = Some(event_page::Body::Event(Any {
        type_url: "type.invalid/contract.v1.Old".to_string(),
        value: vec![7; 3].into(),
    }));
    write(&events, &stream(1), page).await;
    commit(&events, &stream(2), 1).await;
    assert_eq!(runner.given(1).await, just([("2", vec![0])]));
    assert!(!attachment.is_finished(), "still attached");
    let held = StreamKey::try_from(&stream(1)).expect("a stream");
    let turned = soon(runner.hub.tell(&held, 1)).await;
    assert!(matches!(turned, Turned::Held(_)), "{turned:?}");
    runner.stop().await;
}

// ------------------------------------------------------- the connection

/// Why: a daemon is restarted under its runners. The attachment ends, and
/// says so; the hub goes on, and is attached again. What was committed while
/// there was no connection is handed with its stream's next event.
#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_that_restarts_costs_its_runner_no_event_of_a_stream_that_goes_on() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let first = Daemon::serve(&events, Follow::DEFAULT).await;
    let address = Address::of(&first).await;
    let mut runner = Process::started(address.remote(), &own);
    let attachment = runner.attach().await;
    commit(&events, &stream(1), 1).await;
    runner.given(1).await;
    first.die();
    let why = ended(attachment).await;
    assert!(!why.contains("Unauthenticated"), "no refusal: {why}");

    commit(&events, &stream(1), 2).await;
    let second = Daemon::serve(&events, Follow::DEFAULT).await;
    address.now(&second).await;
    let _again = runner.attach().await;
    commit(&events, &stream(1), 1).await;
    assert_eq!(runner.given(3).await, just([("1", vec![1, 2, 3])]));
    runner.stop().await;
}

/// Why: a machine that is gone closes nothing, and an attachment only
/// listens, so it would wait for ever and its handler miss everything. The
/// host's channel asks whether the other end is there, as [`SubscribeFeed`]
/// requires; unanswered, the attachment ends and the host can attach again.
#[tokio::test(flavor = "multi_thread")]
async fn an_attachment_over_a_silent_network_ends_by_the_channels_keepalive() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let network = daemon.network().await;
    let asked = Duration::from_millis(200);
    let endpoint = (network.endpoint())
        .http2_keep_alive_interval(asked)
        .keep_alive_timeout(asked);
    let channel = endpoint.connect().await.expect("connected");
    let mut runner = Process::started(RemoteStore::new(channel), &own);
    let attachment = runner.attach().await;
    commit(&events, &stream(1), 1).await;
    runner.given(1).await;
    network.goes_silent();
    assert!(!ended(attachment).await.is_empty());
    runner.stop().await;
}

/// Why: a session's credential dies with it. Its runner is handed nothing
/// committed after that, its attachment ends saying why, and it cannot attach
/// again.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_runner_is_handed_nothing_more_and_told_why() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    let (mut runner, attachment) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 1).await;
    runner.given(1).await;
    daemon.door.revoke();
    commit(&events, &stream(1), 1).await;
    let why = ended(attachment).await;
    assert!(why.contains("Unauthenticated"), "{why}");
    let refused = SubscribeFeed::open(&runner.remote, AGGREGATE).await;
    let why = refused.err().expect("refused").to_string();
    assert!(why.contains("Unauthenticated"), "{why}");
    runner.stop().await;
}

/// Why: a runner follows its session and no other. The daemon decides that at
/// each commit; a stream of another session is neither sent nor told of.
#[tokio::test(flavor = "multi_thread")]
async fn a_runner_is_handed_the_streams_it_may_read_and_no_other() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    daemon.door.hold_to(2);
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    commit(&events, &stream(1), 1).await;
    commit(&events, &stream(2), 1).await;
    assert_eq!(runner.given(1).await, just([("2", vec![0])]));
    commit(&events, &stream(1), 1).await;
    commit(&events, &stream(2), 1).await;
    commit(&events, &stream(2), 1).await;
    assert_eq!(runner.given(2).await, just([("2", vec![1, 2])]));
    runner.stop().await;
}
