//! A handler of another process, whole: the daemon that owns the events
//! ([`Daemon`]), a real connection, [`SubscribeFeed`], and the hub that feeds
//! a handler of the daemon's own process as well. Only the connection is
//! different, so what is held here is what only it can get wrong: what a
//! handler that was away is sent, what it is sent twice, and how it hears that
//! the connection is gone.
//!
//! The runner is the other process: its handler, and a store of its own for
//! the positions. What the handler is given is told to the test as its step
//! ends, so no test waits for a time.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::event_hub::{
    positions_of, start, Book, Events, Handled, Handler, Hub, Parts, StreamKey,
};
use angzarr_coordinator_grpc::Follow;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    contract, tombstone, Backoff, BoxFuture, CommitSignal, EventStore, Opaque, PositionKey,
    PositionStore, Processed, Purge, StoreError, StreamRef, Waiting, Write,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{event_page, Cover, EventPage, Uuid};
use angzarr_proto::{Any, CodedError};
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
    /// What its next book of a root comes to, if not to its end.
    next: Mutex<BTreeMap<u8, Does>>,
}

/// One book the handler was given: its stream and its events.
type Given = (Cover, Vec<EventPage>);

enum Does {
    /// It waits for the test, then handles the book.
    Waits(oneshot::Receiver<()>),
    Fails,
}

impl Handler for Runner {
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
            let does = self.next.lock().unwrap().remove(&root);
            let pages = book.pages.iter().map(|page| page.encoded(&Opaque));
            let pages: Vec<EventPage> = pages.map(|page| page.expect("encoded")).collect();
            let given = || self.given.send((stream.clone(), pages.clone()));
            match does {
                Some(Does::Fails) => {
                    let _ = given();
                    return Handled::Failed(CodedError::new(Code::Unavailable, "away", []));
                }
                Some(Does::Waits(gate)) => {
                    let _ = gate.await;
                }
                None => {}
            }
            let marks = [book.mark(book.next())];
            let landed = self.own.write(Write::marks(RUNNER, &marks)).await;
            let _ = given();
            match landed {
                Ok(_) => Handled::To { next: book.next() },
                Err(StoreError::PositionMoved { .. }) => Handled::Moved,
                Err(error) => Handled::Failed(self.coded(&error)),
            }
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        CodedError::new(Code::Unavailable, error.code(), [])
    }
}

/// The runner's process: started, fed by nothing yet.
struct Process {
    hub: Hub<Runner>,
    runner: Arc<Runner>,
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
        let quick = Duration::from_millis(1);
        let parts = Parts {
            handler: Arc::clone(&runner),
            positions: positions_of(Arc::clone(own), RUNNER),
            events: Arc::new(Events::new(Arc::new(remote.clone()), Arc::new(Opaque))),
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
            remote,
            given: books,
        }
    }

    /// Started, and attached from the positions it has.
    async fn attached(daemon: &Daemon, own: &Arc<MemoryStore>) -> (Process, Attachment) {
        let process = Process::started(daemon.remote().await, own);
        let attachment = process.attach().await;
        (process, attachment)
    }

    /// A new connection, from the positions the handler has now.
    async fn attach(&self) -> Attachment {
        let positions = self.runner.own.processed(RUNNER).await.expect("read");
        self.attach_from(&positions).await
    }

    async fn attach_from(&self, positions: &[(Cover, u64)]) -> Attachment {
        let feed = SubscribeFeed::open(&self.remote, AGGREGATE, positions).await;
        tokio::spawn(self.hub.attach(feed.expect("subscribed")))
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

    /// The handler's next book of `root` waits until what this answers is
    /// sent to.
    fn waits_on(&self, root: u8) -> oneshot::Sender<()> {
        let (open, gate) = oneshot::channel();
        let mut next = self.runner.next.lock().unwrap();
        next.insert(root, Does::Waits(gate));
        open
    }

    fn fails_on(&self, root: u8) {
        self.runner.next.lock().unwrap().insert(root, Does::Fails);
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

/// Why: a runner is stopped and started all the time, and the daemon goes on
/// without it. What was committed meanwhile is sent as it attaches, with no
/// new event to bring it and nobody to ask; what it had is not sent again.
#[tokio::test(flavor = "multi_thread")]
async fn a_component_away_is_served_from_its_positions_on_attaching() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    commit(&events, &stream(1), 2).await;
    commit(&events, &stream(2), 1).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    assert_eq!(
        runner.given(3).await,
        just([("1", vec![0, 1]), ("2", vec![0])])
    );
    runner.stop().await;

    commit(&events, &stream(1), 3).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    assert_eq!(runner.given(3).await, just([("1", vec![2, 3, 4])]));
    runner.stop().await;
}

/// Why: subscribed "from now" a runner would pass over a stream that began
/// while it was away, and never know. It has no position on it, so it is sent
/// it from the first event; an edition's, from its fork, for what is below
/// is main's.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_begun_while_away_is_handed_from_its_first_event() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    commit(&events, &stream(1), 2).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    runner.given(2).await;
    runner.stop().await;

    commit(&events, &stream(2), 2).await;
    write(
        &events,
        &in_edition(1, "what-if"),
        contract::created_page(2),
    )
    .await;
    commit(&events, &in_edition(1, "what-if"), 1).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    assert_eq!(
        runner.given(3).await,
        just([("2", vec![0, 1]), ("1 in what-if", vec![3])])
    );
    runner.stop().await;
}

/// Why: a purge erases a person, and a handler that keeps rows of its own must
/// be told, wherever it was. The events it had not reached are gone and the
/// stream gets no other: if attaching did not tell it, nothing would. One that
/// never saw the stream is told as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_purge_while_away_is_told() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    commit(&events, &stream(1), 2).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    runner.given(2).await;
    runner.stop().await;

    commit(&events, &stream(1), 3).await;
    commit(&events, &stream(2), 1).await;
    for root in [1, 2] {
        purge(&events, &stream(root)).await;
    }
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    let mut told = BTreeMap::new();
    for _ in 0..2 {
        let (stream, pages) = soon(runner.given.recv()).await.expect("told");
        assert!(pages.iter().all(tombstone::is), "nothing else: {pages:?}");
        let sequences = pages.iter().map(EventPage::plain_sequence);
        told.insert(name(&stream), sequences.collect());
    }
    assert_eq!(told, just([("1", vec![5]), ("2", vec![1])]));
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
    commit(&events, &stream(1), 2).await;
    let runner = Process::started(daemon.remote().await, &own);
    runner.fails_on(1);
    let open = {
        let attachment = runner.attach().await;
        let mut runner = runner;
        runner.given(2).await;
        // Its next attempt never ends: the process dies in it.
        let open = runner.waits_on(1);
        attachment.abort();
        drop(runner);
        open
    };
    drop(open);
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
    commit(&events, &stream(1), 1).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    assert_eq!(runner.given(1).await, just([("1", vec![0])]));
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

/// Why: a connection made again before the last one's events were all handled
/// is sent them twice, for the positions it states are older than what it was
/// sent. The position drops the repeats.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_sent_twice_is_handed_once() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    commit(&events, &stream(1), 3).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    runner.given(3).await;
    let _again = runner.attach_from(&[]).await;
    commit(&events, &stream(1), 1).await;
    assert_eq!(runner.given(1).await, just([("1", vec![3])]));
    runner.stop().await;
}

/// Why (the bus design's B1): one book can take the handler ten minutes. If
/// the hub stopped reading meanwhile, the daemon would drop it as too slow, it
/// would attach again, be sent everything past its positions, and be dropped
/// again. The daemon here waits for no time at all once it holds one book: far
/// more is committed than the connection holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_handler_is_never_dropped_as_too_slow() {
    const ROOTS: u8 = 200;
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let follow = Follow {
        buffer: NonZeroUsize::MIN,
        patience: Duration::from_secs(5),
        ..Follow::DEFAULT
    };
    let daemon = Daemon::serve(&events, follow).await;
    let mut runner = Process::started(daemon.remote().await, &own);
    let gates = [runner.waits_on(1), runner.waits_on(2)];
    let attachment = runner.attach().await;
    let large = Any {
        type_url: "type.invalid/contract.v1.Large".to_string(),
        value: vec![7; 16 * 1024].into(),
    };
    for root in 1..=ROOTS {
        let mut page = contract::page(0, 1);
        page.body = Some(event_page::Body::Event(large.clone()));
        write(&events, &stream(root), page).await;
    }
    // The daemon has let go of the last of them only when a second connection,
    // which it serves alike, has been sent them all.
    drained(&daemon, usize::from(ROOTS)).await;
    assert!(!attachment.is_finished(), "still attached");
    for gate in gates {
        gate.send(()).expect("it waits");
    }
    assert_eq!(runner.given(usize::from(ROOTS)).await.len(), 200);
    assert!(!attachment.is_finished(), "and never cut");
    runner.stop().await;
}

/// A second handler, never busy, handed `count` events.
async fn drained(daemon: &Daemon, count: usize) {
    let (mut other, _) = Process::attached(daemon, &Arc::new(MemoryStore::new())).await;
    other.given(count).await;
    other.stop().await;
}

// ------------------------------------------------------- the connection

/// Why: a daemon is restarted under its runners. The attachment ends, and
/// says so; the hub goes on; a new connection, from the positions of that
/// moment, brings what was committed while there was none.
#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_that_restarts_costs_its_runner_nothing() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let first = Daemon::serve(&events, Follow::DEFAULT).await;
    let address = Address::of(&first).await;
    commit(&events, &stream(1), 1).await;
    let mut runner = Process::started(address.remote(), &own);
    let attachment = runner.attach().await;
    runner.given(1).await;
    first.die();
    assert!(!ended(attachment).await.is_empty());

    commit(&events, &stream(1), 2).await;
    let second = Daemon::serve(&events, Follow::DEFAULT).await;
    address.now(&second).await;
    let _again = runner.attach().await;
    assert_eq!(runner.given(2).await, just([("1", vec![1, 2])]));
    runner.stop().await;
}

/// Why: a session's credential dies with it. Its runner is handed nothing
/// committed after that, its attachment ends saying why, and it cannot attach
/// again.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_runner_is_handed_nothing_more_and_told_why() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    commit(&events, &stream(1), 1).await;
    let (mut runner, attachment) = Process::attached(&daemon, &own).await;
    runner.given(1).await;
    daemon.door.revoke();
    commit(&events, &stream(1), 1).await;
    let why = ended(attachment).await;
    assert!(why.contains("Unauthenticated"), "{why}");
    let refused = SubscribeFeed::open(&runner.remote, AGGREGATE, &[]).await;
    let why = refused.err().expect("refused").to_string();
    assert!(why.contains("Unauthenticated"), "{why}");
    runner.stop().await;
}

/// Why: a runner follows its session and no other. The daemon decides that,
/// for what it sends as the runner attaches and for each commit after; a
/// stream of another session is neither sent nor told of.
#[tokio::test(flavor = "multi_thread")]
async fn a_runner_is_handed_the_streams_it_may_read_and_no_other() {
    let (events, own) = (Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new()));
    let daemon = Daemon::serve(&events, Follow::DEFAULT).await;
    daemon.door.hold_to(2);
    commit(&events, &stream(1), 1).await;
    commit(&events, &stream(2), 1).await;
    let (mut runner, _) = Process::attached(&daemon, &own).await;
    assert_eq!(runner.given(1).await, just([("2", vec![0])]));
    commit(&events, &stream(1), 1).await;
    commit(&events, &stream(2), 1).await;
    commit(&events, &stream(2), 1).await;
    assert_eq!(runner.given(2).await, just([("2", vec![1, 2])]));
    runner.stop().await;
}
