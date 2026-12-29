//! What the feed's and the publisher's tests stand on: the hub, whole, over a
//! real nats-server.
//!
//! - [`World`]: what outlives a process: the server, the store the events and
//!   the handler's own records are in, and all that was seen.
//! - [`Process`]: one run of a hub, which a test can kill.
//! - [`Noted`]: the handler. It keeps what it was handed, and saves its
//!   position as a real step does.
//! - [`Seen`]: everything that happened, and what a test waits on
//!   ([`World::until`]).
//!
//! The feed under test is watched on its way to the hub ([`Watched`]): what it
//! brought, and what it was answered. Every answer done is held, as it is
//! given, to the promise: the position is past the event, in the store.

use angzarr_proto::time::TimeLimit;
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::hash::{BuildHasher as _, Hasher as _, RandomState};
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_bus::event_hub::{
    positions_of, start, Answer, Book, Brought, Events, Feed, Handled, Handler, Hub, Notice, Parts,
    StreamKey, Unreadable,
};
use angzarr_bus::{Backoff, Publish as _, Scope, Time};
use angzarr_bus_nats::{NatsError, NatsTransport, Settings};
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    BoxFuture, DeadLetterStore as _, EventStore, FailedEvent, Follower, Letter, LetterFailure,
    PositionKey, PositionStore, Spawn, StoreError, Timestamp, Why, Write,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{event_page, ComponentKind, Cover, Diagnostic, EventPage, Sequence, Uuid};
use angzarr_proto::{Any, CodedError};
use async_nats::jetstream;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use crate::door::Door;
use crate::server::NatsServer;

/// The handler's name.
pub const HANDLER: &str = "projector-ledger-noted";
/// Its consumer's name on the server, for each of its copies.
pub const CONSUMER: &str = HANDLER;
/// The aggregate of every stream here.
pub const LEDGER: &str = "ledger";
const NOTED: &str = "/test.ledger.Noted";
/// Longer than anything here takes: past it, somebody hangs. It is over the 35
/// seconds the client can take to ask again for messages after a reconnection
/// it did not see.
const HANGS: Duration = Duration::from_secs(90);
/// A hold no test waits out.
pub const HELD: Duration = Duration::from_secs(3600);

/// The store: the events, and the handler's records.
pub type Disk = FaultyStore<MemoryStore>;

/// The stream of `root`.
pub fn ledger(root: u8) -> Cover {
    stream_of(LEDGER, root)
}

/// The stream of `root` of any aggregate.
pub fn stream_of(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

fn root_of(stream: &Cover) -> u8 {
    let root = stream.root.as_ref().expect("a root");
    root.value[0]
}

pub fn page(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: NOTED.to_string(),
            value: sequence.to_be_bytes().to_vec().into(),
        })),
        meta: None,
        serialization: None,
    }
}

/// Whether `page` is a [`NOTED`], whose value is the event's sequence.
fn is_a_note(page: &EventPage) -> bool {
    let Some(event_page::Body::Event(event)) = &page.body else {
        return false;
    };
    event.type_url == NOTED && event.value == page.plain_sequence().to_be_bytes()[..]
}

/// Everything that happened, in order.
#[derive(Clone, Debug, Default)]
pub struct Seen {
    /// The books the handler was given: each its root and its sequences.
    pub books: Vec<(u8, Vec<u64>)>,
    /// Whether each of them may have been given to it before.
    pub again: Vec<bool>,
    /// The deliveries the feed brought: each a root and the head it tells of.
    pub came: Vec<(u8, u64)>,
    /// How many copies came that cannot be read.
    pub unreadable: usize,
    /// What the hub answered.
    pub answers: Vec<(u8, u64, Answer)>,
    /// Those the feed was not told of: the process died first.
    pub withheld: usize,
    /// The deliveries the hub holds now, and the most it ever held.
    pub held: usize,
    pub most: usize,
}

impl Seen {
    pub fn books_of(&self, root: u8) -> Vec<u64> {
        let of = self.books.iter().filter(|(at, _)| *at == root);
        of.flat_map(|(_, book)| book.clone()).collect()
    }

    pub fn came_of(&self, root: u8) -> usize {
        self.came.iter().filter(|(at, _)| *at == root).count()
    }

    /// The heads of `root` answered done, each once, in order.
    pub fn done(&self, root: u8) -> Vec<u64> {
        let done =
            (self.answers.iter()).filter(|(at, _, answer)| (*at, *answer) == (root, Answer::Done));
        let mut heads: Vec<u64> = done.map(|(_, head, _)| *head).collect();
        heads.sort_unstable();
        heads.dedup();
        heads
    }
}

/// See the module.
pub struct World {
    server: Option<NatsServer>,
    door: Door,
    pub client: async_nats::Client,
    /// Whether the client is connected.
    is_up: watch::Receiver<bool>,
    pub transport: NatsTransport,
    pub store: Arc<Disk>,
    pub seen: Arc<watch::Sender<Seen>>,
    /// What the handler does with its next books, root by root.
    script: Arc<Mutex<HashMap<u8, VecDeque<Does>>>>,
    /// The hub's answers go no further.
    withholds: Arc<AtomicBool>,
}

/// What the handler does with its next book of a root, in place of handling it.
enum Does {
    Waits(oneshot::Receiver<()>),
    GivesUp,
}

/// The client, which asks for its server again at once, and whether it is
/// connected.
async fn connected(url: &str) -> (async_nats::Client, watch::Receiver<bool>) {
    let (up, is_up) = watch::channel(true);
    let up = Arc::new(up);
    let options = async_nats::ConnectOptions::new()
        .reconnect_delay_callback(|_| Duration::from_millis(20))
        .event_callback(move |event| {
            let up = Arc::clone(&up);
            async move {
                match event {
                    async_nats::Event::Connected => drop(up.send_replace(true)),
                    async_nats::Event::Disconnected => drop(up.send_replace(false)),
                    _ => {}
                }
            }
        });
    (options.connect(url).await.expect("connected"), is_up)
}

impl World {
    pub async fn new(settings: Settings) -> World {
        // A publish that is not answered fails soon.
        World::answered_within(Duration::from_millis(500), settings).await
    }

    /// The same, a publish waiting `answer` for the server's answer.
    pub async fn answered_within(answer: Duration, settings: Settings) -> World {
        World::on(NatsServer::start(), answer, settings).await
    }

    /// The same, on `server`.
    pub async fn on(server: NatsServer, answer: Duration, settings: Settings) -> World {
        let door = Door::to(&server).await;
        let (client, is_up) = connected(door.url()).await;
        let context = jetstream::context::ContextBuilder::new()
            .timeout(answer)
            .build(client.clone());
        let transport = NatsTransport::with_context(context, settings);
        transport.ensure_stream().await.expect("the stream");
        World {
            server: Some(server),
            door,
            client,
            is_up,
            transport,
            store: Arc::new(FaultyStore::new(MemoryStore::new())),
            seen: Arc::new(watch::channel(Seen::default()).0),
            script: Arc::default(),
            withholds: Arc::default(),
        }
    }

    /// JetStream as an operator reaches it.
    pub fn operator(&self) -> jetstream::Context {
        jetstream::new(self.client.clone())
    }

    /// The server is killed, and the client knows.
    pub async fn server_dies(&mut self) {
        self.door.leads_nowhere();
        self.server.as_mut().expect("a server").stop();
        let down = soon(self.is_up.wait_for(|up| !up)).await.is_ok();
        assert!(down, "the client is there");
    }

    /// The server is started again on what it kept, and the client is back.
    pub async fn server_returns(&mut self) {
        let server = self.server.take().expect("a server").start_again();
        self.door.leads_to(&server);
        self.server = Some(server);
        let up = soon(self.is_up.wait_for(|up| *up)).await.is_ok();
        assert!(up, "the client is there");
    }

    /// `count` more events on the stream of `root`, committed: their
    /// sequences.
    pub async fn commit(&self, root: u8, count: u64) -> std::ops::Range<u64> {
        let store = self.store.inner();
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        let head = EventStore::head(store, stream.at()).await.expect("read");
        let sequences = head.next_sequence..head.next_sequence + count;
        let pages: Vec<EventPage> = (sequences.clone().map(page)).collect();
        self.append(root, &pages).await;
        sequences
    }

    /// `pages`, the next on the stream of `root`, committed.
    pub async fn append(&self, root: u8, pages: &[EventPage]) {
        let stream = StreamKey::try_from(&ledger(root)).expect("a stream");
        let write = Write::append(LEDGER, stream.at(), pages[0].plain_sequence(), pages);
        let written = self.store.inner().write(write).await;
        written.expect("committed");
    }

    /// The events of `root` at `sequences`, put on the server.
    pub async fn publish(&self, root: u8, sequences: std::ops::Range<u64>) {
        let sent = self.try_publish(&ledger(root), sequences).await;
        sent.expect("published");
    }

    /// The events of `stream` at `sequences`, put on the server if it takes
    /// them.
    pub async fn try_publish(
        &self,
        stream: &Cover,
        sequences: std::ops::Range<u64>,
    ) -> Result<(), NatsError> {
        let pages: Vec<EventPage> = sequences.map(page).collect();
        self.transport.publish(stream, &pages).await
    }

    /// `count` more events on the stream of `root`, committed and put on the
    /// server.
    pub async fn write(&self, root: u8, count: u64) {
        let sequences = self.commit(root, count).await;
        self.publish(root, sequences).await;
    }

    /// Where the handler named `handler` stands on the stream of `root`.
    pub async fn position_of(&self, handler: &str, root: u8) -> u64 {
        position(&self.store, handler, &ledger(root)).await
    }

    pub async fn position(&self, root: u8) -> u64 {
        self.position_of(HANDLER, root).await
    }

    /// The handler's letter on the stream of `root`.
    pub async fn letter(&self, root: u8) -> Option<Letter> {
        letter(&self.store, &ledger(root)).await
    }

    /// The handler's next book of `root` waits; sent to, or dropped, it is
    /// handled.
    pub fn waits_on(&self, root: u8) -> oneshot::Sender<()> {
        let (open, gate) = oneshot::channel();
        self.next_on(root, Does::Waits(gate));
        open
    }

    /// The handler gives up the first event of its next book of `root`.
    pub fn fails_on(&self, root: u8) {
        self.next_on(root, Does::GivesUp);
    }

    /// The handler handles its books of `root` from now on, whatever was said before.
    pub fn handles(&self, root: u8) {
        let mut script = self.script.lock().unwrap_or_else(PoisonError::into_inner);
        script.remove(&root);
    }

    fn next_on(&self, root: u8, does: Does) {
        let mut script = self.script.lock().unwrap_or_else(PoisonError::into_inner);
        script.entry(root).or_default().push_back(does);
    }

    /// From now on what the hub answers does not leave the process, or it does
    /// again: a crash falls between a save and its answer.
    pub fn withholds(&self, withholds: bool) {
        self.withholds.store(withholds, Ordering::SeqCst);
    }

    /// Everything seen, once `holds` does of it.
    pub async fn until(&self, holds: impl FnMut(&Seen) -> bool) -> Seen {
        let mut seen = self.seen.subscribe();
        let waited = tokio::time::timeout(HANGS, seen.wait_for(holds)).await;
        match waited {
            Ok(seen) => seen.expect("the world is there").clone(),
            Err(_) => panic!("it never came: {:?}", self.seen.borrow()),
        }
    }

    /// The handler started, held streams tried again after `retry`.
    /// Nothing is attached yet.
    pub async fn start(&self, retry: Duration) -> Process<Noted> {
        let handler = Noted {
            store: Arc::clone(&self.store),
            seen: Arc::clone(&self.seen),
            script: Arc::clone(&self.script),
        };
        // Fed by the server alone.
        self.run(HANDLER, handler, retry).await
    }

    /// The same for any handler.
    pub async fn run<H: Handler>(&self, name: &str, handler: H, retry: Duration) -> Process<H> {
        let parts = Parts {
            handler: Arc::new(handler),
            positions: positions_of(Arc::clone(&self.store), name),
            events: Arc::new(Events::new(Arc::clone(&self.store))),
            instances: NonZeroUsize::new(4).expect("four"),
            retry: Backoff {
                initial: TimeLimit::from(retry).into(),
                multiplier: 1.0,
                max: TimeLimit::from(retry).into(),
                jitter: 0.0,
            },
        };
        let tasks = Arc::new(Tasks::default());
        let hub = start(name, parts, &*tasks, Arc::new(Clock));
        let hub = Arc::new(hub);
        Process { hub, tasks }
    }

    /// The feed of [`CONSUMER`], opened.
    pub async fn feed(&self) -> Watched<angzarr_bus_nats::DurableFeed> {
        let scope = Scope::aggregate(LEDGER);
        let feed = self.transport.feed(CONSUMER, &scope, time()).await;
        Watched {
            feed: feed.expect("opened"),
            store: Arc::clone(&self.store),
            seen: Arc::clone(&self.seen),
            withholds: Arc::clone(&self.withholds),
        }
    }

    /// The handler started with its feed attached: a whole process.
    pub async fn attached(&self, retry: Duration) -> (Process<Noted>, Attached) {
        let process = self.start(retry).await;
        let attached = process.attach(self.feed().await);
        (process, attached)
    }

    /// The consumer as the server has it.
    pub async fn consumer(&self) -> jetstream::consumer::Info {
        let stream = &self.transport.settings().stream;
        let consumer: Result<jetstream::consumer::PullConsumer, _> = (self.operator())
            .get_consumer_from_stream(CONSUMER, stream)
            .await;
        consumer.expect("it is there").cached_info().clone()
    }
}

async fn position(store: &Disk, handler: &str, stream: &Cover) -> u64 {
    let stream = StreamKey::try_from(stream).expect("a stream");
    let key = PositionKey {
        handler,
        stream: stream.at(),
    };
    store.inner().position(key).await.expect("read")
}

async fn letter(store: &Disk, stream: &Cover) -> Option<Letter> {
    let stream = StreamKey::try_from(stream).expect("a stream");
    let letters = store
        .inner()
        .letters(Some(HANDLER), Some(stream.at()), None, 1);
    letters.await.expect("read").pop()
}

/// How an attachment ended, once it has.
pub type Attached = oneshot::Receiver<Result<(), NatsError>>;

/// How it ended.
pub async fn ended(attached: Attached) -> Result<(), NatsError> {
    let ended = tokio::time::timeout(HANGS, attached).await;
    ended.expect("it ends").expect("not dropped")
}

/// One run of a hub. See the module.
pub struct Process<H: Handler> {
    pub hub: Arc<Hub<H>>,
    tasks: Arc<Tasks>,
}

impl<H: Handler> Process<H> {
    /// The hub told of each of `commits` as it lands, as by whoever saved it.
    pub fn told_by(&self, mut commits: Follower) {
        let hub = Arc::downgrade(&self.hub);
        self.tasks.spawn(Box::pin(async move {
            loop {
                let saved = commits.next().await;
                let Some(hub) = hub.upgrade() else {
                    return;
                };
                saved.into_iter().for_each(|one| hub.told(one));
            }
        }));
    }

    /// `feed` attached to the hub.
    pub fn attach<F>(&self, feed: F) -> Attached
    where
        F: Feed<Error = NatsError> + 'static,
    {
        let (told, attached) = oneshot::channel();
        let attachment = self.hub.attach(feed);
        self.tasks.spawn(Box::pin(async move {
            let _ = told.send(attachment.await);
        }));
        attached
    }

    /// The process dies: every task is dropped where it is.
    pub async fn dies(self) {
        let mut tasks = std::mem::take(&mut *self.tasks.lock());
        tasks.shutdown().await;
    }
}

/// A process's tasks.
#[derive(Default)]
struct Tasks(Mutex<JoinSet<()>>);

impl Tasks {
    fn lock(&self) -> std::sync::MutexGuard<'_, JoinSet<()>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Spawn for Tasks {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.lock().spawn(task);
    }
}

/// The host's time.
pub fn time() -> Arc<dyn Time> {
    Arc::new(Clock)
}

struct Clock;

impl Time for Clock {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> Timestamp {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        Timestamp::UNIX_EPOCH + since.expect("a clock past 1970")
    }

    fn steady(&self) -> Duration {
        static STARTED: std::sync::LazyLock<tokio::time::Instant> =
            std::sync::LazyLock::new(tokio::time::Instant::now);
        STARTED.elapsed()
    }

    /// By chance, as a host's: what the copies of a handler do in step they do for ever.
    fn draw(&self) -> f64 {
        let drawn = RandomState::new().build_hasher().finish();
        (drawn >> 11) as f64 / (1_u64 << 53) as f64
    }
}

/// The handler. See the module.
pub struct Noted {
    store: Arc<Disk>,
    seen: Arc<watch::Sender<Seen>>,
    script: Arc<Mutex<HashMap<u8, VecDeque<Does>>>>,
}

impl Noted {
    fn next(&self, root: u8) -> Option<Does> {
        let mut script = self.script.lock().unwrap_or_else(PoisonError::into_inner);
        script.get_mut(&root).and_then(VecDeque::pop_front)
    }

    /// The first event of `book` given up under `code`.
    async fn given_up(&self, book: &Book, code: &str) -> Handled {
        let position = book.pages[0].plain_sequence();
        let failed = LetterFailure {
            at: Default::default(),
            why: Why::Reason(Diagnostic {
                code: code.to_string(),
                ..Diagnostic::default()
            }),
        };
        let failure = FailedEvent {
            stream: book.stream.at(),
            position,
            handler_kind: ComponentKind::Projector,
            event: &page(position),
            tries: NonZeroU32::MIN,
            first: &failed,
            latest: &failed,
            counts: None,
            passes: false,
        };
        let Some(mark) = book.mark(position) else {
            return Handled::Moved;
        };
        let marks = [mark];
        let write = Write {
            failure: Some(failure),
            ..Write::marks(HANDLER, &marks)
        };
        self.landed(write, Handled::Stopped(self::failure(code)))
            .await
    }

    async fn landed(&self, write: Write<'_>, how: Handled) -> Handled {
        match self.store.write(write).await {
            Ok(_) => how,
            Err(StoreError::PositionMoved { .. }) => Handled::Moved,
            Err(error) => Handled::Away(self.coded(&error), 1),
        }
    }
}

impl Handler for Noted {
    type Answer = ();

    fn wants(&self, stream: &Cover) -> bool {
        stream.aggregate == LEDGER
    }

    fn takes_books(&self) -> bool {
        true
    }

    fn paused<'a>(&'a self, _: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled> {
        Box::pin(async move {
            let root = root_of(book.stream.cover());
            let sequences = book.pages.iter().map(EventPage::plain_sequence).collect();
            (self.seen).send_modify(|seen| {
                seen.books.push((root, sequences));
                seen.again.push(book.may_be_again());
            });
            match self.next(root) {
                Some(Does::GivesUp) => return self.given_up(&book, "target-away").await,
                Some(Does::Waits(gate)) => drop(gate.await),
                None => {}
            }
            assert!(book.pages.iter().all(is_a_note), "not as it was written");
            let Some(mark) = book.mark(book.next()) else {
                return Handled::Moved;
            };
            let handled = Handled::To {
                next: book.next(),
                answer: (),
            };
            self.landed(Write::marks(HANDLER, &[mark]), handled).await
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        failure(error.code())
    }
}

/// A failure under `code`.
pub fn failure(code: &str) -> CodedError {
    CodedError::new(Code::Unavailable, code, [])
}

/// A feed, watched. See the module.
pub struct Watched<F> {
    feed: F,
    store: Arc<Disk>,
    seen: Arc<watch::Sender<Seen>>,
    withholds: Arc<AtomicBool>,
}

/// A delivery the hub holds.
pub struct Held<T> {
    /// None once it is answered or dropped.
    ticket: Option<T>,
    stream: Cover,
    head: u64,
    seen: Arc<watch::Sender<Seen>>,
}

impl<T> Drop for Held<T> {
    fn drop(&mut self) {
        self.seen.send_modify(|seen| seen.held -= 1);
    }
}

impl<F: Feed> Feed for Watched<F> {
    type Ticket = Held<F::Ticket>;
    type Error = F::Error;

    /// A copy that cannot be read is counted; one that does not say of which event it
    /// is, is held as root 0's, at head 0.
    async fn next(&self) -> Result<Brought<Self::Ticket>, F::Error> {
        let notice = match self.feed.next().await? {
            Brought::Notice(notice) => notice,
            Brought::Unreadable(Unreadable { event, ticket }) => {
                self.seen.send_modify(|seen| {
                    seen.unreadable += 1;
                    seen.held += 1;
                });
                let named = event.as_ref();
                let named = named.map(|(stream, at)| (stream.cover().clone(), at + 1));
                let (stream, head) = named.unwrap_or_else(|| (ledger(0), 0));
                let ticket = Held {
                    ticket: Some(ticket),
                    stream,
                    head,
                    seen: Arc::clone(&self.seen),
                };
                return Ok(Brought::Unreadable(Unreadable { event, ticket }));
            }
        };
        let stream = notice.stream.cover().clone();
        self.seen.send_modify(|seen| {
            seen.came.push((root_of(&stream), notice.head));
            seen.held += 1;
            seen.most = seen.most.max(seen.held);
        });
        let held = Held {
            ticket: notice.ticket,
            stream,
            head: notice.head,
            seen: Arc::clone(&self.seen),
        };
        Ok(Brought::Notice(Notice {
            stream: notice.stream,
            head: notice.head,
            pages: notice.pages,
            trace: notice.trace,
            ticket: Some(held),
        }))
    }

    async fn answer(&self, mut held: Self::Ticket, answer: Answer) -> Result<(), F::Error> {
        if answer == Answer::Done {
            let position = position(&self.store, HANDLER, &held.stream).await;
            assert!(
                position >= held.head,
                "answered done to {}, with nothing saved: {position}",
                held.head
            );
        }
        if self.withholds.load(Ordering::SeqCst) {
            self.seen.send_modify(|seen| seen.withheld += 1);
            return Ok(());
        }
        if let Some(ticket) = held.ticket.take() {
            self.feed.answer(ticket, answer).await?;
        }
        let answered = (root_of(&held.stream), held.head, answer);
        self.seen.send_modify(|seen| seen.answers.push(answered));
        Ok(())
    }

    async fn leave(&self) -> Result<(), F::Error> {
        self.feed.leave().await
    }

    async fn keep(&self) -> Result<Infallible, F::Error> {
        self.feed.keep().await
    }
}

/// `future`'s output, or the test fails.
pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    let waited = tokio::time::timeout(HANGS, future).await;
    waited.expect("it never came")
}
