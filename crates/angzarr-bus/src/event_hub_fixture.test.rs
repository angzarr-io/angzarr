//! What the hub's tests stand on: a handler whose every step the test
//! scripts, over a store that can be frozen before any write, and a broker
//! that holds the hub to its one promise.
//!
//! - [`Ledger`]: the [`Handler`]. It keeps what it was handed, and saves its
//!   position as a real step does, in a write of its own.
//! - [`Disk`]: the store. It can fail and change between calls
//!   ([`FaultyStore`]), and it keeps the reads made of it.
//! - [`Fuse`]: a crash. Every write of the handler's and the hub's, and every
//!   answer to the broker, burns it; once it is burnt down none of them
//!   happens, nor anything that waits for one: the process died there.
//! - [`Broker`]: a [`Feed`]'s other end. Each message is unanswered until the
//!   hub answers it, and an answer [`Answer::Done`] is checked, as it is
//!   given, against the store: the position is past the event, or the mark
//!   stands.
//! - [`World`]: them together, on a pool the test runs.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    Backoff, BoxFuture, CommitNotify, CommitSignal, DeadLetter, DeadLetterAt, DeadLetterStore,
    EventStore, Follower, LetterId, Mark, Opaque, Park, Position, PositionKey, PositionStore,
    Slice, StoreError, StreamRef, Uuid, Waiting, Write, Written,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{event_page, AngzarrDeadLetter, Cover, EventPage, Sequence};
use angzarr_proto::{Any, CodedError};
use futures_channel::oneshot;

use super::{
    positions_of, start, Answer, Book, Events, Feed, Handled, Handler, Hub, Notice, Parts,
    Positions, StreamKey,
};
use crate::component::fixture::{some, ManualTime, COMPONENT};
use crate::component::local_pool::{locked, LocalPool, Watched};

pub(crate) use crate::component::fixture::ledger;

/// `ready`'s value: every call of the store in memory is over at once.
pub(crate) fn now<T>(ready: impl Future<Output = T>) -> T {
    match pin!(ready).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the store in memory never waits"),
    }
}

/// The ledger of `root`, as the hub names it.
pub(crate) fn key(root: u8) -> StreamKey {
    StreamKey::try_from(&ledger(root)).expect("a stream")
}

/// An event at `sequence`.
pub(crate) fn event(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "type.example/ledger.Noted".to_string(),
            value: sequence.to_be_bytes().to_vec().into(),
        })),
        meta: None,
    }
}

/// A crash that can be put before any write or answer. See the module.
#[derive(Default)]
pub(crate) struct Fuse(Mutex<Burnt>);

#[derive(Default)]
struct Burnt {
    burnt: u32,
    /// How many may burn; none, all.
    length: Option<u32>,
}

impl Fuse {
    /// From now on `length` more happen, and nothing after them.
    pub(crate) fn cut(&self, length: u32) {
        let mut burnt = locked(&self.0);
        burnt.length = Some(burnt.burnt + length);
    }

    /// How many have happened.
    pub(crate) fn burnt(&self) -> u32 {
        locked(&self.0).burnt
    }

    /// The process is started again.
    fn renew(&self) {
        locked(&self.0).length = None;
    }

    /// Whether one more happens.
    fn burns(&self) -> bool {
        let mut burnt = locked(&self.0);
        let burns = burnt.length.is_none_or(|length| burnt.burnt < length);
        burnt.burnt += u32::from(burns);
        burns
    }

    async fn burn(&self) {
        if !self.burns() {
            std::future::pending::<()>().await;
        }
    }
}

/// The store. See the module.
#[derive(Default)]
pub(crate) struct Disk {
    pub(crate) faulty: FaultyStore<MemoryStore>,
    fuse: Arc<Fuse>,
    reads: Mutex<Vec<(Cover, u64)>>,
    lost: Mutex<Option<(Cover, u64)>>,
    split: Mutex<Option<(Cover, u64)>>,
    blind: AtomicU32,
}

impl Disk {
    /// Each read of a stream made so far: which, and from where.
    pub(crate) fn reads(&self) -> Vec<(Cover, u64)> {
        locked(&self.reads).clone()
    }

    /// The event at `sequence` of `stream` is gone, and no purge took it.
    pub(crate) fn lose(&self, stream: &Cover, sequence: u64) {
        *locked(&self.lost) = Some((stream.clone(), sequence));
    }

    /// The event at `sequence` of `stream` is read as two, as an upcaster
    /// before the store splits one (upcasting.md, section 7).
    pub(crate) fn split(&self, stream: &Cover, sequence: u64) {
        *locked(&self.split) = Some((stream.clone(), sequence));
    }

    /// The hub's next `times` reads of a position fail.
    pub(crate) fn hide_positions(&self, times: u32) {
        self.blind.store(times, Ordering::Relaxed);
    }

    /// The store itself, as another process has it.
    pub(crate) fn plain(&self) -> &MemoryStore {
        self.faulty.inner()
    }

    /// `count` more events on the ledger of `root`, in one commit.
    pub(crate) fn commit(&self, root: u8, count: u64) {
        self.commit_to(&ledger(root), count);
    }

    /// `count` more events on `stream`, in one commit.
    pub(crate) fn commit_to(&self, stream: &Cover, count: u64) {
        append_to(self.plain(), stream, count);
    }

    /// The head of the ledger of `root`.
    pub(crate) fn head(&self, root: u8) -> u64 {
        let head = now(EventStore::head(self.plain(), key(root).at()));
        head.expect("read").next_sequence
    }

    /// Where the handler stands on the ledger of `root`.
    pub(crate) fn position(&self, root: u8) -> Position {
        position_in(self.plain(), &ledger(root))
    }

    /// Another copy of the handler, or a person, puts the handler there.
    pub(crate) fn put(&self, root: u8, next: u64, waiting: Option<Waiting>) {
        put_in(self.plain(), &ledger(root), next, waiting);
    }

    /// Every letter about the ledger of `root` deleted.
    pub(crate) fn delete_letters(&self, root: u8) {
        let stream = ledger(root);
        let stream = StreamRef::try_from(&stream).expect("a stream");
        now(self.plain().drain_dead_letters(stream)).expect("deleted");
    }
}

/// Part `sub` of the two `page` is split in.
pub(crate) fn part(page: &EventPage, sub: u32) -> EventPage {
    let mut part = page.clone();
    part.sequence = Some(Sequence {
        sequence: page.plain_sequence(),
        sub,
        sub_count: (sub == 0).then_some(2),
    });
    if let Some(event_page::Body::Event(any)) = &mut part.body {
        any.value = vec![sub as u8].into();
    }
    part
}

/// `count` more events on `stream` of `store`, in one commit.
pub(crate) fn append_to(store: &MemoryStore, stream: &Cover, count: u64) {
    let at = StreamRef::try_from(stream).expect("a stream");
    let head = now(EventStore::head(store, at))
        .expect("read")
        .next_sequence;
    let pages: Vec<EventPage> = (head..head + count).map(event).collect();
    now(store.write(Write::append(at.aggregate, at, head, &pages))).expect("committed");
}

/// Where the handler stands on `stream` in `store`.
pub(crate) fn position_in(store: &MemoryStore, stream: &Cover) -> Position {
    let stream = StreamRef::try_from(stream).expect("a stream");
    let handler = COMPONENT;
    now(store.position(PositionKey { handler, stream })).expect("read")
}

/// The handler put at `next` on `stream`, saying `waiting`.
pub(crate) fn put_in(store: &MemoryStore, stream: &Cover, next: u64, waiting: Option<Waiting>) {
    let marks = [Mark {
        stream: StreamRef::try_from(stream).expect("a stream"),
        expected: position_in(store, stream).next,
        next,
        waiting,
    }];
    now(store.write(Write::marks(COMPONENT, &marks))).expect("written");
}

impl EventStore for Disk {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.fuse.burn().await;
        EventStore::write(&self.faulty, write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        locked(&self.reads).push((stream.to_cover(), from));
        let mut read = EventStore::read(&self.faulty, stream, from, to).await?;
        if let Some((of, sequence)) = &*locked(&self.lost) {
            if *of == stream.to_cover() {
                (read.pages).retain(|page| page.plain_sequence() != *sequence);
            }
        }
        if let Some((of, sequence)) = &*locked(&self.split) {
            let parts = |page: EventPage| match page.plain_sequence() == *sequence {
                true => vec![part(&page, 0), part(&page, 1)],
                false => vec![page],
            };
            if *of == stream.to_cover() {
                read.pages = read.pages.into_iter().flat_map(parts).collect();
            }
        }
        Ok(read)
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.faulty.find_command(stream, command_id).await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        EventStore::covers(&self.faulty, aggregate).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.faulty.probe().await
    }
}

impl PositionStore for Disk {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        let hidden = |times: u32| times.checked_sub(1);
        let order = Ordering::Relaxed;
        if self.blind.fetch_update(order, order, hidden).is_ok() {
            return Err(unreadable());
        }
        self.faulty.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError> {
        self.faulty.waiting(handler).await
    }
}

/// A store that cannot be read for a moment.
pub(crate) fn unreadable() -> StoreError {
    StoreError::transient(angzarr_ports::Cause::new("busy", []))
}

/// What the handler does with its next book of a stream, in place of
/// handling it whole.
pub(crate) enum Does {
    /// It fails under this code.
    Fails(&'static str),
    /// The aggregate of this name fails it, under the code `target-away`.
    FailsAt(&'static str),
    /// It gives up: its letter and the park land, under this code.
    Parks(&'static str),
    Panics,
    /// It handles the events below this one.
    StopsAt(u64),
    /// It says it handled the events below this one, and wrote nothing.
    Claims(u64),
    /// It waits for the test, then handles the book whole.
    Waits(oneshot::Receiver<()>),
    /// It handles the book whole, and waits for the test once its write has
    /// begun.
    WaitsInTheWrite(oneshot::Receiver<()>),
    /// It waits for the test, then fails under this code.
    WaitsAndFails(oneshot::Receiver<()>, &'static str),
}

/// The handler. See the module.
pub(crate) struct Ledger {
    disk: Arc<Disk>,
    books: Mutex<Vec<(Cover, Vec<u64>)>>,
    attempts: Mutex<Vec<u32>>,
    script: Mutex<BTreeMap<Vec<u8>, VecDeque<Does>>>,
    paused: Mutex<BTreeSet<Vec<u8>>>,
    /// Whether it is paused cannot be read.
    pub(crate) pauses_hidden: AtomicBool,
    /// One event a call.
    pub(crate) one_a_call: bool,
}

/// The aggregate the handler does not read.
pub(crate) const UNREAD: &str = "unread";

/// A ledger's root, as the script and the pauses name it.
fn root_of(stream: &Cover) -> Vec<u8> {
    stream
        .root
        .as_ref()
        .map_or(Vec::new(), |root| root.value.to_vec())
}

impl Ledger {
    fn new(disk: Arc<Disk>) -> Ledger {
        Ledger {
            disk,
            books: Mutex::default(),
            attempts: Mutex::default(),
            script: Mutex::default(),
            paused: Mutex::default(),
            pauses_hidden: AtomicBool::new(false),
            one_a_call: false,
        }
    }

    /// Its next book of the ledger of `root`, after those said before, comes
    /// to this.
    pub(crate) fn next_on(&self, root: u8, does: Does) {
        let mut script = locked(&self.script);
        script
            .entry(root_of(&ledger(root)))
            .or_default()
            .push_back(does);
    }

    /// Its next book of the ledger of `root` waits; sent to, or dropped, it
    /// goes on.
    pub(crate) fn waits_on(&self, root: u8) -> oneshot::Sender<()> {
        let (open, gate) = oneshot::channel();
        self.next_on(root, Does::Waits(gate));
        open
    }

    /// It is halted, or suspended, on the ledger of `root`, or no more.
    pub(crate) fn pause(&self, root: u8, paused: bool) {
        let mut streams = locked(&self.paused);
        let root = root_of(&ledger(root));
        match paused {
            true => streams.insert(root),
            false => streams.remove(&root),
        };
    }

    /// The books its business code was given, in order: each its stream and
    /// its sequences.
    pub(crate) fn books(&self) -> Vec<(Cover, Vec<u64>)> {
        locked(&self.books).clone()
    }

    /// Those of the ledger of `root`.
    pub(crate) fn books_of(&self, root: u8) -> Vec<Vec<u64>> {
        let books = self.books().into_iter();
        let of = books.filter(|(stream, _)| *stream == ledger(root));
        of.map(|(_, book)| book).collect()
    }

    /// How many failures in a row each book followed, in order.
    pub(crate) fn attempts(&self) -> Vec<u32> {
        locked(&self.attempts).clone()
    }

    async fn landed(&self, write: Write<'_>, how: Handled<u64>) -> Handled<u64> {
        match self.disk.write(write).await {
            Ok(_) => how,
            Err(StoreError::PositionMoved { .. }) => Handled::Moved,
            Err(error) => Handled::Failed(self.coded(&error)),
        }
    }

    async fn handled(&self, book: &Book, next: u64) -> Handled<u64> {
        let marks = [book.mark(next)];
        self.landed(
            Write::marks(COMPONENT, &marks),
            Handled::To { next, answer: next },
        )
        .await
    }

    async fn parked(&self, book: &Book, code: &str) -> Handled<u64> {
        let marks = [book.parked(code)];
        let letters = [DeadLetter {
            stream: book.stream.cover().clone(),
            at: DeadLetterAt::Sequence(book.pages[0].plain_sequence()),
            letter: AngzarrDeadLetter {
                source_component: COMPONENT.to_string(),
                ..AngzarrDeadLetter::default()
            },
        }];
        let parks = [Park {
            stream: book.stream.at(),
            letter: 0,
        }];
        let write = Write {
            marks: &marks,
            dead_letters: &letters,
            parks: &parks,
            ..Write::by(COMPONENT)
        };
        self.landed(write, Handled::Parked).await
    }
}

/// A failure that may pass, under `code`, quoting what a mark must not keep.
pub(crate) fn failure(code: &str) -> CodedError {
    let quoted = ("quoted".to_string(), "Ada Lovelace".to_string());
    CodedError::new(Code::Unavailable, code, [quoted])
}

impl Handler for Ledger {
    /// The sequence it handled to, as business code would answer something of
    /// the book.
    type Answer = u64;

    fn wants(&self, stream: &Cover) -> bool {
        stream.aggregate != UNREAD
    }

    fn takes_books(&self) -> bool {
        !self.one_a_call
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move {
            if self.pauses_hidden.load(Ordering::Relaxed) {
                return Err(unreadable());
            }
            let halted = locked(&self.paused).contains(&root_of(stream.cover()));
            let letters = self.disk.plain().park_mark(COMPONENT, stream.at()).await?;
            Ok(halted || !letters.is_empty())
        })
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<u64>> {
        Box::pin(async move {
            let stream = book.stream.cover().clone();
            let sequences = book.pages.iter().map(|page| page.plain_sequence());
            locked(&self.books).push((stream.clone(), sequences.collect()));
            let failed = book.hold.as_ref().map_or(0, |hold| hold.failures);
            locked(&self.attempts).push(failed);
            let does = {
                let mut script = locked(&self.script);
                (script.get_mut(&root_of(&stream))).and_then(VecDeque::pop_front)
            };
            match does {
                None => self.handled(&book, book.next()).await,
                Some(Does::StopsAt(next)) => self.handled(&book, next).await,
                Some(Does::Claims(next)) => Handled::To { next, answer: next },
                Some(Does::Fails(code)) => Handled::Failed(failure(code)),
                Some(Does::FailsAt(target)) => Handled::TargetFailed {
                    target: target.to_string(),
                    error: failure("target-away"),
                },
                Some(Does::Parks(code)) => self.parked(&book, code).await,
                Some(Does::Panics) => panic!("the test's own: business code that panics"),
                Some(Does::Waits(gate)) => {
                    let _ = gate.await;
                    self.handled(&book, book.next()).await
                }
                Some(Does::WaitsInTheWrite(gate)) => {
                    let marks = [book.mark(book.next())];
                    let _ = gate.await;
                    let how = Handled::To {
                        next: book.next(),
                        answer: book.next(),
                    };
                    self.landed(Write::marks(COMPONENT, &marks), how).await
                }
                Some(Does::WaitsAndFails(gate, code)) => {
                    let _ = gate.await;
                    Handled::Failed(failure(code))
                }
            }
        })
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        CodedError::new(Code::Unavailable, error.code(), [])
    }
}

/// One message of the broker's, by its number.
struct Message {
    stream: Cover,
    head: u64,
    page: Option<EventPage>,
}

#[derive(Default)]
struct Mail {
    messages: Vec<Message>,
    /// To be sent, in order.
    unsent: VecDeque<usize>,
    /// Sent, or to be sent, and not answered done.
    unanswered: BTreeSet<usize>,
    answers: Vec<(usize, Answer)>,
    waiting: Option<Waker>,
    failing: Option<StoreError>,
}

/// The broker. See the module.
pub(crate) struct Broker {
    disk: Arc<Disk>,
    mail: Mutex<Mail>,
}

impl Broker {
    pub(crate) fn new(disk: &Arc<Disk>) -> Arc<Broker> {
        Arc::new(Broker {
            disk: Arc::clone(disk),
            mail: Mutex::default(),
        })
    }

    /// The event at `sequence` of the ledger of `root` is published: a
    /// message that names it. Its number.
    pub(crate) fn publish(&self, root: u8, sequence: u64) -> usize {
        self.send(&ledger(root), sequence, None)
    }

    /// The same, the message carrying the event.
    pub(crate) fn publish_whole(&self, root: u8, sequence: u64) -> usize {
        self.send(&ledger(root), sequence, Some(event(sequence)))
    }

    pub(crate) fn send(&self, stream: &Cover, sequence: u64, page: Option<EventPage>) -> usize {
        let (number, waiting) = {
            let mut mail = locked(&self.mail);
            let number = mail.messages.len();
            mail.messages.push(Message {
                stream: stream.clone(),
                head: sequence + 1,
                page,
            });
            mail.unsent.push_back(number);
            mail.unanswered.insert(number);
            (number, mail.waiting.take())
        };
        waiting.into_iter().for_each(Waker::wake);
        number
    }

    /// Every message left unanswered is sent again: the ack wait has passed,
    /// or a new connection was made.
    pub(crate) fn send_again(&self) {
        let waiting = {
            let mut mail = locked(&self.mail);
            mail.unsent = mail.unanswered.iter().copied().collect();
            mail.waiting.take()
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// The connection breaks.
    pub(crate) fn fail(&self, error: StoreError) {
        let waiting = {
            let mut mail = locked(&self.mail);
            mail.failing = Some(error);
            mail.waiting.take()
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// How many messages wait to be taken.
    pub(crate) fn untaken(&self) -> usize {
        locked(&self.mail).unsent.len()
    }

    /// The messages not answered done.
    pub(crate) fn unanswered(&self) -> Vec<usize> {
        locked(&self.mail).unanswered.iter().copied().collect()
    }

    /// The answers given, in order.
    pub(crate) fn answers(&self) -> Vec<(usize, Answer)> {
        locked(&self.mail).answers.clone()
    }

    /// A new connection.
    pub(crate) fn connect(self: &Arc<Self>) -> Connection {
        self.send_again();
        Connection(Arc::clone(self))
    }

    /// The one promise: a message answered done is behind the position, or
    /// under the mark, in the store, now.
    fn hold_to(&self, message: &Message) {
        if message.stream.aggregate == UNREAD {
            return;
        }
        let position = position_in(self.disk.plain(), &message.stream);
        assert!(
            position.next >= message.head || position.waiting.is_some(),
            "answered done to {}, with nothing saved: {position:?}",
            message.head
        );
    }
}

/// The hub's end of the broker.
pub(crate) struct Connection(Arc<Broker>);

impl Feed for Connection {
    type Ticket = usize;
    type Error = StoreError;

    async fn next(&self) -> Result<Notice<usize>, StoreError> {
        std::future::poll_fn(|cx| {
            let mut mail = locked(&self.0.mail);
            if let Some(error) = mail.failing.take() {
                return Poll::Ready(Err(error));
            }
            let Some(number) = mail.unsent.pop_front() else {
                mail.waiting = Some(cx.waker().clone());
                return Poll::Pending;
            };
            let message = &mail.messages[number];
            Poll::Ready(Ok(Notice {
                stream: StreamKey::try_from(&message.stream).expect("a stream"),
                head: message.head,
                page: message.page.clone(),
                ticket: Some(number),
            }))
        })
        .await
    }

    async fn answer(&self, number: usize, answer: Answer) -> Result<(), StoreError> {
        self.0.disk.fuse.burn().await;
        let mut mail = locked(&self.0.mail);
        if answer == Answer::Done {
            self.0.hold_to(&mail.messages[number]);
            mail.unanswered.remove(&number);
        }
        mail.answers.push((number, answer));
        Ok(())
    }
}

/// What a watched attachment came to.
pub(crate) type Attached = Watched<Result<(), StoreError>>;

/// The pieces together, in one process at a time. See the module.
pub(crate) struct World {
    pub(crate) pool: LocalPool,
    pub(crate) time: Arc<ManualTime>,
    pub(crate) disk: Arc<Disk>,
    pub(crate) ledger: Arc<Ledger>,
    pub(crate) fuse: Arc<Fuse>,
}

/// The curve the hub is given: a second, then twice as long each time.
pub(crate) const RETRY: Backoff = Backoff {
    initial: Duration::from_secs(1),
    multiplier: 2.0,
    max: Duration::from_secs(60),
    jitter: 0.0,
};

impl World {
    pub(crate) fn new() -> World {
        let disk = Arc::new(Disk::default());
        World {
            pool: LocalPool::new(),
            time: Arc::new(ManualTime::default()),
            ledger: Arc::new(Ledger::new(Arc::clone(&disk))),
            fuse: Arc::clone(&disk.fuse),
            disk,
        }
    }

    /// The handler, one event a call.
    pub(crate) fn one_a_call() -> World {
        let mut world = World::new();
        let ledger = Ledger {
            one_a_call: true,
            ..Ledger::new(Arc::clone(&world.disk))
        };
        world.ledger = Arc::new(ledger);
        world
    }

    /// The hub, told by the store's own commits, on `instances` instances.
    pub(crate) fn start(&self, instances: usize) -> Hub<Ledger> {
        let commits = self.disk.plain().follow();
        self.start_with(instances, commits, &self.disk)
    }

    /// The hub, told by nothing but what is attached to it.
    pub(crate) fn start_fed(&self, instances: usize) -> Hub<Ledger> {
        self.start_with(instances, CommitSignal::new().follow(), &self.disk)
    }

    /// The hub, its handler's records in `positions`.
    pub(crate) fn start_on(&self, positions: Arc<dyn Positions>) -> Hub<Ledger> {
        self.started(1, CommitSignal::new().follow(), &self.disk, positions)
    }

    /// The hub, told by `commits` and reading `events`, which need not be the
    /// store the handler's own records are in.
    pub(crate) fn start_with(
        &self,
        instances: usize,
        commits: Follower,
        events: &Arc<Disk>,
    ) -> Hub<Ledger> {
        let positions = positions_of(Arc::clone(&self.disk), COMPONENT);
        self.started(instances, commits, events, positions)
    }

    fn started(
        &self,
        instances: usize,
        commits: Follower,
        events: &Arc<Disk>,
        positions: Arc<dyn Positions>,
    ) -> Hub<Ledger> {
        let parts = Parts {
            handler: Arc::clone(&self.ledger),
            positions,
            events: Arc::new(Events::new(Arc::clone(events), Arc::new(Opaque))),
            commits,
            instances: some(instances),
            retry: RETRY,
        };
        let time = self.time.clone();
        start(COMPONENT, parts, &*self.pool.spawner(), time)
    }

    /// `hub` attached to `broker` by a new connection, on the pool.
    pub(crate) fn attach(&self, hub: &Hub<Ledger>, broker: &Arc<Broker>) -> Attached {
        self.pool.spawn_watched(hub.attach(broker.connect()))
    }

    pub(crate) fn run(&mut self) {
        self.pool.run_until_stalled();
    }

    /// `span` passes, and what waited for it runs.
    pub(crate) fn pass(&mut self, span: Duration) {
        self.time.pass(span);
        self.run();
    }

    /// `future` run to its end on the pool.
    pub(crate) fn finish<T: Send + 'static>(
        &mut self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> T {
        let done = self.pool.spawn_watched(future);
        self.run();
        done.take().expect("it ends")
    }

    /// The process dies where it is, and is started again: every task gone,
    /// and all it kept in memory; the disk as it was, and what pauses the
    /// handler, which is on a disk too.
    pub(crate) fn crash(&mut self) {
        self.pool = LocalPool::new();
        self.fuse.renew();
        let ledger = Ledger {
            one_a_call: self.ledger.one_a_call,
            paused: Mutex::new(locked(&self.ledger.paused).clone()),
            ..Ledger::new(Arc::clone(&self.disk))
        };
        self.ledger = Arc::new(ledger);
    }
}
