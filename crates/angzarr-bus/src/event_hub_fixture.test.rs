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
//!   given, against the store: the position is past the event.
//! - [`World`]: them together, on a pool the test runs.

use angzarr_proto::time::SignedDuration;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::num::NonZeroU32;
use std::ops::Range;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::trace::TraceContext;
use angzarr_ports::{
    Backoff, BoxFuture, Cause, CommitNotify, DeadLetterStore, EventStore, FailedEvent, Follower,
    Head, Hearer, Letter, LetterFailure, Mark, PositionKey, PositionStore, Slice, Standing,
    StoreError, StreamRef, Touched, Uuid, Why, Write, Written,
};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{event_page, ComponentKind, Cover, Diagnostic, EventPage, Sequence};
use angzarr_proto::{Any, CodedError};
use futures_channel::oneshot;

use super::{
    positions_of, start, Answer, Book, Brought, Events, Feed, Handled, Handler, Hub, Notice, Parts,
    StreamKey, Turned, Unreadable,
};
use crate::component::fixture::{some, ManualTime, COMPONENT};
use crate::component::local_pool::{locked, LocalPool, Watched};
use crate::component::Deadline;

pub(crate) use crate::component::fixture::ledger;

/// `ready`'s value: every call of the store in memory is over at once.
pub(crate) fn now<T>(ready: impl Future<Output = T>) -> T {
    match pin!(ready).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("the store in memory never waits"),
    }
}

/// `hub` told that `root` has events up to `head`, by one who brings none and
/// waits for nothing.
pub(crate) fn tell<H: Handler>(hub: &Hub<H>, root: u8, head: u64) {
    let told = hub.running.notices().tell(Touched::at(ledger(root), head));
    told.expect("it runs");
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
        serialization: None,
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
    reads: Mutex<Vec<(Cover, u64, Option<u64>)>>,
    /// The furthest the handler stood on each stream that a person has put it on.
    stood: Mutex<BTreeMap<Vec<u8>, u64>>,
    lost: Mutex<Option<(Cover, Range<u64>)>>,
    blind: AtomicU32,
    headless: AtomicBool,
    /// As of [`Disk::hang_position`].
    hanging: Mutex<Option<oneshot::Receiver<()>>>,
    panicking: AtomicBool,
    /// The hubs told of what is saved, each until it has stopped.
    telling: Mutex<Vec<Telling>>,
}

/// Tells one hub of what was saved since the last time; whether it still takes that.
type Telling = Box<dyn FnMut() -> bool + Send>;

impl Disk {
    /// Every hub told of what was saved, as whoever saved it does once he has the answer.
    fn tell(&self) {
        locked(&self.telling).retain_mut(|tell| tell());
    }

    /// Each read of a stream's events made so far: which, from where and to
    /// where.
    pub(crate) fn reads(&self) -> Vec<(Cover, u64, Option<u64>)> {
        locked(&self.reads).clone()
    }

    /// The events of the ledger of `root` that were asked of the store: each
    /// read's, from its first up to the last there is.
    pub(crate) fn read_of(&self, root: u8) -> Vec<Vec<u64>> {
        let head = self.head(root);
        let reads = self.reads().into_iter();
        let of = reads.filter(|(stream, ..)| *stream == ledger(root));
        of.map(|(_, from, to)| (from..to.map_or(head, |to| to.min(head))).collect())
            .collect()
    }

    /// The events at `sequences` of `stream` are gone, and no delete took them.
    pub(crate) fn lose(&self, stream: &Cover, sequences: Range<u64>) {
        *locked(&self.lost) = Some((stream.clone(), sequences));
    }

    /// The hub's next `times` reads of a position fail.
    pub(crate) fn hide_positions(&self, times: u32) {
        self.blind.store(times, Ordering::Relaxed);
    }

    /// From here on the store cannot say how far a stream goes.
    pub(crate) fn hide_heads(&self) {
        self.headless.store(true, Ordering::Relaxed);
    }

    /// The hub's next read of a position answers once this is sent to, or dropped.
    pub(crate) fn hang_position(&self) -> oneshot::Sender<()> {
        let (open, gate) = oneshot::channel();
        *locked(&self.hanging) = Some(gate);
        open
    }

    /// The hub's next read of a position panics.
    pub(crate) fn panic_at_a_position(&self) {
        self.panicking.store(true, Ordering::Relaxed);
    }

    /// The store itself, as another process has it.
    pub(crate) fn plain(&self) -> &MemoryStore {
        self.faulty.inner()
    }

    /// `count` more events on the ledger of `root`, in one commit.
    pub(crate) fn commit(&self, root: u8, count: u64) {
        self.commit_to(&ledger(root), count);
    }

    /// `count` more events on the ledger of `root`, in one commit, saved for the handler.
    pub(crate) fn commit_waiting(&self, root: u8, count: u64) {
        let (stream, head) = (key(root), self.head(root));
        let pages: Vec<EventPage> = (head..head + count).map(event).collect();
        let hearers = [Hearer {
            name: COMPONENT,
            aggregate: stream.at().aggregate,
        }];
        let mut write = Write::append(COMPONENT, stream.at(), head, &pages);
        if let Some(events) = &mut write.events {
            events.hearers = &hearers;
        }
        now(self.plain().write(write)).expect("committed");
        self.tell();
    }

    /// `count` more events on the ledger of `root`, in one commit made in `trace`.
    pub(crate) fn commit_in(&self, root: u8, count: u64, trace: &str) {
        let (stream, trace) = (ledger(root), Arc::new(self::trace(trace)));
        let at = StreamRef::try_from(&stream).expect("a stream");
        let head = self.head(root);
        let pages: Vec<EventPage> = (head..head + count).map(event).collect();
        let write = Write {
            trace: Some(&trace),
            ..Write::append(at.aggregate, at, head, &pages)
        };
        now(self.plain().write(write)).expect("committed");
        self.tell();
    }

    /// `count` more events on `stream`, in one commit.
    pub(crate) fn commit_to(&self, stream: &Cover, count: u64) {
        append_to(self.plain(), stream, count);
        self.tell();
    }

    /// One more event of `bytes` on the ledger of `root`.
    pub(crate) fn commit_large(&self, root: u8, bytes: usize) {
        self.commit_large_to(&ledger(root), bytes);
    }

    /// The same on `stream`.
    pub(crate) fn commit_large_to(&self, stream: &Cover, bytes: usize) {
        let mut page = event(head_in(self.plain(), stream));
        if let Some(event_page::Body::Event(any)) = &mut page.body {
            any.value = vec![0; bytes].into();
        }
        append_pages(self.plain(), stream, &[page]);
        self.tell();
    }

    /// The ledger of `root` is deleted: its events go, and its tombstone is
    /// left.
    pub(crate) fn delete(&self, root: u8) {
        let (stream, meta) = (key(root), Default::default());
        let deleted =
            angzarr_ports::Delete::delete(self.plain(), stream.at(), self.head(root), &meta, &[]);
        now(deleted).expect("deleted");
        self.tell();
    }

    /// Whether what the ledger of `root` has at `sequence` is a tombstone.
    pub(crate) fn is_tombstone(&self, root: u8, sequence: u64) -> bool {
        let stream = key(root);
        let read = EventStore::read(self.plain(), stream.at(), sequence, None);
        let pages = now(read).expect("read").pages;
        pages.first().is_some_and(angzarr_ports::tombstone::is)
    }

    /// The head of the ledger of `root`.
    pub(crate) fn head(&self, root: u8) -> u64 {
        head_in(self.plain(), &ledger(root))
    }

    /// Where the handler stands on the ledger of `root`.
    pub(crate) fn position(&self, root: u8) -> u64 {
        position_in(self.plain(), &ledger(root))
    }

    /// Another copy of the handler, or a person, puts the handler there.
    pub(crate) fn put(&self, root: u8, next: u64) {
        {
            let mut stood = locked(&self.stood);
            let stood = stood.entry(root_of(&ledger(root))).or_default();
            *stood = self.position(root).max(*stood);
        }
        put_in(self.plain(), &ledger(root), next);
    }

    /// The furthest the handler has stood on `stream`: a person may put it back,
    /// and what it handled before that was handled.
    fn furthest(&self, stream: &Cover) -> u64 {
        let stood = locked(&self.stood).get(&root_of(stream)).copied();
        position_in(self.plain(), stream).max(stood.unwrap_or_default())
    }

    /// The letter of the handler on the ledger of `root`.
    pub(crate) fn letter(&self, root: u8) -> Option<Letter> {
        letter_in(self.plain(), &ledger(root))
    }
}

/// The letter of the handler on `stream` in `store`.
fn letter_in(store: &MemoryStore, stream: &Cover) -> Option<Letter> {
    let stream = StreamRef::try_from(stream).expect("a stream");
    let letters = now(store.letters(Some(COMPONENT), Some(stream), None, 2)).expect("read");
    assert!(letters.len() < 2, "one for a handler and a stream");
    letters.into_iter().next()
}

/// The head of `stream` in `store`.
fn head_in(store: &MemoryStore, stream: &Cover) -> u64 {
    let stream = StreamRef::try_from(stream).expect("a stream");
    let head = now(EventStore::head(store, stream));
    head.expect("read").next_sequence
}

/// `count` more events on `stream` of `store`, in one commit.
pub(crate) fn append_to(store: &MemoryStore, stream: &Cover, count: u64) {
    let head = head_in(store, stream);
    let pages: Vec<EventPage> = (head..head + count).map(event).collect();
    append_pages(store, stream, &pages);
}

/// The place in a trace that a test calls `name`.
pub(crate) fn trace(name: &str) -> TraceContext {
    TraceContext {
        traceparent: name.to_string(),
        tracestate: String::new(),
    }
}

/// `pages`, the next of `stream` in `store`, in one commit.
fn append_pages(store: &MemoryStore, stream: &Cover, pages: &[EventPage]) {
    let at = StreamRef::try_from(stream).expect("a stream");
    let head = head_in(store, stream);
    now(store.write(Write::append(at.aggregate, at, head, pages))).expect("committed");
}

/// Where the handler stands on `stream` in `store`.
pub(crate) fn position_in(store: &MemoryStore, stream: &Cover) -> u64 {
    let stream = StreamRef::try_from(stream).expect("a stream");
    let handler = COMPONENT;
    now(store.position(PositionKey { handler, stream })).expect("read")
}

/// The handler put at `next` on `stream`.
pub(crate) fn put_in(store: &MemoryStore, stream: &Cover, next: u64) {
    let marks = [Mark {
        stream: StreamRef::try_from(stream).expect("a stream"),
        expected: position_in(store, stream),
        next,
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
        locked(&self.reads).push((stream.to_cover(), from, to));
        let mut read = EventStore::read(&self.faulty, stream, from, to).await?;
        if let Some((of, lost)) = &*locked(&self.lost) {
            if *of == stream.to_cover() {
                (read.pages).retain(|page| !lost.contains(&page.plain_sequence()));
            }
        }
        Ok(read)
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        match self.headless.load(Ordering::Relaxed) {
            true => Err(unreadable()),
            false => EventStore::head(&self.faulty, stream).await,
        }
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

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.faulty.open_streams(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.faulty.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        self.faulty.backlog(hearers).await
    }
}

impl PositionStore for Disk {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        if self.panicking.swap(false, Ordering::Relaxed) {
            panic!("the test's own: a position that panics");
        }
        let gate = locked(&self.hanging).take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        let hidden = |times: u32| times.checked_sub(1);
        let order = Ordering::Relaxed;
        if self.blind.fetch_update(order, order, hidden).is_ok() {
            return Err(unreadable());
        }
        self.faulty.position(key).await
    }

    async fn start(
        &self,
        start: angzarr_ports::Start<'_>,
    ) -> Result<angzarr_ports::Begun, StoreError> {
        self.faulty.start(start).await
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.faulty.note_compensation(key, position).await
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.faulty.standing(key).await
    }
}

/// A store that cannot be read for a moment.
pub(crate) fn unreadable() -> StoreError {
    StoreError::transient(angzarr_ports::Cause::new("busy", []))
}

/// Another copy is at work, for `left` milliseconds yet.
pub(crate) fn elsewhere(left: i64) -> Handled<u64> {
    Handled::Elsewhere(failure("elsewhere"), SignedDuration::from_millis(left))
}

/// What the handler does with its next book of a stream, in place of
/// handling it whole.
pub(crate) enum Does {
    /// What it needs is away, under this code.
    Away(&'static str),
    /// What this event alone needs is away, under this code.
    NeedAway(&'static str),
    /// [`Does::Away`], after so many tries of its own.
    AwayAfter(u32, &'static str),
    /// Another copy is at work, for so many milliseconds yet.
    Elsewhere(i64),
    /// It gives the event up: its letter lands, under this code.
    GivesUp(&'static str),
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
    /// It waits for the test, then gives the event up under this code.
    WaitsAndGivesUp(oneshot::Receiver<()>, &'static str),
    /// It waits for the test, then comes to this.
    WaitsAndFinds(oneshot::Receiver<()>, Handled<u64>),
    /// It gives the event up under this code, and waits for the test once the
    /// write of its letter has begun.
    GivesUpInTheWrite(oneshot::Receiver<()>, &'static str),
}

/// What happened to a stream, as the handler and a test have it, in order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Seen {
    /// The handler is given a book that begins with this event.
    Tries(u64),
    /// The write of the letter begins, the stream's head this.
    Writes(u64),
    /// What the book came to. Without it, the step was cut short.
    Handled(u64),
    Refused,
    Away,
    GaveUp,
    /// A test's own: whatever was told of before is known to the hub.
    Heard,
    /// A person moved the position.
    Moved,
    /// Something told the hub of events; if `any`, of how many it does not
    /// know, or of more than it was told of before.
    Told {
        any: bool,
    },
}

/// The handler. See the module.
pub(crate) struct Ledger {
    disk: Arc<Disk>,
    books: Mutex<Vec<(Cover, Vec<u64>)>>,
    /// Beside each book, whether its first event may have been handed before.
    again: Mutex<Vec<(Cover, bool)>>,
    read: Mutex<Vec<(Cover, bool)>>,
    /// Each event it was given, and the trace it is handled in.
    traces: Mutex<Vec<(u64, Option<String>)>>,
    /// Beside each book, whether its stream had waited.
    waited: Mutex<Vec<(Cover, bool)>>,
    held: Mutex<Vec<(Option<u64>, String, u32)>>,
    skipped: Mutex<Vec<(Cover, u64)>>,
    stands: Mutex<Vec<(Cover, u64, bool)>>,
    seen: Mutex<Vec<(Vec<u8>, Seen)>>,
    script: Mutex<BTreeMap<Vec<u8>, VecDeque<Does>>>,
    paused: Mutex<BTreeSet<Vec<u8>>>,
    /// As of [`Ledger::leaves`].
    behind: Mutex<BTreeSet<(Vec<u8>, u64)>>,
    /// Whether it is paused cannot be read.
    pub(crate) pauses_hidden: AtomicBool,
    /// What it was told is deleted while it was paused, as [`Handler::deleted`] says.
    pub(crate) deleted: Mutex<Vec<u64>>,
    /// What it keeps of a deleted stream cannot be removed.
    pub(crate) removes_nothing: AtomicBool,
    /// One event a call.
    pub(crate) one_a_call: bool,
    /// Nobody has the traces that messages bring.
    pub(crate) untraced: bool,
    /// Nobody tells the other copies of what is saved for it.
    pub(crate) looked_after: bool,
    /// Where it waits on the ledger of this root cannot be read.
    pub(crate) hidden: Mutex<Option<u8>>,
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

/// What `said` holds of the ledger of `root`.
fn said_on(said: &Mutex<Vec<(Cover, bool)>>, root: u8) -> Vec<bool> {
    let said = locked(said);
    let of = said.iter().filter(|(stream, _)| *stream == ledger(root));
    of.map(|(_, said)| *said).collect()
}

impl Ledger {
    fn new(disk: Arc<Disk>) -> Ledger {
        Ledger {
            disk,
            books: Mutex::default(),
            again: Mutex::default(),
            read: Mutex::default(),
            traces: Mutex::default(),
            waited: Mutex::default(),
            held: Mutex::default(),
            skipped: Mutex::default(),
            stands: Mutex::default(),
            seen: Mutex::default(),
            script: Mutex::default(),
            paused: Mutex::default(),
            behind: Mutex::default(),
            pauses_hidden: AtomicBool::new(false),
            deleted: Mutex::default(),
            removes_nothing: AtomicBool::new(false),
            one_a_call: false,
            untraced: false,
            looked_after: false,
            hidden: Mutex::default(),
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

    /// Its very next book of the ledger of `root` comes to this, before those said.
    pub(crate) fn first_on(&self, root: u8, does: Does) {
        let mut script = locked(&self.script);
        script
            .entry(root_of(&ledger(root)))
            .or_default()
            .push_front(does);
    }

    /// Its next book of the ledger of `root` waits; sent to, or dropped, it
    /// goes on.
    pub(crate) fn waits_on(&self, root: u8) -> oneshot::Sender<()> {
        let (open, gate) = oneshot::channel();
        self.next_on(root, Does::Waits(gate));
        open
    }

    /// It handles its books of the ledger of `root` whole from now on, whatever
    /// was said before.
    pub(crate) fn forget(&self, root: u8) {
        locked(&self.script).remove(&root_of(&ledger(root)));
    }

    /// It is suspended on the ledger of `root`, or no more.
    pub(crate) fn pause(&self, root: u8, paused: bool) {
        let mut streams = locked(&self.paused);
        let root = root_of(&ledger(root));
        match paused {
            true => streams.insert(root),
            false => streams.remove(&root),
        };
    }

    /// It went on past the event of the ledger of `root` at `sequence`, which it failed
    /// on; so until it handles that.
    pub(crate) fn leaves(&self, root: u8, sequence: u64) {
        locked(&self.behind).insert((root_of(&ledger(root)), sequence));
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

    /// Of each of those of the ledger of `root`, whether its first event may have
    /// been handed before.
    pub(crate) fn again_on(&self, root: u8) -> Vec<bool> {
        said_on(&self.again, root)
    }

    /// Whether each book of `root`'s was read, as it said.
    pub(crate) fn read_on(&self, root: u8) -> Vec<bool> {
        said_on(&self.read, root)
    }

    /// Of each of those of the ledger of `root`, whether the stream had waited.
    pub(crate) fn waited_on(&self, root: u8) -> Vec<bool> {
        said_on(&self.waited, root)
    }

    /// Each event it was given, in order, and the trace that it is handled in.
    pub(crate) fn traces(&self) -> Vec<(u64, Option<String>)> {
        locked(&self.traces).clone()
    }

    /// Each time it was told that a stream is held, in order: where it stood,
    /// for what, and how many attempts had failed.
    pub(crate) fn held(&self) -> Vec<(Option<u64>, String, u32)> {
        locked(&self.held).clone()
    }

    /// The events of the ledger of `root` that it was told of as brought for nothing.
    pub(crate) fn skipped(&self, root: u8) -> Vec<u64> {
        let skipped = locked(&self.skipped);
        let of = skipped.iter().filter(|(stream, _)| *stream == ledger(root));
        of.map(|(_, sequence)| *sequence).collect()
    }

    /// The last that it was told of where it stands on the ledger of `root`, and whether
    /// an event waits there.
    pub(crate) fn stands(&self, root: u8) -> Option<(u64, bool)> {
        let stands = locked(&self.stands);
        let mut of = stands.iter().filter(|(of, ..)| *of == ledger(root));
        of.next_back().map(|(_, next, waits)| (*next, *waits))
    }

    /// This happened to `stream` now.
    pub(crate) fn sees(&self, stream: &Cover, seen: Seen) {
        locked(&self.seen).push((root_of(stream), seen));
    }

    /// What happened to the ledger of `root`, in order.
    pub(crate) fn seen_of(&self, root: u8) -> Vec<Seen> {
        let root = root_of(&ledger(root));
        let seen = locked(&self.seen);
        let of = seen.iter().filter(|(stream, _)| *stream == root);
        of.map(|(_, seen)| *seen).collect()
    }

    async fn landed(&self, write: Write<'_>, how: Handled<u64>) -> Handled<u64> {
        match self.disk.write(write).await {
            Ok(_) => how,
            Err(StoreError::PositionMoved { .. }) => Handled::Moved,
            Err(error) => Handled::Away(self.coded(&error), 1),
        }
    }

    async fn handled(&self, book: &Book, next: u64) -> Handled<u64> {
        if book.is_behind() {
            let left = (root_of(book.stream.cover()), book.position);
            assert!(locked(&self.behind).remove(&left), "it left {left:?}");
            return Handled::To { next, answer: next };
        }
        let Some(mark) = book.mark(next) else {
            return Handled::Moved;
        };
        let how = Handled::To { next, answer: next };
        self.landed(Write::marks(COMPONENT, &[mark]), how).await
    }

    /// What the test said that its next book of the stream comes to.
    async fn comes_to(&self, book: &Book) -> Handled<u64> {
        let does = {
            let mut script = locked(&self.script);
            (script.get_mut(&root_of(book.stream.cover()))).and_then(VecDeque::pop_front)
        };
        match does {
            None => self.handled(book, book.next()).await,
            Some(Does::StopsAt(next)) => self.handled(book, next).await,
            Some(Does::Claims(next)) => Handled::To { next, answer: next },
            Some(Does::Away(code)) => Handled::Away(failure(code), 1),
            Some(Does::NeedAway(code)) => Handled::NeedAway(failure(code), 1),
            Some(Does::AwayAfter(tries, code)) => Handled::Away(failure(code), tries),
            Some(Does::Elsewhere(left)) => elsewhere(left),
            Some(Does::GivesUp(code)) => self.given_up(book, code, None).await,
            Some(Does::GivesUpInTheWrite(gate, code)) => {
                self.given_up(book, code, Some(gate)).await
            }
            Some(Does::Panics) => panic!("the test's own: business code that panics"),
            Some(Does::Waits(gate)) => {
                let _ = gate.await;
                self.handled(book, book.next()).await
            }
            Some(Does::WaitsInTheWrite(gate)) => {
                let mark = book.mark(book.next());
                let _ = gate.await;
                let Some(mark) = mark else {
                    return Handled::Moved;
                };
                let how = Handled::To {
                    next: book.next(),
                    answer: book.next(),
                };
                self.landed(Write::marks(COMPONENT, &[mark]), how).await
            }
            Some(Does::WaitsAndGivesUp(gate, code)) => {
                let _ = gate.await;
                self.given_up(book, code, None).await
            }
            Some(Does::WaitsAndFinds(gate, found)) => {
                let _ = gate.await;
                found
            }
        }
    }

    /// The book's event given up under `code`, its letter written once `gate`
    /// is open.
    async fn given_up(
        &self,
        book: &Book,
        code: &str,
        gate: Option<oneshot::Receiver<()>>,
    ) -> Handled<u64> {
        let page = &book.pages[0];
        let position = page.plain_sequence();
        let stored = page.clone();
        let failed = LetterFailure {
            at: Default::default(),
            why: Why::from(Diagnostic {
                code: code.to_string(),
                ..Diagnostic::default()
            }),
        };
        let failure = FailedEvent {
            stream: book.stream.at(),
            position,
            handler_kind: ComponentKind::Projector,
            event: &stored,
            tries: NonZeroU32::MIN,
            first: &failed,
            latest: &failed,
            counts: None,
            passes: false,
            behind: false,
        };
        // Below it a delete may have left a gap.
        let Some(mark) = book.mark(position) else {
            return Handled::Moved;
        };
        let marks = [mark];
        let stream = book.stream.cover();
        let head = head_in(self.disk.plain(), stream);
        self.sees(stream, Seen::Writes(head));
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        let write = Write {
            failure: Some(failure),
            ..Write::marks(COMPONENT, &marks)
        };
        self.landed(write, Handled::Stopped(self::failure(code)))
            .await
    }
}

/// The events of `book` run on from the handler's position, but over what a
/// delete took: whatever a test is about, no event is given before one that the
/// handler has not handled.
fn runs_on(book: &Book) {
    let mut next = book.position;
    for page in &book.pages {
        let sequence = page.plain_sequence();
        let follows = sequence == next || (sequence > next && angzarr_ports::tombstone::is(page));
        assert!(follows, "{sequence} given where {next} is next");
        next = sequence + 1;
    }
    assert_eq!(book.next(), next);
}

/// A failure under `code`.
pub(crate) fn failure(code: &str) -> CodedError {
    CodedError::new(Code::Unavailable, code, [])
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

    fn traces(&self) -> bool {
        !self.untraced
    }

    fn paused<'a>(&'a self, stream: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move {
            if self.pauses_hidden.load(Ordering::Relaxed) {
                return Err(unreadable());
            }
            let suspended = locked(&self.paused).contains(&root_of(stream.cover()));
            Ok(suspended)
        })
    }

    fn deleted<'a>(
        &'a self,
        _: &'a StreamKey,
        (_, at): (u64, u64),
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            locked(&self.deleted).push(at);
            match self.removes_nothing.load(Ordering::Relaxed) {
                true => Err(unreadable()),
                false => Ok(()),
            }
        })
    }

    fn left_behind<'a>(
        &'a self,
        stream: &'a StreamKey,
        sequence: u64,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        let left = (root_of(stream.cover()), sequence);
        Box::pin(async move { Ok(locked(&self.behind).contains(&left)) })
    }

    fn handle(&self, book: Book) -> BoxFuture<'_, Handled<u64>> {
        Box::pin(async move {
            runs_on(&book);
            let stream = book.stream.cover().clone();
            let sequences = book.pages.iter().map(|page| page.plain_sequence());
            locked(&self.books).push((stream.clone(), sequences.collect()));
            locked(&self.again).push((stream.clone(), book.may_be_again()));
            locked(&self.read).push((stream.clone(), book.was_read()));
            for sequence in book.pages.iter().map(|page| page.plain_sequence()) {
                let trace = book.trace(sequence).map(|trace| trace.traceparent.clone());
                locked(&self.traces).push((sequence, trace));
            }
            locked(&self.waited).push((stream.clone(), book.has_waited()));
            let first = book.pages[0].plain_sequence();
            self.sees(&stream, Seen::Tries(first));
            let how = self.comes_to(&book).await;
            let seen = match &how {
                Handled::To { next, .. } => Seen::Handled(*next),
                Handled::Moved => Seen::Refused,
                Handled::Away(..) | Handled::NeedAway(..) | Handled::Elsewhere(..) => Seen::Away,
                Handled::Stopped(_) => Seen::GaveUp,
            };
            self.sees(&stream, seen);
            how
        })
    }

    fn is_looked_after(&self) -> bool {
        self.looked_after
    }

    fn waits_at<'a>(
        &'a self,
        stream: &'a StreamKey,
    ) -> BoxFuture<'a, Result<Option<u64>, StoreError>> {
        Box::pin(async move {
            if locked(&self.hidden).is_some_and(|root| *stream.cover() == ledger(root)) {
                let cause = Cause::new("bus-test-damaged-row", []);
                return Err(StoreError::dead_letter_unreadable(
                    stream.cover().clone(),
                    cause,
                ));
            }
            let (handler, stream) = (COMPONENT, stream.at());
            let stands = self.disk.position(PositionKey { handler, stream }).await?;
            Ok(Some(stands))
        })
    }

    fn held(&self, _: &StreamKey, next: Option<u64>, error: &CodedError, failures: u32) {
        locked(&self.held).push((next, error.key.clone(), failures));
    }

    fn stands(&self, stream: &StreamKey, next: u64, waits: bool) {
        locked(&self.stands).push((stream.cover().clone(), next, waits));
    }

    fn skipped(&self, stream: &StreamKey, sequences: &[u64]) {
        let of = |sequence: &u64| (stream.cover().clone(), *sequence);
        locked(&self.skipped).extend(sequences.iter().map(of));
    }

    fn coded(&self, error: &StoreError) -> CodedError {
        CodedError::new(Code::Unavailable, error.code(), [])
    }
}

/// One message of the broker's, by its number.
struct Message {
    /// The event it says it is of; none, it says nothing that can be read.
    of: Option<(Cover, u64)>,
    body: Body,
    /// The trace beside it.
    trace: Option<TraceContext>,
    /// How often it was sent.
    deliveries: u32,
}

enum Body {
    /// It names its event and does not carry it.
    Bare,
    Whole(Box<EventPage>),
    Damaged,
}

impl Message {
    /// It, sent once more as the message `number`.
    fn brought(&mut self, number: usize) -> Brought<usize> {
        self.deliveries += 1;
        let of = self.of.as_ref().map(|(stream, sequence)| {
            let stream = StreamKey::try_from(stream).expect("a stream");
            (stream, *sequence)
        });
        let page = match &self.body {
            Body::Damaged => None,
            Body::Bare => Some(None),
            Body::Whole(page) => Some(Some(EventPage::clone(page))),
        };
        match (of, page) {
            (Some((stream, sequence)), Some(page)) => Brought::Notice(Notice {
                stream,
                head: sequence + 1,
                pages: page.into_iter().collect(),
                trace: self.trace.clone().map(Arc::new),
                redelivered: self.deliveries > 1,
                ticket: Some(number),
            }),
            (event, _) => Brought::Unreadable(Unreadable {
                event,
                ticket: number,
            }),
        }
    }
}

#[derive(Default)]
struct Mail {
    messages: Vec<Message>,
    /// To be sent, in order.
    unsent: VecDeque<usize>,
    /// Sent, or to be sent, and not answered done.
    unanswered: BTreeSet<usize>,
    answers: Vec<(usize, Answer)>,
    /// Of each connection that has nothing to take.
    waiting: Vec<Waker>,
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

    /// The same, what the message carries being damaged.
    pub(crate) fn publish_damaged(&self, root: u8, sequence: u64) -> usize {
        self.put(Some((ledger(root), sequence)), Body::Damaged)
    }

    /// A message of which nothing can be read, its event's name neither.
    pub(crate) fn send_nameless(&self) -> usize {
        self.put(None, Body::Damaged)
    }

    pub(crate) fn send(&self, stream: &Cover, sequence: u64, page: Option<EventPage>) -> usize {
        let body = page.map_or(Body::Bare, |page| Body::Whole(Box::new(page)));
        self.put(Some((stream.clone(), sequence)), body)
    }

    /// [`Broker::publish_whole`], the message sent in `trace`.
    pub(crate) fn publish_in(&self, root: u8, sequence: u64, trace: &str) -> usize {
        let number = self.publish_whole(root, sequence);
        locked(&self.mail).messages[number].trace = Some(self::trace(trace));
        number
    }

    fn put(&self, of: Option<(Cover, u64)>, body: Body) -> usize {
        let (number, waiting) = {
            let mut mail = locked(&self.mail);
            let number = mail.messages.len();
            mail.messages.push(Message {
                of,
                body,
                trace: None,
                deliveries: 0,
            });
            mail.unsent.push_back(number);
            mail.unanswered.insert(number);
            (number, std::mem::take(&mut mail.waiting))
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
            std::mem::take(&mut mail.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// The message `number`, not answered done, is sent again: its delay is over.
    pub(crate) fn bring_again(&self, number: usize) {
        let waiting = {
            let mut mail = locked(&self.mail);
            assert!(mail.unanswered.contains(&number), "it is forgotten");
            mail.unsent.push_back(number);
            std::mem::take(&mut mail.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// The message `number` is sent to a copy that dies before it looks at it.
    pub(crate) fn is_sent(&self, number: usize) {
        let mut mail = locked(&self.mail);
        mail.unsent.retain(|one| *one != number);
        mail.messages[number].deliveries += 1;
    }

    /// The connection breaks.
    pub(crate) fn fail(&self, error: StoreError) {
        let waiting = {
            let mut mail = locked(&self.mail);
            mail.failing = Some(error);
            std::mem::take(&mut mail.waiting)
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

    /// The one promise: a message answered done is behind the position.
    fn hold_to(&self, message: &Message) {
        let (stream, sequence) = message.of.as_ref().expect("done, and of no event");
        let position = self.disk.furthest(stream);
        assert!(
            position > *sequence,
            "answered done to {sequence}, with nothing saved: {position}",
        );
    }
}

/// The hub's end of the broker.
pub(crate) struct Connection(Arc<Broker>);

impl Feed for Connection {
    type Ticket = usize;
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<usize>, StoreError> {
        std::future::poll_fn(|cx| {
            let mut mail = locked(&self.0.mail);
            if let Some(error) = mail.failing.take() {
                return Poll::Ready(Err(error));
            }
            let Some(number) = mail.unsent.pop_front() else {
                mail.waiting.push(cx.waker().clone());
                return Poll::Pending;
            };
            Poll::Ready(Ok(mail.messages[number].brought(number)))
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

/// What a message that waits for a person or for its stream's next event is asked
/// for again after: the curve's longest.
pub(crate) const LATER: Answer = Answer::Again(RETRY.max);

/// The curve the hub is given: a second, then twice as long each time.
pub(crate) const RETRY: Backoff = Backoff {
    initial: SignedDuration::from_secs(1),
    multiplier: 2.0,
    max: SignedDuration::from_secs(60),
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

    /// The handler where nobody traces.
    pub(crate) fn untraced() -> World {
        let mut world = World::new();
        let ledger = Ledger {
            untraced: true,
            ..Ledger::new(Arc::clone(&world.disk))
        };
        world.ledger = Arc::new(ledger);
        world
    }

    /// The handler, whose events nobody tells the other copies of.
    pub(crate) fn looked_after() -> World {
        let mut world = World::new();
        let ledger = Ledger {
            looked_after: true,
            ..Ledger::new(Arc::clone(&world.disk))
        };
        world.ledger = Arc::new(ledger);
        world
    }

    /// Another copy of the handler: a process of its own, over the same disk.
    pub(crate) fn copy(&self) -> World {
        let ledger = Ledger {
            one_a_call: self.ledger.one_a_call,
            ..Ledger::new(Arc::clone(&self.disk))
        };
        World {
            pool: LocalPool::new(),
            time: Arc::clone(&self.time),
            ledger: Arc::new(ledger),
            fuse: Arc::clone(&self.fuse),
            disk: Arc::clone(&self.disk),
        }
    }

    /// The hub, told of whatever is committed to the store, on `instances` instances.
    pub(crate) fn start(&self, instances: usize) -> Hub<Ledger> {
        let commits = self.disk.plain().follow();
        self.start_with(instances, commits, &self.disk)
    }

    /// The hub, told by nothing but what is attached to it.
    pub(crate) fn start_fed(&self, instances: usize) -> Hub<Ledger> {
        self.hub(instances, &self.disk)
    }

    /// The hub, told of what `commits` is, and reading `events`.
    pub(crate) fn start_with(
        &self,
        instances: usize,
        commits: Follower,
        events: &Arc<Disk>,
    ) -> Hub<Ledger> {
        let hub = self.hub(instances, events);
        let (notices, mut commits) = (hub.running.notices(), commits);
        locked(&self.disk.telling).push(Box::new(move || {
            let now = &mut Context::from_waker(Waker::noop());
            while let Poll::Ready(saved) = pin!(commits.next()).poll(now) {
                if saved.into_iter().any(|one| notices.tell(one).is_err()) {
                    return false;
                }
            }
            true
        }));
        hub
    }

    /// The hub, told of nothing, and reading `events`, which need not be the store the
    /// handler's own records are in.
    pub(crate) fn hub(&self, instances: usize, events: &Arc<Disk>) -> Hub<Ledger> {
        let parts = Parts {
            handler: Arc::clone(&self.ledger),
            positions: positions_of(Arc::clone(&self.disk), COMPONENT),
            events: Arc::new(Events::new(Arc::clone(events))),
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
        self.disk.tell();
        self.pool.run_until_stalled();
    }

    /// `span` passes, and what waited for it runs.
    pub(crate) fn pass(&mut self, span: Duration) {
        self.time.pass(span);
        self.run();
    }

    /// The handler called for the events of `root` below `head`: how that ended.
    pub(crate) fn called(&mut self, hub: &Hub<Ledger>, root: u8, head: u64) -> Turned {
        let called = self.finish(hub.call(&key(root), head, Deadline::NONE));
        called.expect("by the handler").turned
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

/// `hub` told of each of `commits` as it lands, as by whoever saved it.
pub(crate) fn told_by<H: Handler>(hub: &Hub<H>, mut commits: Follower) -> BoxFuture<'static, ()> {
    let notices = hub.running.notices();
    Box::pin(async move {
        loop {
            for one in commits.next().await {
                if notices.tell(one).is_err() {
                    return;
                }
            }
        }
    })
}
