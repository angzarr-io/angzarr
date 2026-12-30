//! The ports: one trait set for every backend.
//!
//! Every method returns `impl Future + MaybeSend`: `Send` on every target
//! but `wasm32` ([`crate::send`]). A backend writes each as a plain
//! `async fn`. Stores take `&self`, so one handle is shared (`Arc`) and a
//! store does its own locking.
//!
//! **There is no unit of work** (the owner's ruling: there is
//! no cross-stream unit, and a step-scoped one is "just write").
//! A handling step makes ONE atomic [`EventStore::write`]: optionally one
//! stream's events at an expected length, with the step's positions
//! and the event it failed on, landing together or
//! not at all. No transaction is held open; a race is caught by the expected length ([`StoreError::Conflict`]).
//! A step's dedup lookups ([`EventStore::find_command`]) come before its
//! write; its snapshot, when one is due, is in it ([`Append::snapshot`]).
//!
//! The base ports ([`Store`]) are every backend's. The rest are opt-in, one
//! trait per capability, so a store that lacks one is honest by type.

use std::future::Future;
use std::num::NonZeroU32;
use std::ops::Range;
use std::sync::Arc;

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{
    dead_letter_failure, AngzarrDeadLetter, ComponentKind, Cover, DeadLetterFailure, Diagnostic,
    DiagnosticList, EventBook, EventMeta, EventPage, Snapshot,
};
use angzarr_proto::Any;

use crate::error::StoreError;
use crate::outbox::{Backlog, Hearer, Waiting};
use crate::runtime_store::Suspended;
use crate::send::{MaybeSend, MaybeSync};
use crate::stream::{Head, PositionKey, Slice, StreamRef};
use crate::time::{SignedDuration, Timestamp, WireTime};
use crate::trace::TraceContext;

// =================================================================== write

/// One handling step's write: ONE atomic call, all of it landing or none,
/// holding one component's rows only.
///
/// **Owner-scoped.** A write names its `owner`, the component whose step
/// it is, and every row in it is that component's, keyed by its name: its
/// marks are its own positions, a failure its own dead letter. Another's row
/// is unrepresentable. Reads cross components; writes never do.
///
/// **Conditional marks.** Each [`Mark`] states the position it expects to
/// replace; a stored position that differs refuses the whole write
/// [`StoreError::PositionMoved`], so a stale or duplicate instance of a
/// component never moves a position it did not read.
///
/// **Judged by one rule.** A write wrong in two ways is refused for the
/// same one by every store: [`crate::admission`] says in what order.
#[derive(Clone, Copy, Debug)]
pub struct Write<'a> {
    /// The component whose rows these are: an aggregate's coordinator, a
    /// policy, a reactor, a projector.
    pub owner: &'a str,
    /// The step's events: ONE stream's pages at an expected length. `None`
    /// for a step that writes no stream (an event handler's).
    pub events: Option<Append<'a>>,
    /// The owner's positions the step moves: each on a stream it consumes
    /// (any stream, in any edition), from the mark it read.
    pub marks: &'a [Mark<'a>],
    /// The event the step failed on, its few tries spent: the dead letter of
    /// it, kept ([`Letter`]). It is the opposite of a mark: the owner's
    /// position stays where it is, at that event. A store that keeps no dead
    /// letters (no [`DeadLetterStore`]) lands the rest of the write and drops
    /// it: the writer has it already.
    pub failure: Option<FailedEvent<'a>>,
    /// The events that the owner has though its position does not say so, a run of each
    /// stream: their entries in the outbox go by themselves ([`EventStore`]).
    pub taken: &'a [(StreamRef<'a>, Range<u64>)],
    /// Where what waits for the owner is: from there go the entries that this write is
    /// done with, which are those of its marks, its failure and `taken`.
    pub pending: Pending,
    /// The step's place in a trace, for the followers told of its events
    /// ([`Touched::causes`](crate::Touched::causes)). It is not saved.
    pub trace: Option<&'a Arc<TraceContext>>,
}

/// The table that has what waits for a write's owner ([`Write::pending`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Pending {
    /// Entries for events that are in the logs: a handler's, and what publishes.
    #[default]
    Outbox,
    /// The facts themselves: an ingester's ([`crate::buffer`]).
    Buffer,
}

/// A write's owner failed on the event at `position` of `stream`, where it
/// stands and stays: the event is its dead letter there from now on, or, one
/// being kept already, that dead letter counts these tries and says why it failed
/// latest ([`Letter`]).
///
/// Landed only while the owner stands at `position`, the write's own marks
/// made ([`StoreError::PositionMoved`] otherwise): another copy of it may have
/// handled the event meanwhile, and then nothing is owed. And only while the
/// event is there: a delete that deleted it leaves the position, so a failure
/// that comes after it is refused the same way, at the tombstone's sequence,
/// and brings no byte of the event back.
///
/// One that its owner goes on from ([`FailedEvent::behind`]) lands only while the
/// owner stands past the event, the write's own marks made. A dead letter that held
/// the owner at that event becomes this one, under its id. One whose write moves the
/// owner past nothing is of an event that it went on from before, given again: it counts
/// on the dead letter that is there, and is refused the same way where none is, for
/// somebody threw it out or handled its event.
#[derive(Clone, Copy, Debug)]
pub struct FailedEvent<'a> {
    pub stream: StreamRef<'a>,
    /// The owner's position: the sequence of the event it failed on; of one
    /// [`behind`](FailedEvent::behind), that event's own.
    pub position: u64,
    /// The owner does not wait at the event ([`Letter::behind`]).
    pub behind: bool,
    /// What kind of component the owner is.
    pub handler_kind: ComponentKind,
    /// The event as the store has it, whichever page the cause is about.
    pub event: &'a EventPage,
    /// How often it was tried in this step.
    pub tries: NonZeroU32,
    /// Why the first of these tries failed; kept only by a new dead letter.
    pub first: &'a LetterFailure,
    /// Why the last of them did.
    pub latest: &'a LetterFailure,
    /// The stream counts towards suspending the whole handler
    /// ([`Letter::counts`]), which happens at this many: a store that keeps the
    /// runtime's operational state ([`RuntimeStore`](crate::RuntimeStore))
    /// counts the owner's dead letters that count, this one among them, and at that
    /// number or above puts [`Suspension::of_handler`] in place, since
    /// `latest`, in this same write ([`Written::suspended`]). None: this
    /// failure does not count. A dead letter that counts already goes on counting.
    ///
    /// [`Suspension::of_handler`]: crate::Suspension::of_handler
    pub counts: Option<NonZeroU32>,
    /// Whether the latest failure can pass by itself, as [`Letter::passes`].
    pub passes: bool,
}

/// One stream's pages at the length the writer expects it to have, and its
/// snapshot when one is due.
///
/// With no pages it is judged as any other, so it comes after every write to the
/// stream that the store has in hand, or fails: once it is answered, whether refused as
/// a [`StoreError::Conflict`] or not, a read shows what became of those.
#[derive(Clone, Copy, Debug)]
pub struct Append<'a> {
    pub stream: StreamRef<'a>,
    pub expected: u64,
    pub pages: &'a [EventPage],
    /// The stream's snapshot as its pages leave it: it replaces the one
    /// kept, landing with them or not at all. `None` leaves the one kept as
    /// it is.
    pub snapshot: Option<&'a Snapshot>,
    /// Who hears of events here, of any aggregate: each that has to hear of these pages
    /// has an entry for them in the outbox ([`EventStore`]).
    pub hearers: &'a [Hearer<'a>],
}

/// One of a write's owner's positions moved: on `stream`, from `expected`
/// (the position as the owner read it; 0 when none was written) to `next`.
/// Landed only if the stored position is still `expected`
/// ([`StoreError::PositionMoved`] otherwise). `next` 0 forgets it.
///
/// A mark that moves the position takes the owner's dead letter on the stream
/// with it ([`Letter`]), in the same write: the dead letter is there exactly as
/// long as its event is not handled.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Mark<'a> {
    pub stream: StreamRef<'a>,
    pub expected: u64,
    pub next: u64,
}

impl Mark<'_> {
    /// Whether it moves the position, forward or back.
    pub fn moves(&self) -> bool {
        self.next != self.expected
    }
}

impl<'a> Write<'a> {
    /// A write of `owner`'s that holds nothing yet.
    pub fn by(owner: &'a str) -> Write<'a> {
        Write {
            owner,
            events: None,
            marks: &[],
            failure: None,
            taken: &[],
            pending: Pending::Outbox,
            trace: None,
        }
    }

    /// `owner`'s write of `pages` to `stream` at `expected`, of which nobody has to
    /// hear, and nothing else.
    pub fn append(
        owner: &'a str,
        stream: StreamRef<'a>,
        expected: u64,
        pages: &'a [EventPage],
    ) -> Write<'a> {
        Write {
            events: Some(Append {
                stream,
                expected,
                pages,
                snapshot: None,
                hearers: &[],
            }),
            ..Write::by(owner)
        }
    }

    /// `owner`'s write of its marks alone: an event reader's step (a
    /// policy's or a projector's) that writes nothing else.
    pub fn marks(owner: &'a str, marks: &'a [Mark<'a>]) -> Write<'a> {
        Write {
            marks,
            ..Write::by(owner)
        }
    }
}

/// What a write answers.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Written {
    /// The written stream's new length; `None` when the write named none.
    pub next_sequence: Option<u64>,
    /// Whether its failure suspended the owner ([`FailedEvent::counts`]): said
    /// by the one write that did, and by none that found it suspended.
    pub suspended: bool,
    /// What waits on the written stream for each of [`Append::hearers`] that anything
    /// waits for, the pages of this write included. Empty if the write saved no page.
    pub waiting: Vec<Waiting>,
}

// =================================================================== base

/// Where streams are kept: one append-only log of opaque pages per stream.
///
/// **Opaque.** A store keeps each [`EventPage`] as written and copies what
/// it indexes into columns. It never decodes a business payload, never
/// assigns or rewrites a sequence; upcasting is the reader's.
///
/// **A stream's key is all of it**: aggregate, edition and root. Two keys
/// differing in any part are two streams, each reading its own events, and
/// one with none reads empty.
///
/// A handler's position and its dead letter are its own records and only refer
/// to a stream, which another store may hold: neither is refused for the events
/// this store has.
///
/// **The outbox**: who has yet to have which event (a [transactional outbox]). An entry
/// says that one [`Hearer`] has not had one event yet, and nothing else. What waits is
/// answered by the write that saves an event ([`Written::waiting`]), and read by a start
/// ([`EventStore::open_streams`]), which so finds what a stop or a crash cut off without
/// searching the streams.
///
/// Entries come and go in the writes that make them so ([`crate::outbox`] says which, once
/// for every store): ended between two calls, the program would leave an event that nobody
/// passes on. No hearer's entries depend on another's.
///
/// - [`Write::events`]: one for each page and each of [`Append::hearers`] that has to hear
///   of it.
/// - [`Write::marks`]: the owner's go up to its new position on the stream.
/// - [`Write::failure`]: the owner's for that event goes, and none behind it.
/// - [`Write::taken`]: exactly those go.
/// - [`Delete::delete`]: all of the events that it removes go, whoever they are for, and the
///   tombstone has them as any event has.
/// - [`Import::import`]: those that it is given, and none of its own.
///
/// A store that has no transaction over an event and its entries may write the entries
/// first, as an intent, and look as it reads one whether its event is there.
///
/// [transactional outbox]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#transactional-outbox
pub trait EventStore: MaybeSend + MaybeSync {
    /// Land `write` at once, or none of it. Refused, writing nothing: its
    /// stream not at `expected` ([`StoreError::Conflict`]); pages whose
    /// sequences do not run on from `expected`
    /// ([`StoreError::Discontinuous`]); a mark whose stored position is not
    /// the one it expects, or a failure at another place than the owner's
    /// ([`StoreError::PositionMoved`]); more than the store takes at once
    /// ([`StoreError::TooLarge`]). An empty page
    /// list checks `expected` and writes no event; a snapshot it carries
    /// lands ([`Append::snapshot`]).
    fn write(
        &self,
        write: Write<'_>,
    ) -> impl Future<Output = Result<Written, StoreError>> + MaybeSend;

    /// The pages with `from <= sequence < to` (`to` `None`: to the end), in
    /// sequence order: none of an absent stream, and none past the end. Whether
    /// that is all there is: [`Slice`].
    fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;

    /// The stream's head: by default the whole stream read, which a store that can
    /// answer it for less does not leave so.
    fn head(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        async move { Ok(Head::of(&self.read(stream, 0, None).await?)) }
    }

    /// The pages of `stream` caused by the command `command_id` (or the
    /// fact, whose derived id it is), in sequence order: the dedup lookup,
    /// made before the step's write.
    fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> impl Future<Output = Result<Vec<EventPage>, StoreError>> + MaybeSend;

    /// Every stream of `aggregate` holding at least one page, in [`StreamRef`]'s
    /// order: a deleted one too, which holds its tombstone.
    fn covers(
        &self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend;

    /// What waits on `stream` for `hearer` from `from` on, lowest first, at most `limit`:
    /// the sequences. Fewer than that are the last.
    ///
    /// Required, with no default, as is [`EventStore::open_streams`]: a store that did
    /// not have them would lose at each start what was cut off, and nobody would know.
    fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<u64>, StoreError>> + MaybeSend;

    /// The streams on which something waits for `hearer`, each once and with the
    /// sequence after the last event that does, in [`StreamRef`]'s order: those after
    /// `after` (from the first with none), at most `limit`. What is added or goes between
    /// two pages moves no other stream out of the next one.
    fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend;

    /// What each of `hearers` has yet to do, one answer for each and in their order: how
    /// many entries wait for it and when the oldest of their events was recorded, and how
    /// many dead letters it has and when the one kept longest failed first. All of it is
    /// as the store is at one moment, so that no event is in both, and none that is not
    /// handled in neither.
    ///
    /// What an operator measures (MANAGE-MEASURE-001 and -003), asked as often as that is
    /// collected: it costs a pass over the entries, and reads no event. Required, with no
    /// default: a store that answered nothing would show an operator that all is well.
    fn backlog(
        &self,
        hearers: &[&str],
    ) -> impl Future<Output = Result<Vec<Backlog>, StoreError>> + MaybeSend;

    /// A test write: whether the store's medium takes writes, answered as a
    /// write that lands or fails is (decision 14.200; angzarr-project's
    /// `health.md` section 4). What a runtime whose medium refused a write
    /// asks, on its host's time, to find that it takes them again.
    ///
    /// - It reaches the medium as a write does: a store that would answer
    ///   without asking it (one whose bytes would not change) has answered
    ///   nothing.
    /// - It leaves nothing: what the store holds, and what its followers
    ///   are told, is the same after it, landed or failed.
    /// - It never makes a store that is not there.
    ///
    /// A small write may land where a larger one is refused, so one that
    /// lands says the medium takes a write, not that it takes every write.
    /// A store with no medium to refuse a write (in memory) lands it.
    /// Required, with no default: a store wrapping another that did not
    /// pass it on would report a full disk writable.
    fn probe(&self) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;

    /// [`EventStore::write`], `hook` told while the write holds the store's
    /// write lock ([`crate::LockHeld`]): from the moment it takes the lock
    /// until it commits or rolls back, never while it waits for it
    /// (decision 14.164, the wedge bound). By default the write alone: a
    /// store with no write lock of this process's (in memory, remote) has
    /// nothing to tell. A store with one tells `hook` around each write
    /// that takes it.
    fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn crate::WriteLockHook,
    ) -> impl Future<Output = Result<Written, StoreError>> + MaybeSend {
        let _ = hook;
        self.write(write)
    }

    /// How long a write waits for the store's write lock before it answers
    /// contention (SQLite's busy timeout), when the store has a write lock
    /// a write of this process holds: the unit the wedge bound is a
    /// multiple of (decision 14.164). By default none.
    fn lock_wait(&self) -> Option<crate::SignedDuration> {
        None
    }

    /// What the runtime's readiness names this store by: the store that a
    /// condition of a store holds for (`RuntimeFailure.store`, decision 14.164), so an operator can find
    /// it. An adapter over a file answers its path, an in-memory one a
    /// fixed name; by default [`UNNAMED_STORE`].
    fn name(&self) -> &str {
        UNNAMED_STORE
    }

    /// The store's identity: a UUID
    /// minted when the store was created and minted again by an
    /// [`Import`], so the history under it is told apart from any other
    /// store's, a fresh one's or an import's. An ingester, which keeps its
    /// own position in its feed, is asked under it. By default none: a
    /// store that keeps no identity answers none, and its ingesters are
    /// asked under none.
    fn identity(&self) -> impl Future<Output = Result<Option<Uuid>, StoreError>> + MaybeSend {
        async { Ok(None) }
    }
}

/// What a store that names itself nothing is named ([`EventStore::name`]).
pub const UNNAMED_STORE: &str = "store";

// ============================================================ read-only

/// The read side of [`EventStore`]: what a reader of streams needs, with no
/// `write`. Every [`EventStore`] is one (below), so a store handed to a
/// reader is already one; a handle that can only read implements this alone.
/// Each method means what the [`EventStore`] method of its name does,
/// editions included.
pub trait EventRead: MaybeSend + MaybeSync {
    /// As [`EventStore::read`].
    fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;

    /// As [`EventStore::head`].
    fn head(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        async move { Ok(Head::of(&EventRead::read(self, stream, 0, None).await?)) }
    }

    /// As [`EventStore::covers`]; but one that reads through
    /// `EventQueryService` answers no deleted stream, for its listing names none
    /// (C-1220).
    fn covers(
        &self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend;
}

impl<T: EventStore + ?Sized> EventRead for T {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        EventStore::read(self, stream, from, to).await
    }
    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        EventStore::head(self, stream).await
    }
    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        EventStore::covers(self, aggregate).await
    }
}

/// The newest snapshot per stream: whatever was written last. Whether it
/// may be used is the caller's to judge. Written only in the [`Write`] of
/// the events it is taken after ([`Append::snapshot`]).
pub trait SnapshotStore: MaybeSend + MaybeSync {
    fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Snapshot>, StoreError>> + MaybeSend;
}

/// Where each handler is on each stream: the next sequence it has yet to
/// handle, 0 until written. Positions are written only in a [`Write`] of
/// their handler's, each conditional on the position it replaces ([`Mark`]).
pub trait PositionStore: MaybeSend + MaybeSync {
    fn position(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend;

    /// Begin the reactor's start `start`, durably, or change how long the one it names
    /// ([`Start::started`]) goes on to hold: one atomic call, and no handling step's
    /// [`Write`].
    ///
    /// It answers the start; or [`Begun::Elsewhere`], having changed nothing:
    /// - where the handler no longer stands at [`Start::position`];
    /// - to one who begins, where another holds, whoever began it;
    /// - to one who goes on, where that start is no longer the one there. One whose
    ///   time is up, and that nobody replaced, is still there.
    ///
    /// A [`Mark`] that moves the position takes the start on the stream with it, in
    /// the same write. Nothing else does: neither a dead letter nor a delete. It is no
    /// position: a stream that has only a start reads 0 and is in no handler's record
    /// ([`Processed`]). Nor is it exported, for it is over before a store is moved.
    fn start(
        &self,
        start: Start<'_>,
    ) -> impl Future<Output = Result<Begun, StoreError>> + MaybeSend;

    /// Note, durably, that a compensation may be out for the event at `position`, where
    /// the handler stands: one atomic call, and no handling step's [`Write`]. A handler
    /// notes it before it sends the compensation of a refused command, so that whoever
    /// is given the event again knows to look for it in the event's stream, which another
    /// store may hold ([`PositionStore::standing`]). Noted twice, it is
    /// noted.
    ///
    /// A [`Mark`] that moves the position takes the note on the stream with it, in the
    /// same write. Nothing else does: neither a dead letter nor a delete. It is no
    /// position: a stream that has only a note reads 0 and is in no handler's record
    /// ([`Processed`]). Nor is it exported: a store that is moved has lost it, as one put
    /// back from a backup made before it has.
    ///
    /// # Errors
    ///
    /// [`StoreError::PositionMoved`], nothing noted: the handler no longer stands at
    /// `position`, for another copy of it has handled the event.
    fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;

    /// Where the handler stands ([`PositionStore::position`]), and whether a compensation
    /// may be out for the event there ([`PositionStore::note_compensation`]): one read, so
    /// that both are of one moment. The write that moves the one takes the other, and who
    /// read them apart could find neither the note nor that the handler went on.
    fn standing(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<Standing, StoreError>> + MaybeSend;
}

/// Where a handler stands on a stream ([`PositionStore::standing`]).
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct Standing {
    /// The next sequence that it has to handle, as [`PositionStore::position`] says.
    pub position: u64,
    /// A compensation may be out for the event there.
    pub compensates: bool,
}

/// A reactor's start at the event that it stands at: which of its copies is at work
/// there, before it acts outside angzarr (HANDLER-ACT-002; angzarr-project's
/// `reactors.md` §6). It is asked of the store in one call, [`PositionStore::start`],
/// to begin it, to go on with it, or to end it.
///
/// It holds until its time is up, by the clock of a store that has one of its own (a
/// database server), so that the copies' clocks need not agree; a store in this
/// process has none and goes by [`Start::now`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Start<'a> {
    /// The reactor, and the stream.
    pub key: PositionKey<'a>,
    /// Where the copy read that the reactor stands.
    pub position: u64,
    /// The start that this goes on with; none begins one.
    pub started: Option<Started>,
    /// The time, as the caller has it.
    pub now: Timestamp,
    /// For how long it holds from now on. Of zero, it is over: another may begin.
    pub holds: SignedDuration,
}

/// What a store tells one start on a stream by from every other
/// ([`PositionStore::start`]).
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct Started(pub i64);

/// What a store answers a [`Start`] ([`PositionStore::start`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Begun {
    /// It is the caller's: begun, or gone on with.
    Here(Started),
    /// It is not. Whichever start is there holds for this long yet, by the clock that
    /// says when it is over: none, where none holds.
    Elsewhere(SignedDuration),
}

impl Begun {
    /// The caller's start, if it has one.
    pub fn here(self) -> Option<Started> {
        match self {
            Begun::Here(started) => Some(started),
            Begun::Elsewhere(_) => None,
        }
    }
}

impl Start<'_> {
    /// [`Start::holds`] in nanoseconds: at least none, and at most 50 years, so that
    /// a store can add it to any time.
    pub fn holds_nanos(&self) -> i64 {
        const MOST: i64 = 50 * 365 * 24 * 60 * 60 * 1_000_000_000;
        let nanos = self.holds.as_nanos().clamp(0, i128::from(MOST));
        i64::try_from(nanos).unwrap_or(MOST)
    }
}

/// Every base port at once, and the runtime's operational state
/// ([`RuntimeStore`](crate::RuntimeStore)): what a coordinator's store is. A
/// store without it would have a handler past its limit handed every further
/// event, with nobody told, so it is none:
///
/// ```compile_fail
/// use angzarr_ports::{EventStore, PositionStore, SnapshotStore, Store};
///
/// fn coordinator(_: impl Store) {}
///
/// fn over(store: impl EventStore + SnapshotStore + PositionStore) {
///     coordinator(store)
/// }
/// ```
pub trait Store: EventStore + SnapshotStore + PositionStore {
    /// The operational state it keeps: its own, or for a store over another
    /// that of the one underneath. `runtime_store_contract!` holds a store
    /// that keeps its own to it, and no store over another.
    fn runtime_store(&self) -> &impl crate::RuntimeStore;

    /// Whether other copies of the program may be at work on this store now `[proposed]`: a
    /// shared database's says so. Then each copy looks regularly for what another left that is
    /// gone, and a reactor writes down that it is at work before it acts. By default no, and
    /// neither is done.
    ///
    /// **WARNING: a store that wraps another must pass this on.** Left at the default it turns
    /// all of that off, and nothing says so.
    fn is_shared(&self) -> bool {
        false
    }
}

impl<T: Store + ?Sized> Store for Arc<T> {
    fn runtime_store(&self) -> &impl crate::RuntimeStore {
        (**self).runtime_store()
    }

    fn is_shared(&self) -> bool {
        (**self).is_shared()
    }
}

// ================================================================== delete

/// **Enabled by the `delete` feature, visible in every build.** Without the
/// feature, delete is not enabled: every implementation in angzarr answers
/// [`StoreError::DeleteNotEnabled`] and removes nothing, and the code that
/// deletes history is not compiled in. Build with the `delete` feature to
/// delete, which is for good; what follows is a delete where it is enabled.
///
/// Delete a stream's events, its snapshot, its command ids and the dead
/// letters about it ([`DeadLetterStore`]). ONE tombstone
/// ([`crate::tombstone`]) stays, at the stream's next sequence: sequence
/// numbers never restart, the stream stays listed, and nothing says any more
/// what it held. The stream is over: a coordinator refuses every later command
/// and fact to it. The store itself does not: it takes a write at the head as on
/// any stream, whoever makes one.
///
/// The tombstone is an event as any other to who reads the stream or follows
/// it. The positions on the stream stay ([`Processed`]): they are true still,
/// and the tombstone is the next event of a handler at its position. What a
/// handler made of the events is its own to remove, when it is handed the
/// tombstone.
///
/// A delete of a stream with nothing after its tombstone changes nothing and
/// answers 0. Where a write came after the tombstone, a delete removes that too:
/// a new tombstone is appended, and the one before it is kept.
///
/// **Guarded by the head the caller read** (14.43). A delete is a
/// decision made on a read: the stream is deleted only if it is still at
/// `expected`, its head as [`EventStore::read`] gives it (the same length a
/// [`Write`]'s `expected` is checked against). Otherwise it is refused
/// [`StoreError::Conflict`], `actual` the head it found, and NOTHING is
/// removed: not its events, snapshot, command ids or dead letters. A conflict
/// is retried as a write's is: re-read, decide again.
/// - An absent stream is at 0: a delete at 0 removes whatever it still
///   holds (a snapshot, dead letters) and answers 0; a delete at more is a
///   conflict (a racing delete got there first).
/// - A head is a length and sequences never restart, so no head read before a
///   delete passes the guard after it.
///
/// Answers how many events it removed (a tombstone is no event: a delete of
/// a stream with nothing after its last tombstone answers 0 and changes
/// nothing, a dead letter about that tombstone included). The tombstone carries `meta`, the delete's own, and its command
/// id is found on the stream, as any event's is. The followers told of the tombstone
/// are told of the trace beside this call too ([`taken`](crate::trace::taken)), which is
/// not saved.
///
/// In the outbox ([`EventStore`]) the entries of the events removed go, and the tombstone
/// has one for each of `hearers` that has to hear of it.
pub trait Delete: MaybeSend + MaybeSync {
    fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[Hearer<'_>],
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend;
}

/// A shared handle deletes as the store it holds does.
impl<T: Delete + ?Sized> Delete for Arc<T> {
    fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[Hearer<'_>],
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend {
        (**self).delete(stream, expected, meta, hearers)
    }
}

// ========================================================== one-moment reads

/// Opt-in: read-only units whose reads all see one moment.
pub trait ReadStore: MaybeSend + MaybeSync {
    type Reads<'s>: ReadUnit + 's
    where
        Self: 's;

    fn begin_read(&self) -> impl Future<Output = Result<Self::Reads<'_>, StoreError>> + MaybeSend;
}

/// A read-only unit: the store as it stood when it began. Ends when dropped.
pub trait ReadUnit: MaybeSend {
    fn covers(
        &mut self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend;

    fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;

    /// The stream's head at the unit's moment, as [`EventStore::head`].
    fn head(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        async move { Ok(Head::of(&self.read(stream, 0, None).await?)) }
    }

    /// The stream's own snapshot at the unit's moment, never main's.
    fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Snapshot>, StoreError>> + MaybeSend;
}

// ================================================================== watch

/// What [`Watch::change_token`] answers: equal tokens from one handle mean
/// nothing was committed between. Opaque; compared only for equality.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct ChangeToken([u64; 2]);

impl ChangeToken {
    pub const fn new(parts: [u64; 2]) -> ChangeToken {
        ChangeToken(parts)
    }
}

/// Opt-in: a cheap "anything committed?", through any handle.
pub trait Watch: MaybeSend + MaybeSync {
    fn change_token(&self) -> impl Future<Output = Result<ChangeToken, StoreError>> + MaybeSend;
}

// ============================================================ core's reads

/// Opt-in: a stream as of a time.
pub trait ReadUntilTime: MaybeSend + MaybeSync {
    /// The pages recorded at or before `until` (a prefix: `recorded_at`
    /// never falls along a stream), with the stream's head as read.
    fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: Timestamp,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;
}

/// Opt-in: every stream, or one aggregate's, each with its head, but the
/// deleted ones (C-1220), whose last event is a
/// [`tombstone`](crate::tombstone). REQUIRED
/// of any backend serving `EventQueryService.ListStreams`, which lists every
/// stream across all aggregates, or with its aggregate filter one
/// aggregate's (decision 14.128), each with its head, `StreamHead` (decision
/// 14.166). Not folded into [`EventStore::covers`], which needs an aggregate
/// and answers a deleted stream too: the base contract has no list of
/// aggregates. With no `aggregate` it answers `covers(d)` over
/// every aggregate `d` holding a stream, in aggregate order; with one,
/// `covers(aggregate)`; each cover paired with its stream's head as
/// [`EventStore::head`] answers it (the sequence its next event takes).
/// Answered without reading an event, so a damaged one hides no stream: its cost is per
/// stream, never per event; how is the backend's.
pub trait ListStreams: MaybeSend + MaybeSync {
    fn list_streams(
        &self,
        aggregate: Option<&str>,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend;
}

/// Opt-in: a driver's record of what its handler (a projector, a policy:
/// a saga) has processed, the one capability every driver keeps it
/// through (decision 14.68): every stream the handler has seen, with where
/// it is on each, its [`PositionStore::position`]. The record is the
/// driver's own. A [`Delete`] never touches it: a deleted stream keeps its
/// sequences, so the record stays true and the handler is handed the
/// stream's tombstone next. It answers every stream whose position for `handler` is
/// above 0 (0 is no position: what an unwritten or forgotten one reads
/// as), with that position, in [`ListStreams`]' order: by aggregate, then main
/// first, then by edition and root. A distributed coordinator keeps it
/// durably; a driver may hold one of its own in memory.
pub trait Processed: MaybeSend + MaybeSync {
    fn processed(
        &self,
        handler: &str,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend;
}

// ============================================================ dead letters

/// A kept dead letter's id, given by the store when it first keeps the dead letter
/// and never given to another, one that is gone included. Ids grow in the
/// order dead letters are first kept.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct LetterId(pub u64);

/// Why a try of an event failed, and when.
#[derive(Clone, PartialEq, Debug)]
pub struct LetterFailure {
    pub at: Timestamp,
    pub why: Why,
}

/// The cause of a failure, never text (decision 14.37): exactly one of the
/// two.
#[derive(Clone, PartialEq, Debug)]
pub enum Why {
    /// Each a key and its args, one at least, and each by itself: no place in the list
    /// says anything.
    Reasons(DiagnosticList),
    /// A transport's own why, packed, its key implied by its type.
    Transport(Any),
}

impl Why {
    /// How a store spells which of the two it is.
    pub fn kind(&self) -> &'static str {
        match self {
            Why::Reasons(_) => "reasons",
            Why::Transport(_) => "transport",
        }
    }
}

/// The one reason.
impl From<Diagnostic> for Why {
    fn from(reason: Diagnostic) -> Why {
        Why::Reasons(DiagnosticList {
            items: vec![reason],
        })
    }
}

/// A dead letter: the event a handler failed on and stands at. There is one
/// for a handler and a stream at most, for the handler goes no further there:
/// what fails again is the same event. It goes with the event handled
/// ([`Mark`]), or deleted ([`Delete`]).
///
/// One [`behind`](Letter::behind) its handler holds nothing up: there is one for an
/// event and a handler at most, and it goes only by its id
/// ([`DeadLetterStore::discard`]) or with a delete.
#[derive(Clone, PartialEq, Debug)]
pub struct Letter {
    pub id: LetterId,
    /// The handler's registered name.
    pub handler: String,
    pub handler_kind: ComponentKind,
    pub stream: Cover,
    /// The event as it was written; its sequence is the handler's position, but
    /// of one [`behind`](Letter::behind).
    pub event: EventPage,
    /// The handler has gone on past the event.
    pub behind: bool,
    /// How many tries failed, over every step that did.
    pub failures: u32,
    pub first: LetterFailure,
    pub latest: LetterFailure,
    /// Whether its stream counts towards suspending the whole handler: a
    /// failure of it did ([`FailedEvent::counts`]), whatever its later ones
    /// were, and the handler has not been resumed since.
    pub counts: bool,
    /// Whether the latest failure can pass by itself, so that its event may be
    /// handled when it is given again; false of one that is permanent, and of
    /// one of which nobody said.
    pub passes: bool,
}

impl From<LetterFailure> for DeadLetterFailure {
    fn from(LetterFailure { at, why }: LetterFailure) -> Self {
        let why = match why {
            Why::Reasons(reasons) => dead_letter_failure::Why::Reasons(reasons),
            Why::Transport(transport) => dead_letter_failure::Why::Transport(transport),
        };
        DeadLetterFailure {
            at: Some(WireTime::of(at)),
            why: Some(why),
        }
    }
}

/// The dead letter as the wire has it.
impl From<Letter> for AngzarrDeadLetter {
    fn from(letter: Letter) -> Self {
        // An ingester's holds no event: the line that it stands on is no stream.
        let of_ingester = letter.handler_kind == ComponentKind::Ingester;
        let rejected_fact = of_ingester
            .then(|| crate::buffer::fact_of(&letter.event))
            .flatten();
        let rejected_events = (!of_ingester).then(|| EventBook {
            cover: Some(letter.stream),
            pages: vec![letter.event],
        });
        AngzarrDeadLetter {
            // A store numbers its dead letters from 1, in an int64.
            id: i64::try_from(letter.id.0).unwrap_or(i64::MAX),
            handler: letter.handler,
            handler_kind: letter.handler_kind.into(),
            rejected_events,
            failures: letter.failures,
            first: Some(letter.first.into()),
            latest: Some(letter.latest.into()),
            rejected_fact,
        }
    }
}

/// Opt-in: dead letters kept, durably where the store is. They are written
/// only by a step that failed ([`Write::failure`]), and removed only by what
/// ends them ([`Letter`]) or by their id.
pub trait DeadLetterStore: MaybeSend + MaybeSync {
    /// The dead letters of `handler` (of every one, with none) on `stream` (on
    /// every one, with none), by id, ascending: those after `after` (from the
    /// first with none), at most `limit`.
    fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Letter>, StoreError>> + MaybeSend;

    /// Of the dead letters whose latest failure can pass ([`Letter::passes`]),
    /// the one that failed the longest ago: when that was, and its id. After
    /// `after`, the next one, by when and then by id. None where there is none.
    fn next_passing(
        &self,
        after: Option<(Timestamp, LetterId)>,
    ) -> impl Future<Output = Result<Option<(Timestamp, LetterId)>, StoreError>> + MaybeSend;

    /// Remove the dead letter `id`, whatever it holds up, and nothing else: whether
    /// it was there. Of an ingester's, where it `forgets`, the id of its fact goes with it,
    /// so that the fact may be handed in again: somebody gave it up. One that was recorded
    /// stays known.
    fn discard(
        &self,
        id: LetterId,
        forgets: bool,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend;
}

// ================================================================= export

/// That `ingester` has the fact with the id `fact` since `at` ([`crate::buffer`]): with none of the
/// fact's content.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SeenFact {
    pub ingester: String,
    pub fact: Uuid,
    pub at: Timestamp,
}

/// One row a store keeps, as [`Export`] gives it. Pages, snapshots and
/// dead letters are given as STORED: their encoded bytes, which the store
/// never decodes, so an exporter can tell a row that does not re-encode
/// to its bytes (one carrying a field this build does not know) from one
/// that does.
#[derive(Clone, PartialEq, Debug)]
pub enum ExportRow {
    /// One of a stream's pages: an encoded `EventPage`, with the
    /// sequence the store keeps it at.
    Page {
        stream: Cover,
        sequence: u64,
        stored: Vec<u8>,
    },
    /// The stream's snapshot: an encoded `Snapshot`.
    Snapshot { stream: Cover, stored: Vec<u8> },
    /// A handler's position on the stream, above 0.
    Position {
        stream: Cover,
        handler: String,
        next: u64,
    },
    /// A dead letter, and its event as stored: an encoded `EventPage`.
    DeadLetter {
        letter: Box<Letter>,
        stored: Vec<u8>,
    },
    /// `hearer` has yet to have the stream's event at `sequence`: an entry in the outbox
    /// ([`EventStore`]).
    Outbox {
        stream: Cover,
        hearer: String,
        sequence: u64,
    },
    /// A line of an ingester's ([`crate::buffer`]): the number of its next fact, and where
    /// its feed stands, if it is one's.
    Feed {
        stream: Cover,
        next: u64,
        place: Option<Vec<u8>>,
    },
    /// A fact that waits on the line, and its page as stored: an encoded `EventPage`.
    Fact {
        stream: Cover,
        sequence: u64,
        stored: Vec<u8>,
    },
    /// What an ingester knows of a fact that came in.
    SeenFact(SeenFact),
    /// A suspension in place ([`RuntimeStore`](crate::RuntimeStore)): the
    /// runtime's operational state, which an export carries (decision
    /// 14.165).
    Suspension(Suspended),
}

/// Opt-in: every row the store keeps, at one moment, so a store can be
/// carried to a build of another proto generation (the store
/// export/import plan, D2 (a)). The base ports cannot list it all: no port
/// lists the handlers holding positions, nor the streams a dead letter is
/// about but which hold no event.
///
/// **The order.** One stream at a time, in [`StreamRef`]'s order (by
/// aggregate, then main first, then each edition by name, then root), every
/// stream holding any row: events, a snapshot, a position above 0, a
/// dead letter or a feed's. Within a stream: its pages by
/// sequence, then its snapshot, then the positions on it by handler, then the dead letters on it by handler,
/// then its entries in the outbox by hearer, each one's by sequence, then its feed's row and
/// the facts that wait, by number. Then what the ingesters know, by ingester and id,
/// and the suspensions in
/// place, in their order ([`Suspension`](crate::Suspension)), from a store that keeps them
/// ([`RuntimeStore`](crate::RuntimeStore)). The order across streams
/// is a canonical sort, so two exports of one store are the same; it
/// orders nothing (there is no order across streams: decision 14.35).
pub trait Export: MaybeSend + MaybeSync {
    /// The backend's name, as its package names it (`CARGO_PKG_NAME`):
    /// what an export says it was taken from.
    fn backend(&self) -> &str;

    /// Every row, as one moment of the store: a write that lands while it
    /// reads is wholly in it or wholly out of it.
    fn export(&self) -> impl Future<Output = Result<Vec<ExportRow>, StoreError>> + MaybeSend;
}

// ================================================================= import

/// One row an import lands: a typed row of the current proto generation,
/// which the store encodes and stamps as its own build writes any row.
#[derive(Clone, PartialEq, Debug)]
pub enum ImportRow {
    /// One of a stream's pages, landing at its own sequence with its
    /// own meta, never restamped.
    Page { stream: Cover, page: Box<EventPage> },
    /// The stream's snapshot.
    Snapshot { stream: Cover, snapshot: Snapshot },
    /// A handler's position on the stream: no owner and no [`Mark`], as it
    /// was; a later write moves it from there. At 0 is none.
    Position {
        stream: Cover,
        handler: String,
        next: u64,
    },
    /// A dead letter, under its own id: a dead letter kept after the import is
    /// given an id above every imported one.
    DeadLetter(Box<Letter>),
    /// An entry in the outbox: `hearer` has yet to have the stream's event at `sequence`.
    Outbox {
        stream: Cover,
        hearer: String,
        sequence: u64,
    },
    /// A line of an ingester's, as [`ExportRow::Feed`].
    Feed {
        stream: Cover,
        next: u64,
        place: Option<Vec<u8>>,
    },
    /// A fact that waits on the line, at its own number.
    Fact { stream: Cover, page: Box<EventPage> },
    /// What an ingester knows of a fact that came in, and since when.
    SeenFact(SeenFact),
    /// A suspension, put in place as it was.
    Suspension(Suspended),
}

/// What an import landed: how many streams held any row, and how many rows
/// of each kind.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Imported {
    pub streams: u64,
    pub pages: u64,
    pub snapshots: u64,
    pub positions: u64,
    pub dead_letters: u64,
    pub outbox: u64,
    pub feeds: u64,
    pub facts: u64,
    pub seen_facts: u64,
    pub suspensions: u64,
}

/// Opt-in: an exported store's rows landed into an EMPTY store, at once:
/// the one write that is no handling step's, the offline crossing of a
/// proto generation (decision 14.130, ruling A17; B1's sanctioned bulk
/// move), never a repair path.
///
/// - **Empty target only.** A store holding any event, snapshot, position,
///   dead letter, feed, seen fact or suspension is refused
///   [`StoreError::ImportTargetNotEmpty`], and nothing is written.
/// - **Atomic.** All of it lands, or none: after any refusal the store is
///   still empty. Watchers see one commit, and each stream once.
/// - **Nothing dropped.** A store that keeps no operational state
///   ([`RuntimeStore`](crate::RuntimeStore)) refuses a suspension, and with it the
///   import: dropped, the handler it holds would run after the move.
/// - **As given.** Each page lands at its own sequence with its own meta;
///   nothing is restamped and no expected length is checked.
/// - **The store's shape, judged whole** ([`crate::import::plan`]): every
///   stream as stores keep it (dense from its start or its latest
///   tombstone, holes below that tombstone as deletes leave them), whatever
///   order its rows come in. A second row of
///   one snapshot, position, dead letter, entry in the outbox, feed or fact is a bad
///   file, refused
///   [`StoreError::ImportDuplicateRow`], as is a second dead letter of one id
///   or a second of one suspension; a snapshot at or past its stream's head,
///   [`StoreError::ImportSnapshotPastHead`]; an event after its stream's end, or
///   a snapshot that covers the end, [`StoreError::ImportPastEnd`]; an entry in the
///   outbox for an event that is not among the rows, [`StoreError::ImportEventMissing`].
pub trait Import: MaybeSend + MaybeSync {
    fn import(
        &self,
        rows: &[ImportRow],
    ) -> impl Future<Output = Result<Imported, StoreError>> + MaybeSend;
}

// ========================================== shared handles: Arc<T> (base)

impl<T: EventStore + ?Sized> EventStore for Arc<T> {
    fn write(
        &self,
        write: Write<'_>,
    ) -> impl Future<Output = Result<Written, StoreError>> + MaybeSend {
        (**self).write(write)
    }
    fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend {
        (**self).read(stream, from, to)
    }
    fn head(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        (**self).head(stream)
    }
    fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> impl Future<Output = Result<Vec<EventPage>, StoreError>> + MaybeSend {
        (**self).find_command(stream, command_id)
    }
    fn covers(
        &self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend {
        (**self).covers(aggregate)
    }
    fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<u64>, StoreError>> + MaybeSend {
        (**self).waiting(stream, hearer, from, limit)
    }
    fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend {
        (**self).open_streams(hearer, after, limit)
    }
    fn backlog(
        &self,
        hearers: &[&str],
    ) -> impl Future<Output = Result<Vec<Backlog>, StoreError>> + MaybeSend {
        (**self).backlog(hearers)
    }
    fn probe(&self) -> impl Future<Output = Result<(), StoreError>> + MaybeSend {
        (**self).probe()
    }
    fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn crate::WriteLockHook,
    ) -> impl Future<Output = Result<Written, StoreError>> + MaybeSend {
        (**self).write_hooked(write, hook)
    }
    fn lock_wait(&self) -> Option<crate::SignedDuration> {
        (**self).lock_wait()
    }
    fn name(&self) -> &str {
        (**self).name()
    }
    fn identity(&self) -> impl Future<Output = Result<Option<Uuid>, StoreError>> + MaybeSend {
        (**self).identity()
    }
}

impl<T: SnapshotStore + ?Sized> SnapshotStore for Arc<T> {
    fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Snapshot>, StoreError>> + MaybeSend {
        (**self).read_snapshot(stream)
    }
}

impl<T: PositionStore + ?Sized> PositionStore for Arc<T> {
    fn position(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend {
        (**self).position(key)
    }
    fn start(
        &self,
        start: Start<'_>,
    ) -> impl Future<Output = Result<Begun, StoreError>> + MaybeSend {
        (**self).start(start)
    }
    fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend {
        (**self).note_compensation(key, position)
    }
    fn standing(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<Standing, StoreError>> + MaybeSend {
        (**self).standing(key)
    }
}

impl<T: ListStreams + ?Sized> ListStreams for Arc<T> {
    fn list_streams(
        &self,
        aggregate: Option<&str>,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend {
        (**self).list_streams(aggregate)
    }
}

impl<T: Processed + ?Sized> Processed for Arc<T> {
    fn processed(
        &self,
        handler: &str,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend {
        (**self).processed(handler)
    }
}

// ============================================ shared handles: Arc<T> (opt-in)

impl<T: ReadUntilTime + ?Sized> ReadUntilTime for Arc<T> {
    fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: Timestamp,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend {
        (**self).read_until_time(stream, until)
    }
}

impl<T: ReadStore + ?Sized> ReadStore for Arc<T> {
    type Reads<'s>
        = T::Reads<'s>
    where
        Self: 's;

    fn begin_read(&self) -> impl Future<Output = Result<Self::Reads<'_>, StoreError>> + MaybeSend {
        (**self).begin_read()
    }
}

impl<T: Watch + ?Sized> Watch for Arc<T> {
    fn change_token(&self) -> impl Future<Output = Result<ChangeToken, StoreError>> + MaybeSend {
        (**self).change_token()
    }
}

impl<T: DeadLetterStore + ?Sized> DeadLetterStore for Arc<T> {
    fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Letter>, StoreError>> + MaybeSend {
        (**self).letters(handler, stream, after, limit)
    }

    fn next_passing(
        &self,
        after: Option<(Timestamp, LetterId)>,
    ) -> impl Future<Output = Result<Option<(Timestamp, LetterId)>, StoreError>> + MaybeSend {
        (**self).next_passing(after)
    }

    fn discard(
        &self,
        id: LetterId,
        forgets: bool,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend {
        (**self).discard(id, forgets)
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
