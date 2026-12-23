//! The ports: one trait set for every backend.
//!
//! Every method returns `impl Future + MaybeSend`: `Send` on every target
//! but `wasm32` ([`crate::send`]). A backend writes each as a plain
//! `async fn`. Stores take `&self`, so one handle is shared (`Arc`) and a
//! store does its own locking.
//!
//! **There is no unit of work** (the owner's ruling, 2026-10-28: there is
//! no cross-stream unit, and a step-scoped one is "just write").
//! A handling step makes ONE atomic [`EventStore::write`]: optionally one
//! stream's events at an expected length, with the step's positions,
//! its reactor's state, outbox entries and dead letters, landing together or
//! not at all. No transaction is held open; a race is caught by the expected length ([`StoreError::Conflict`]).
//! A step's dedup lookups ([`EventStore::find_command`]) come before its
//! write; its snapshot, when one is due, is in it ([`Append::snapshot`]).
//!
//! The base ports ([`Store`]) are every backend's. The rest are opt-in, one
//! trait per capability, so a store that lacks one is honest by type.

use std::future::Future;
use std::sync::Arc;

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::angzarr_dead_letter;
use angzarr_proto::v1::{
    event_page, meta_event, AngzarrDeadLetter, Cover, EditionEnded, EditionSummary, EventBook,
    EventMeta, EventPage, EventRef, MetaEvent, Sequence, Snapshot,
};
use angzarr_proto::Any;
use prost_types::Timestamp;

use crate::error::StoreError;
use crate::readiness::LetterCounts;
use crate::runtime_store::Suspension;
use crate::send::{MaybeSend, MaybeSync};
use crate::stream::{Head, PositionKey, Slice, StreamRef};

// =================================================================== write

/// One handling step's write: ONE atomic call, all of it landing or none,
/// holding one component's rows only.
///
/// **Owner-scoped.** A write names its `owner`, the component whose step
/// it is, and every row in it is that component's: its marks are its own
/// positions (keyed by its name, so another's is unrepresentable), each
/// outbox entry's `origin` and each dead letter's `source_component` is it,
/// and the entries it clears are its own. A write holding another
/// component's entry or letter is refused [`StoreError::ForeignRow`],
/// landing nothing. Reads cross components; writes never do.
///
/// **Conditional marks.** Each [`Mark`] states the position it expects to
/// replace; a stored position that differs refuses the whole write
/// [`StoreError::PositionMoved`], so a stale or duplicate instance of a
/// component never moves a position it did not read. A reactor's state
/// states the version it replaces the same way ([`StateWrite`],
/// [`StoreError::ReactorStateMoved`]).
///
/// **Judged by one rule.** A write wrong in two ways is refused for the
/// same one by every store: [`crate::admission`] says in what order.
#[derive(Clone, Copy, Debug)]
pub struct Write<'a> {
    /// The component whose rows these are: an aggregate's or a process
    /// manager's coordinator, a policy, a projector.
    pub owner: &'a str,
    /// The step's events: ONE stream's pages at an expected length (an
    /// aggregate's, or a process manager's on its instance's stream).
    /// `None` for a step that writes no stream (a policy's, a projector's,
    /// a process manager's that answered no event: marks and outbox entries
    /// only).
    pub events: Option<Append<'a>>,
    /// The owner's positions the step moves: each on a stream it consumes
    /// (any stream, in any edition), from the mark it read.
    pub marks: &'a [Mark<'a>],
    /// The step's outbox entries, each the owner's (its `origin`). A store
    /// that keeps no outbox (no [`Outbox`]) is never given any.
    pub outbox: &'a [OutboxEntry],
    /// The owner's outbox entries the step clears, by id, in the same
    /// write: before its own entries are added, so a step may clear an
    /// entry and add one of the same id (a refused command's, cleared, and
    /// its refusal fact's, which carries the refused command's id). An id
    /// not pending, or pending as another component's, is left as it is.
    pub cleared: &'a [Uuid],
    /// The owner's outbox entries the write is conditional on: cleared as
    /// [`Write::cleared`] clears, and the write lands only if each is still
    /// pending as the owner's, else it is refused
    /// [`StoreError::NotPending`] and nothing lands. What handles a refused
    /// command's refusal once (event-receivers.md §4, decision 14.168):
    /// the write that records the refusal claims the command's entry, so
    /// a second refusal of it, a write that lost the race, records
    /// nothing.
    pub claimed: &'a [Uuid],
    /// The step's dead letters, each the owner's (its `source_component`):
    /// what it gave up on, kept with the position it moved past (owner
    /// ruling Q5, 2026-10-31: in the same atomic write). One under a key
    /// already kept leaves the kept letter unchanged and adds nothing
    /// (keep-first, decision 14.162; [`DeadLetter::key`]): a deleted letter
    /// frees its key. A letter about
    /// a malformed stream refuses the write ([`StoreError::MalformedStream`]).
    /// A store that keeps no dead letters (no [`DeadLetterStore`]) lands the
    /// rest of the write and drops them: the writer has them already.
    pub dead_letters: &'a [DeadLetter],
    /// The owner's kept letters the step removes, by id, before its own
    /// letters are kept: what the DLQ admin's delete writes with the
    /// owner's position moved past the letter's event (decision 14.163), in
    /// one write. An id not kept, or kept as another component's letter
    /// (its `source_component`), is left as it is. A store that keeps no
    /// dead letters has none to remove.
    pub removed_letters: &'a [LetterId],
    /// The streams the step parks (decision 14.168; event-receivers.md
    /// §5), each by one of its own `dead_letters`: the letter is added to
    /// the owner's park mark on the stream (the letter kept under its key
    /// when one is kept already, keep-first). PARK is state the
    /// coordinator writes at the failure, never read from a letter's key
    /// or what it holds. What the owner's position says of the stream is the
    /// write's own mark's to say ([`Mark::waiting`]). A store that keeps no
    /// dead letters keeps no park mark either, and drops these with the
    /// letters.
    pub parks: &'a [Park<'a>],
    /// The feeds the step parks (decision 14.173: an ingester's PARK and
    /// HALT), each by one of its own `dead_letters`: the letter is added
    /// to the owner's park mark on the feed, with where the owner holds
    /// the feed and the position past the record that failed (the letter
    /// kept under its key when one is kept already, keep-first). A store
    /// that keeps no dead letters keeps no feed park mark either, and
    /// drops these with the letters.
    pub feed_parks: &'a [FeedPark<'a>],
    /// The owner's state (a reactor's) on a stream it reacts to, as the
    /// step leaves it: it replaces the one kept for the owner on that
    /// stream ([`SnapshotStore::read_reactor_state`]), landing with the
    /// rest of the step or not at all. The step need not mark the stream: a
    /// refusal's answer marks none, and clears its entry instead (spec
    /// 14.181). It is not the stream's own snapshot, and, as a mark, only
    /// refers to the stream, which need not be one this store holds. `None`
    /// leaves the one kept as it is.
    pub reactor_state: Option<StateWrite<'a>>,
}

/// A write's owner's state (a reactor's) replaced: on `stream`, from the
/// version its owner read ([`ReactorState::version`]; 0 when none is
/// kept) to `state`. Landed only if the stored version is still
/// `expected` ([`StoreError::ReactorStateMoved`] otherwise): a refusal's
/// answer moves no position, so nothing else tells two live copies apart
/// that both read one state. Judged as the write finds the store, before a
/// [`Mark`] of the same write forgets the state, and after its marks: a
/// step another copy did whole is refused for its position.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct StateWrite<'a> {
    pub stream: StreamRef<'a>,
    pub expected: u64,
    pub state: &'a Snapshot,
}

/// A reactor's state on a stream, as a store reads it.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct ReactorState {
    /// How many times it was written since none was kept: 0 while none is,
    /// 1 at its first write, then one more at each. A removal (a purge of
    /// the stream, the position there forgotten) deletes the state and its
    /// version with it, so the next written is at 1 again; an imported one
    /// is at 1.
    ///
    /// **Accepted risk.** A writer that read the state before a removal is
    /// refused while none is kept, and while the new one's version is not
    /// the one it read. Once the new count reaches that number the late
    /// write lands, and replaces the new state unnoticed. It takes a writer
    /// slower than the removal and every write since; refusing it would
    /// take a row kept for each state removed, and a removal leaves nothing
    /// behind.
    pub version: u64,
    /// The state; `None` while none is kept.
    pub state: Option<Snapshot>,
}

/// A stream a write's owner parks, by one of the write's letters: its
/// index in [`Write::dead_letters`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Park<'a> {
    pub stream: StreamRef<'a>,
    pub letter: usize,
}

/// A feed a write's owner (an ingester) parks, by one of the write's
/// letters: its index in [`Write::dead_letters`]. `held` is where the
/// owner holds the feed (`None`: it has read none of it), `past` the
/// position past the record the letter is about (`None`: the feed gave
/// none), each the feed's own bytes, kept and read back exactly.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FeedPark<'a> {
    pub feed: &'a str,
    pub held: Option<&'a [u8]>,
    pub past: Option<&'a [u8]>,
    pub letter: usize,
}

/// One owner's park mark on one feed (decision 14.173): the letters that
/// park it, by id, ascending, and the positions its first letter parked
/// it at ([`FeedPark`]). A feed is parked exactly when its mark names a
/// letter.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct FeedParkMark {
    pub feed: String,
    pub held: Option<Vec<u8>>,
    pub past: Option<Vec<u8>>,
    pub letters: Vec<LetterId>,
}

/// One owner's park mark on one stream (event-receivers.md §1, §5): the
/// letters that park it, by id, ascending. A stream is parked exactly when
/// its mark names a letter.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ParkMark {
    pub stream: Cover,
    pub letters: Vec<LetterId>,
}

/// One stream's pages at the length the writer expects it to have, and its
/// snapshot when one is due.
#[derive(Clone, Copy, Debug)]
pub struct Append<'a> {
    pub stream: StreamRef<'a>,
    pub expected: u64,
    pub pages: &'a [EventPage],
    /// The stream's snapshot as its pages leave it: it replaces the one
    /// kept, landing with them or not at all. `None` leaves the one kept as
    /// it is.
    pub snapshot: Option<&'a Snapshot>,
}

/// One of a write's owner's positions moved: on `stream`, from `expected`
/// (the position as the owner read it; 0 when none was written) to `next`.
/// Landed only if the stored position is still `expected`
/// ([`StoreError::PositionMoved`] otherwise). `next` 0 forgets it, and with
/// it the owner's state on the stream ([`Write::reactor_state`]), which is
/// of what it did below that position; one the same write carries lands
/// after. A mark that keeps the owner at 0, waiting, moves nothing and
/// forgets nothing ([`Mark::forgets`]).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Mark<'a> {
    pub stream: StreamRef<'a>,
    pub expected: u64,
    pub next: u64,
    /// What the position says of the owner's wait once this lands, whatever
    /// it said before: `None` once the owner has handled the stream to its
    /// end, and nothing is owed. One write for every feed and every cause: a
    /// failed attempt is `next` as `expected`, with the failure's code, so
    /// it lands only on a stream no other instance has moved. A step that
    /// moved without reaching the end, a reset and a person moving past an
    /// event leave [`Waiting::Unfinished`]; a write that parks the stream
    /// ([`Write::parks`]) says why. It is the last word of its write: a
    /// letter the same write removes changes nothing of it.
    pub waiting: Option<Waiting>,
}

impl Mark<'_> {
    /// Whether it forgets the position, and with it the owner's state on
    /// the stream: it puts the owner back at the start. A failure at a
    /// stream's first event leaves the owner at 0 and forgets nothing.
    pub fn forgets(&self) -> bool {
        self.next == 0 && (self.expected > 0 || self.waiting.is_none())
    }
}

impl<'a> Write<'a> {
    /// A write of `owner`'s that holds nothing yet.
    pub fn by(owner: &'a str) -> Write<'a> {
        Write {
            owner,
            events: None,
            marks: &[],
            outbox: &[],
            cleared: &[],
            claimed: &[],
            dead_letters: &[],
            removed_letters: &[],
            parks: &[],
            feed_parks: &[],
            reactor_state: None,
        }
    }

    /// `owner`'s write of `pages` to `stream` at `expected`, and nothing
    /// else.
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
            }),
            ..Write::by(owner)
        }
    }

    /// `owner`'s write of its marks alone: an event reader's step (a
    /// policy's, a process manager's or a projector's) that writes nothing
    /// else.
    pub fn marks(owner: &'a str, marks: &'a [Mark<'a>]) -> Write<'a> {
        Write {
            marks,
            ..Write::by(owner)
        }
    }

    /// The first row of another component in it, refused
    /// [`StoreError::ForeignRow`]: an outbox entry whose origin, or a dead
    /// letter whose component, is not the owner. Every store checks a
    /// write with this before it lands any of it.
    pub fn foreign_row(&self) -> Result<(), StoreError> {
        let entries = (self.outbox.iter()).map(|entry| ("outbox", entry.origin.as_str()));
        let letters = (self.dead_letters.iter())
            .map(|letter| ("dead-letter", letter.letter.source_component.as_str()));
        match entries.chain(letters).find(|(_, of)| *of != self.owner) {
            Some((row, of)) => Err(StoreError::foreign_row(self.owner, row, of)),
            None => Ok(()),
        }
    }
}

/// What a write answers.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Written {
    /// The written stream's new length; `None` when the write named none.
    pub next_sequence: Option<u64>,
}

// =================================================================== base

/// Where streams are kept: one append-only log of opaque pages per stream.
///
/// **Opaque.** A store keeps each [`EventPage`] as written and copies what
/// it indexes into columns. It never decodes a business payload, never
/// assigns or rewrites a sequence; upcasting is the reader's.
///
/// **Editions are per-stream forks (14.32), each made explicitly**
/// (decision 14.107): a stream's fork is a framework meta-event, an
/// `EditionCreated` in its page's `meta_event` arm (decision 14.106), which a
/// store recognises by that arm ([`is_fork`]), never by a type URL:
/// - An edition stream (D, X, R) with no event of its own reads as main's
///   (D, R), and is not listed by [`covers`](EventStore::covers).
/// - Its first own event must be its FORK, written with `expected` = its
///   fork sequence, the page's own sequence (decision 14.86): any at or
///   below its parent's head for that stream (the parent's next sequence)
///   is taken, one above it is a [`StoreError::Conflict`]. The parent is
///   the edition its `EditionCreated.parent` names, main when unset
///   (decision 14.142); a parent edition with no fork of the stream is
///   refused [`StoreError::EditionNotForked`], naming the parent's stream. A store never moves a fork to
///   the head: a fork lands where it says even if main has grown since its
///   writer read the head. The fork point is per stream; nothing relates two
///   streams' fork points. Any other first write is refused
///   [`StoreError::EditionNotForked`] (nothing propagates: every stream of an
///   edition is forked by ForkStream), a second fork
///   [`StoreError::EditionAlreadyForked`], and a fork of main
///   [`StoreError::EditionNameRequired`].
/// - A forked stream reads its parent's timeline below its own fork
///   sequence, then its own, numbered on; the parent's timeline is read the
///   same way, back to main, and no ancestor's later events reach it. Every
///   read, lookup and write sees that history. Snapshots and positions
///   never fall through.
/// - An edition exists once a stream is forked in it. Editions END, and
///   are never deleted (decision 14.129): an ended stream's last event is
///   its `EditionEnded` ([`is_ended`]), appended by
///   [`Editions::end_edition`], and any later write of events to it is
///   refused [`StoreError::EditionEnded`] (a write of marks on it lands: a
///   handler moves past the `EditionEnded` it was handed); ending deletes no
///   position and no reactor's state. Only a fork makes an edition.
/// - A handler's position, what it waits on beside it and a reactor's state
///   are its own records and only refer to a stream, which another store may
///   hold: none is refused for the events or the editions this store has.
/// - Main is never written by any of it.
pub trait EventStore: MaybeSend + MaybeSync {
    /// Land `write` at once, or none of it. Refused, writing nothing: its
    /// stream not at `expected` ([`StoreError::Conflict`]); pages whose
    /// sequences do not run on from `expected`
    /// ([`StoreError::Discontinuous`]); a mark whose stored position is not
    /// the one it expects ([`StoreError::PositionMoved`]); a reactor's
    /// state whose stored version is not the one it expects
    /// ([`StoreError::ReactorStateMoved`]); a row of a
    /// component other than its owner ([`StoreError::ForeignRow`]); the
    /// edition refusals above, an ended stream's included. An empty page
    /// list checks `expected` and writes no event; a snapshot it carries
    /// lands ([`Append::snapshot`]).
    fn write(
        &self,
        write: Write<'_>,
    ) -> impl Future<Output = Result<Written, StoreError>> + MaybeSend;

    /// The pages with `from <= sequence < to` (`to` `None`: to the end), in
    /// sequence order, with the stream's head as read. An absent stream is
    /// an empty slice at 0; a range past the end is empty but knows the end.
    fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;

    /// The stream's head: by default a read past the end.
    fn head(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        async move { Ok(self.read(stream, u64::MAX, None).await?.head()) }
    }

    /// The pages of `stream` caused by the command `command_id` (or the
    /// fact, whose derived id it is), in sequence order: the dedup lookup,
    /// made before the step's write.
    fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> impl Future<Output = Result<Vec<EventPage>, StoreError>> + MaybeSend;

    /// Every stream of `aggregate` holding at least one page of its own, in
    /// every edition, in [`StreamRef`]'s order.
    fn covers(
        &self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend;

    /// A test write: whether the store's medium takes writes, answered as a
    /// write that lands or fails is (decision 14.200; angzarr-project's
    /// `health.md` section 4). What a runtime whose medium refused a write
    /// asks, on its host's time, to find that it takes them again.
    ///
    /// - It reaches the medium as a write does: a store that would answer
    ///   without asking it (one whose bytes would not change) has answered
    ///   nothing.
    /// - It leaves nothing: what the store holds, and what its change feed
    ///   and its followers tell, is the same after it, landed or failed.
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
    fn lock_wait(&self) -> Option<std::time::Duration> {
        None
    }

    /// The store's transactional outbox, when it keeps one ([`Outbox`]):
    /// what a coordinator holding the store as a plain [`Store`] relays a
    /// process manager's outputs through, and refuses to run one without
    /// (decision 14.118). By default none; a store that keeps an outbox
    /// offers it (the `outbox` contract holds it to).
    fn outbox(&self) -> Option<&dyn crate::DynOutbox> {
        None
    }

    /// The reads of the dead letters the store keeps, when it keeps them
    /// ([`DeadLetterStore`]): what a runtime holding the store as a plain
    /// [`Store`] reads a handler's parked streams through (decision
    /// 14.163: the letter at a handler's position parks its stream). By
    /// default none, and nothing is parked: a store that keeps no letter
    /// holds no stream by one. A store that keeps letters offers them (the
    /// `dead_letters` contract holds it to).
    fn letter_reads(&self) -> Option<&dyn crate::DynLetterReads> {
        None
    }

    /// The runtime's operational state the store keeps, when it keeps it
    /// ([`RuntimeStore`](crate::RuntimeStore)): what a runtime holding the
    /// store as a plain [`Store`] keeps its suspensions in (decisions
    /// 14.163 and 14.165). By default none: a store that keeps none
    /// suspends nothing. A store that keeps it offers it (the
    /// `runtime_store_contract!` suite holds it to).
    fn runtime_store(&self) -> Option<&dyn crate::DynRuntimeStore> {
        None
    }

    /// What the runtime's readiness names this store by: the store a
    /// `WRITER_WEDGED` or `STORE_LOCKED` failure is about
    /// (`RuntimeFailure.store`, decision 14.164), so an operator can find
    /// it. An adapter over a file answers its path, an in-memory one a
    /// fixed name; by default [`UNNAMED_STORE`].
    fn name(&self) -> &str {
        UNNAMED_STORE
    }

    /// The store's identity (decision 14.172, for owner review): a UUID
    /// minted when the store was created and minted again by an
    /// [`Import`], so the history under it is told apart from any other
    /// store's, a fresh one's or an import's. A projector that keeps its
    /// own position is asked under it, and clears itself when asked under
    /// another. By default none: a store that keeps no identity answers
    /// none, and its projectors are asked under none.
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

    /// As [`EventStore::head`]: by default a read past the end.
    fn head(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        async move { Ok(EventRead::read(self, stream, u64::MAX, None).await?.head()) }
    }

    /// As [`EventStore::covers`].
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

/// What is kept in snapshot form: the newest snapshot per stream, and each
/// reactor's state per stream it reacts to, two kinds that never meet. The
/// snapshot is whatever was written last. Whether it
/// may be used is the caller's to judge. Written only in the [`Write`] of
/// the events it is taken after ([`Append::snapshot`]).
pub trait SnapshotStore: MaybeSend + MaybeSync {
    fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Snapshot>, StoreError>> + MaybeSend;

    /// The state a reactor (`key.handler`) last wrote on the source stream
    /// `key.stream` ([`Write::reactor_state`]), with the version its next
    /// write expects: one per reactor and stream,
    /// and, as a position, never another edition's.
    fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<crate::ReactorState, StoreError>> + MaybeSend;
}

/// Where a handler is on a stream: the next sequence it has yet to handle,
/// 0 until written, and whether it waits there. What was never written is
/// the default.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Position {
    pub next: u64,
    /// `None` while the handler is not known to owe the stream anything.
    pub waiting: Option<Waiting>,
}

impl Position {
    /// Whether it says anything a position never written does not: what a
    /// store exports, imports and counts as a row it holds.
    pub(crate) fn says_anything(&self) -> bool {
        self.next > 0 || self.waiting.is_some()
    }
}

/// Why a handler is not moving on a stream, saved beside its position so
/// that a start finds it, whatever feeds the handler.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Waiting {
    /// Work is owed on the stream, and nothing of its own is wrong.
    Unfinished,
    /// The stable code of the failure that stopped the handler there, and
    /// no more: a message or an argument can quote an event's content, and
    /// a purge must not leave that behind. No failure has an empty code: a
    /// store keeps one as [`Waiting::Unfinished`].
    Failed(String),
    /// A failure of the aggregate `target`, which the handler's step on the
    /// stream needs and could not have: its stable code, and no more, as
    /// [`Waiting::Failed`]'s. An aggregate with no name is none: a store
    /// keeps that as [`Waiting::Failed`].
    Target { code: String, target: String },
}

impl Waiting {
    /// How a store or a file spells it: a failure's code, and an unfinished
    /// stream's empty one.
    pub fn code(&self) -> &str {
        match self {
            Waiting::Unfinished => "",
            Waiting::Failed(code) | Waiting::Target { code, .. } => code,
        }
    }

    /// The aggregate whose failure it is, where the failure is not the
    /// handler's own.
    pub fn target(&self) -> Option<&str> {
        match self {
            Waiting::Target { target, .. } => Some(target),
            Waiting::Unfinished | Waiting::Failed(_) => None,
        }
    }

    /// What `code` spells ([`Waiting::code`]), a failure of `target`'s
    /// where one is named ([`Waiting::target`]).
    pub fn of(code: &str, target: Option<&str>) -> Waiting {
        let code = code.to_string();
        match target.filter(|target| !target.is_empty()) {
            _ if code.is_empty() => Waiting::Unfinished,
            Some(target) => Waiting::Target {
                code,
                target: target.to_string(),
            },
            None => Waiting::Failed(code),
        }
    }
}

/// Where each handler is on each stream, and where it waits. Positions are
/// written only in a [`Write`] of their handler's, each conditional on the
/// mark it replaces ([`Mark`]), but for one change a store makes itself:
/// when the last letter that parks a stream for a handler leaves its park
/// mark ([`DeadLetterStore::park_mark`]), by a landed replay, a removal, a
/// drain or a purge, the handler's position there is left
/// [`Waiting::Unfinished`] in the same commit, whatever it said and whether
/// or not one was written, so a crash before the stream is handled again
/// loses nothing. A letter that leaves others behind changes nothing of it.
pub trait PositionStore: MaybeSend + MaybeSync {
    fn position(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<Position, StoreError>> + MaybeSend;

    /// Every stream `handler` waits on, in [`StreamRef`]'s order: its
    /// position there, and the letters that park it, by id, ascending (none
    /// for one no person is awaited on, and from a store that keeps no
    /// letters). What a start carries on with, and what readiness names:
    /// its cost is the streams waiting, never the streams handled.
    fn waiting(
        &self,
        handler: &str,
    ) -> impl Future<Output = Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError>> + MaybeSend;
}

/// Every base port at once.
pub trait Store: EventStore + SnapshotStore + PositionStore {}

impl<T: EventStore + SnapshotStore + PositionStore + ?Sized> Store for T {}

// ================================================================== purge

/// **Enabled by the `purge` feature, visible in every build.** Without the
/// feature, purge is not enabled: every implementation in angzarr answers
/// [`StoreError::PurgeNotEnabled`] and removes nothing, and the code that
/// deletes history is not compiled in. Build with the `purge` feature to
/// purge; what follows is a purge where it is enabled.
///
/// Delete a stream's events, its snapshot, its command ids, the dead
/// letters about it ([`DeadLetterStore`]) and every reactor's state on it
/// ([`Write::reactor_state`]), and keep the stream: ONE
/// tombstone ([`crate::tombstone`]) is appended at its next sequence, so
/// sequence numbers never restart and a later write continues after it. A
/// stream is dense from 0, or from its latest tombstone; a purged stream
/// stays listed, and one whose last event is a tombstone is destroyed.
/// Readers fold the tombstone as an ordinary event: an aggregate's state is
/// the default again and has no prior events (writes resume from the
/// tombstone's sequence), and a projection the framework holds
/// (`angzarr_router`'s `ProjectorDispatch`) is put back to its default
/// before what follows folds, so a read model forgets what was purged
/// without code of its own; one that keeps state outside the projection is
/// handed the tombstone to clear it. A repeat purge removes the events
/// written after the last tombstone and appends a new tombstone only if it
/// removed any (nothing after the tombstone is a no-op answering 0); the
/// old tombstones are kept. Its own call. The positions on the stream stay
/// ([`Processed`]): sequences do not restart, so they stay true, and the
/// tombstone is the next event of a handler at its position. What a
/// position says of a wait ([`Position::waiting`]) stays with it, holding
/// nothing of the event, but where the letters deleted were the last to
/// park the stream: it is then [`Waiting::Unfinished`]. This
/// supersedes decision 14.68, by which a purge deleted the stream whole
/// and a driver found it gone by its listing.
///
/// **Guarded by the head the caller read** (14.43). A purge is a
/// decision made on a read: the stream is deleted only if it is still at
/// `expected`, its head as [`EventStore::read`] gives it (the same length a
/// [`Write`]'s `expected` is checked against). Otherwise it is refused
/// [`StoreError::Conflict`], `actual` the head it found, and NOTHING is
/// removed: not its events, snapshot, command ids, dead letters or
/// reactors' states. A conflict
/// is retried as a write's is: re-read, decide again.
/// - An absent stream is at 0: a purge at 0 removes whatever it still
///   holds (a snapshot, dead letters, reactors' states) and answers 0; a purge at more is a
///   conflict (a racing purge got there first).
/// - An edition stream's head is its head as read (main's events below its
///   fork, then its own); a purge deletes only its own events, never main's
///   and never its fork (which is what makes the edition), and appends a
///   tombstone on the edition at that head. A reader of the edition then
///   reads main's events below the fork (they are main's), the fork, and
///   the tombstone: the edition's own history is closed, a fold restarts
///   from its default state there, and what the edition writes after it
///   continues past it. An edition stream with no row of its own reads as
///   main's: a purge of it removes nothing and appends nothing.
///   An ended edition stream is purged as any stream is (decision
///   14.144): its own events are deleted, its fork and its `EditionEnded`
///   stay, and the tombstone follows its end, so it is still ended and
///   takes no event after the purge.
/// - A head is a length and sequences never restart, so a stream purged
///   and written again can never pass the guard or a position for the
///   stream it was.
///
/// Answers how many events it removed (a tombstone is no event: a purge of
/// a stream with nothing after its last tombstone answers 0 and changes
/// nothing).
pub trait Purge: MaybeSend + MaybeSync {
    fn purge(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend;
}

/// A shared handle purges as the store it holds does.
impl<T: Purge + ?Sized> Purge for Arc<T> {
    fn purge(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend {
        (**self).purge(stream, expected)
    }
}

// =============================================================== editions

/// Whether `page` is a stream's fork into its edition: its body is the
/// framework meta-event `EditionCreated` (decisions 14.106 and 14.107), the
/// one page a store reads beyond its columns.
pub fn is_fork(page: &EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(_)),
        }))
    )
}

/// The edition a fork page names as its parent: `None` for main, or for a
/// page that is no fork.
pub(crate) fn parent_of(page: &EventPage) -> Option<&str> {
    match &page.body {
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(created)),
        })) => created.parent.as_deref(),
        _ => None,
    }
}

/// Whether `page` is a stream's end in its edition: its body is the
/// framework meta-event `EditionEnded` (decision 14.129), the last event of
/// an ended stream.
pub fn is_ended(page: &EventPage) -> bool {
    matches!(
        &page.body,
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(_)),
        }))
    )
}

/// The `EditionEnded` page at `sequence`, stamped `meta`: what
/// [`Editions::end_edition`] appends to each stream it ends.
pub fn edition_ended(sequence: u64, meta: &EventMeta) -> EventPage {
    EventPage {
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(EditionEnded {})),
        })),
        meta: Some(meta.clone()),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// Opt-in: the administration of editions as per-stream forks (14.32).
/// There is no registry: an edition is known while a fork event of it
/// exists. A fork is a write (see [`EventStore`]); main is never written.
/// Nothing is ever removed: an edition ends (decision 14.129).
pub trait Editions: MaybeSend + MaybeSync {
    /// `ListEditions`: one summary per edition holding a fork event, by
    /// name, derived on each call: every stream's fork, as the reference of
    /// its `EditionCreated`, in [`StreamRef`]'s order (decision 14.107).
    fn list_editions(
        &self,
    ) -> impl Future<Output = Result<Vec<EditionSummary>, StoreError>> + MaybeSend;

    /// `EndEdition` (decision 14.129; edition-meta-events.md §4): append
    /// one `EditionEnded` page, stamped `meta`, at the head of every stream
    /// forked in edition `name` that has not ended, in one transaction
    /// where the store allows. Idempotent per stream: an ended stream is
    /// left as it is. Nothing is removed, and main is never touched.
    /// Refused, writing nothing: an empty name
    /// ([`StoreError::EditionNameRequired`]); an edition no stream is forked
    /// in ([`StoreError::EditionNotFound`]). Returns how many streams it
    /// ended now (0 when every one had ended already).
    fn end_edition(
        &self,
        name: &str,
        meta: &EventMeta,
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend;
}

/// Opt-in: whether an edition exists, with no write and no administration:
/// the one question a reader of editions asks, so a read-only handle can
/// answer "unknown edition" ([`StoreError::UnknownEdition`], NOT_FOUND on the
/// wire) without holding [`Editions`], whose `end_edition` writes.
///
/// An edition exists while a fork of it remains (see [`Editions`]); main has
/// no name and is not asked about. Every [`Editions`] store is one (below:
/// the answer is derived from [`Editions::list_editions`]); a read-only
/// store with a cheaper way implements this alone.
pub trait EditionKnown: MaybeSend + MaybeSync {
    /// Whether a fork of edition `name` exists.
    fn edition_known(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend;
}

impl<T: Editions + ?Sized> EditionKnown for T {
    async fn edition_known(&self, name: &str) -> Result<bool, StoreError> {
        Ok(self
            .list_editions()
            .await?
            .iter()
            .any(|edition| edition.name == name))
    }
}

// ========================================================== one-moment reads

/// Opt-in: read-only units whose reads all see one moment (annals'
/// `ReadStore`). A read unit reads editions as the store does, and refuses
/// a stream in an edition that does not exist (no fork event of it
/// anywhere: [`StoreError::UnknownEdition`]); an unforked stream of a known
/// edition reads as main's.
pub trait ReadStore: MaybeSend + MaybeSync {
    type Reads<'s>: ReadUnit + 's
    where
        Self: 's;

    fn begin_read(&self) -> impl Future<Output = Result<Self::Reads<'_>, StoreError>> + MaybeSend;
}

/// A read-only unit: the store as it stood when it began. Ends when dropped.
/// Every read through it respects editions as the store does: a created
/// edition's stream falls through to main below its divergence (EA-3),
/// except its snapshot, which never does (ruling B); an edition never
/// created is refused ([`StoreError::UnknownEdition`]).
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

    /// The stream's head at the unit's moment: by default a read past the
    /// end.
    fn head(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + MaybeSend {
        async move { Ok(self.read(stream, u64::MAX, None).await?.head()) }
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
        until: &Timestamp,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;
}

/// Opt-in: everything one correlation wrote.
pub trait ReadByCorrelation: MaybeSend + MaybeSync {
    /// One book per stream holding pages of `correlation_id`, those pages
    /// only, in [`StreamRef`] order; limited to `aggregate` when given. The
    /// timeline is `edition` (`None`: main), read as [`EventStore::read`]
    /// reads it.
    fn read_by_correlation(
        &self,
        aggregate: Option<&str>,
        edition: Option<&str>,
        correlation_id: Uuid,
    ) -> impl Future<Output = Result<Vec<EventBook>, StoreError>> + MaybeSend;
}

/// Opt-in: every stream, or one aggregate's, each with its head. REQUIRED
/// of any backend serving `EventQueryService.ListStreams`, which lists every
/// stream across all aggregates, or with its aggregate filter one
/// aggregate's (decision 14.128), each with its head, `StreamHead` (decision
/// 14.166): what a coordinator compares with its receiver's positions to
/// answer which streams are behind. Not folded into [`EventStore::covers`]:
/// that needs an aggregate, and the base contract has no list of
/// aggregates. With no `aggregate` it answers exactly `covers(d)` over
/// every aggregate `d` holding a stream, in aggregate order; with one,
/// exactly `covers(aggregate)`; each cover paired with its stream's head as
/// [`EventStore::head`] answers it (the sequence its next event takes).
/// Answered without reading events: its cost is per stream, never per
/// event; how is the backend's.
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
/// driver's own. A [`Purge`] never touches it: a purged stream keeps its
/// sequences, so the record stays true and the handler is handed the
/// stream's tombstone next. It answers every stream whose position for `handler` is
/// above 0 (0 is no position: what an unwritten or forgotten one reads
/// as; a handler stopped at a stream's first event is at 0 too, and is found by
/// [`PositionStore::waiting`]), with that position, in [`ListStreams`]' order: by aggregate, then main
/// first, then by edition and root. A distributed coordinator keeps it
/// durably; a driver may hold one of its own in memory.
pub trait Processed: MaybeSend + MaybeSync {
    fn processed(
        &self,
        handler: &str,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend;
}

// ================================================================= outbox

/// One message a component sends beyond its own stream (a policy's command,
/// today), kept until the relay has delivered it. Kind-agnostic: the store
/// never decodes `message`, and `origin` is just the writer's name. Written
/// only in a [`Write`], with the step's events and positions.
#[derive(Clone, PartialEq, Debug)]
pub struct OutboxEntry {
    /// The receiver's dedup key (a command's id): delivery is at least
    /// once, so the receiver drops what it has seen.
    pub id: Uuid,
    /// The handler that wrote it (as in its [`PositionKey`]).
    pub origin: String,
    /// The message, opaque: a `CommandBook` today.
    pub message: Any,
    /// The edition whose processing wrote it (`None`: main's): an edition's
    /// entries are its rows, kept apart from main's (decision 14.107).
    pub edition: Option<String>,
    /// The event the writer's step ran on and moved past in the write that
    /// kept the entry, as the writer names it: where a letter about the
    /// entry is placed when its `message` does not decode (decision 14.160),
    /// since the message's own ids are then unreadable.
    pub trigger: EventRef,
}

/// Opt-in: the transactional outbox (5.6, OB-1, 14.31), the relay's side.
/// Entries are written only in a [`Write`], atomically with the step's
/// events and positions; the relay reads what is pending, delivers it,
/// then clears it.
pub trait Outbox: MaybeSend + MaybeSync {
    /// Up to `limit` pending entries. Delivery is at least once: reading
    /// clears nothing, and an entry is pending until cleared. The order is
    /// per stream (ruled 2026-10-31): within one stream, by that stream's
    /// own event sequence, then the entries' order in their write; across
    /// streams, none, so no store keeps an outbox sequence or any order of
    /// its own. A limit takes each stream's oldest first. (Which stream
    /// orders a write that appends to none, a policy's step, is not yet
    /// ruled: `tests/it/contract.rs`, FLAG(O7).)
    fn pending(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<OutboxEntry>, StoreError>> + MaybeSend;

    /// Clear `owner`'s delivered entries by id: a write of `owner`'s
    /// alone, so an id pending as another component's entry is left as it
    /// is. An id not pending is no error (a relay may clear twice).
    /// Returns how many were cleared.
    fn clear(
        &self,
        owner: &str,
        ids: &[Uuid],
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend;
}

// ============================================================ dead letters

/// Where on its stream a dead letter is: the event it is about, by its
/// sequence (a policy's trigger, a projector's events), or the input to
/// the stream it is about, by its id (`Command`: a command's id, or a
/// parked fact's).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum DeadLetterAt {
    Sequence(u64),
    Command(Uuid),
}

/// A dead letter's identity: the stream it is about, where on it, and the
/// component that could not take it (two policies on one event each keep
/// their own). Ordered by stream, then place, then component: the order a
/// stream's letters are read in. There is no order across streams.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct DeadLetterKey<'a> {
    pub stream: StreamRef<'a>,
    pub at: DeadLetterAt,
    pub component: &'a str,
}

/// One dead letter as a store keeps it: angzarr's `AngzarrDeadLetter`
/// whole, the stream it is about and where on it. Its component is the
/// letter's `source_component`.
#[derive(Clone, PartialEq, Debug)]
pub struct DeadLetter {
    pub stream: Cover,
    pub at: DeadLetterAt,
    pub letter: AngzarrDeadLetter,
}

impl DeadLetter {
    /// Its identity. A stream that is no stream is
    /// [`StoreError::MalformedStream`].
    pub fn key(&self) -> Result<DeadLetterKey<'_>, StoreError> {
        Ok(DeadLetterKey {
            stream: StreamRef::try_from(&self.stream)?,
            at: self.at,
            component: &self.letter.source_component,
        })
    }
}

/// Where a letter about no stream is kept: an outbox entry whose message
/// does not decode, written with no trigger on record (decision 14.160),
/// has no stream of its own and none to be placed on. It is kept here, at
/// the entry's id ([`DeadLetterAt::Command`]), under its producer: its
/// failure's identity, the no-origin form of a letter's key. No aggregate
/// is named `""`, so no stream's letters are ever these.
pub const NO_ORIGIN: StreamRef<'static> = StreamRef::main("", Uuid::nil());

/// A kept letter's id, given by the store when it first keeps the letter
/// and never given to another, a deleted one's included: what the DLQ
/// admin addresses a letter by (decision 14.162: `StoredDeadLetter.id`, a
/// store-assigned row number). It follows its failure's identity, its
/// [`DeadLetterKey`]: a letter raised again under a key already kept is
/// that letter, its id unchanged (keep-first), and a letter kept anew
/// after a delete is a new one, under a new id. Ids grow in the order
/// letters are first kept.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct LetterId(pub u64);

/// What a replay of a letter came to (`dlq-admin.md` §4): the distributed
/// transport's `ReplayOutcome`, as a store keeps it.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ReplayOutcome {
    /// Requested, not yet decided.
    Pending,
    /// The replay was handled: the component took it.
    Applied,
    /// The original had landed after all: deduplication answered it.
    Duplicate,
    /// The replay failed; its why says why.
    Failed,
}

impl ReplayOutcome {
    /// Whether a replay that came to this released what its letter held
    /// (decisions 14.163 and 14.165): APPLIED or DUPLICATE. A letter
    /// replayed so no longer counts against its component.
    pub fn landed(self) -> bool {
        matches!(self, ReplayOutcome::Applied | ReplayOutcome::Duplicate)
    }

    /// Every outcome.
    pub const ALL: [ReplayOutcome; 4] = [
        ReplayOutcome::Pending,
        ReplayOutcome::Applied,
        ReplayOutcome::Duplicate,
        ReplayOutcome::Failed,
    ];

    /// Its name, the distributed transport's enum value's
    /// (`REPLAY_OUTCOME_APPLIED`): how a store or a file spells it.
    pub fn name(self) -> &'static str {
        match self {
            ReplayOutcome::Pending => "REPLAY_OUTCOME_PENDING",
            ReplayOutcome::Applied => "REPLAY_OUTCOME_APPLIED",
            ReplayOutcome::Duplicate => "REPLAY_OUTCOME_DUPLICATE",
            ReplayOutcome::Failed => "REPLAY_OUTCOME_FAILED",
        }
    }

    /// The outcome named `name` ([`ReplayOutcome::name`]).
    pub fn named(name: &str) -> Option<ReplayOutcome> {
        ReplayOutcome::ALL.into_iter().find(|o| o.name() == name)
    }
}

/// One replay of a kept letter, recorded beside it (`dlq-admin.md` §2:
/// the letter itself never changes). Who asked for it is the security
/// log's, not the store's.
#[derive(Clone, PartialEq, Debug)]
pub struct Replay {
    /// When the replay was requested.
    pub replayed_at: Timestamp,
    pub outcome: ReplayOutcome,
    /// When the outcome left [`ReplayOutcome::Pending`].
    pub outcome_at: Option<Timestamp>,
    /// Why a failed replay failed: the replayed delivery's own failure, a
    /// reason or a refusal.
    pub why: Option<angzarr_dead_letter::Why>,
    /// What the operator is warned of, set when it is requested (decision
    /// 14.168): [`ReplayWarning::Resequenced`] on a replay whose event is
    /// below its receiver's position.
    pub warnings: Vec<ReplayWarning>,
    /// A resequenced replay to a projector: its own account of the change
    /// (`ProjectResponse.preview`), opaque, as it gave it.
    pub preview: Option<Any>,
    /// A resequenced replay HELD by a park, while it is
    /// [`ReplayOutcome::Pending`]: a letter that parks its stream (the
    /// oldest in the mark). `None` when nothing holds it.
    pub held_by: Option<LetterId>,
}

impl Replay {
    /// A replay requested at `replayed_at` that came to `outcome` then,
    /// with no why, warning, preview or hold.
    pub fn decided(replayed_at: Timestamp, outcome: ReplayOutcome) -> Replay {
        Replay {
            replayed_at,
            outcome,
            outcome_at: (outcome != ReplayOutcome::Pending).then_some(replayed_at),
            why: None,
            warnings: Vec::new(),
            preview: None,
            held_by: None,
        }
    }
}

/// What [`DeadLetterStore::record_unlanded_replay`] did.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Unlanded {
    /// The replay recorded: no replay of its letter had landed.
    Recorded,
    /// A replay of its letter had landed: nothing recorded.
    Landed,
    /// No letter of its id is kept: nothing recorded.
    NoLetter,
}

/// What a replay warns its operator of (the distributed transport's
/// `ReplayWarning`).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum ReplayWarning {
    /// Its event is below its receiver's position: it is resequenced,
    /// handled out of order on the receiver's current state
    /// (event-receivers.md §4.1).
    Resequenced,
}

impl ReplayWarning {
    /// Its name, the distributed transport's enum value's.
    pub fn name(self) -> &'static str {
        match self {
            ReplayWarning::Resequenced => "REPLAY_WARNING_RESEQUENCED",
        }
    }

    /// The warning named `name` ([`ReplayWarning::name`]).
    pub fn named(name: &str) -> Option<ReplayWarning> {
        (name == "REPLAY_WARNING_RESEQUENCED").then_some(ReplayWarning::Resequenced)
    }
}

/// A letter as the store keeps it: its id, the letter, its replays,
/// oldest first, and the stream it parks for its component (its
/// `source_component`), while it does: it is in that stream's park mark
/// (decision 14.168).
#[derive(Clone, PartialEq, Debug)]
pub struct KeptLetter {
    pub id: LetterId,
    pub letter: DeadLetter,
    pub replays: Vec<Replay>,
    pub parks: Option<Cover>,
}

impl KeptLetter {
    /// Whether a replay of it landed ([`ReplayOutcome::landed`]): it no
    /// longer counts against its component (decision 14.165).
    pub fn replayed(&self) -> bool {
        self.replays.iter().any(|replay| replay.outcome.landed())
    }
}

/// Opt-in: dead letters kept, durably where the store is: written only in
/// a [`Write`], with the step that gave up on them, then read and drained
/// per stream or by key. Ordering is per stream only: a stream's letters
/// in key order ([`DeadLetterKey`]), and nothing orders one stream's
/// against another's. A letter about an edition stream is that stream's,
/// never main's. A [`Purge`] of a stream removes its letters with its other
/// rows.
pub trait DeadLetterStore: MaybeSend + MaybeSync {
    /// Every letter about `stream`, in key order.
    fn dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Vec<DeadLetter>, StoreError>> + MaybeSend;

    /// The letter of `key`, if one is kept.
    fn dead_letter(
        &self,
        key: DeadLetterKey<'_>,
    ) -> impl Future<Output = Result<Option<DeadLetter>, StoreError>> + MaybeSend;

    /// Every stream of `aggregate` a letter is about, in every edition, in
    /// [`StreamRef`]'s order, each once.
    fn dead_lettered(
        &self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend;

    /// Every letter about `stream`, in key order, removed as it is read:
    /// one atomic take.
    fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Vec<DeadLetter>, StoreError>> + MaybeSend;

    /// Remove the letters of `keys`. A key with no letter is no error.
    /// Returns how many were removed.
    fn remove_dead_letters(
        &self,
        keys: &[DeadLetterKey<'_>],
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend;

    /// Every component's letters, counted from every letter kept, on every
    /// stream and edition, at one moment: each a receiver's (its
    /// `source_component`) or a sender's (its page's `produced` provenance),
    /// as [`CountsAgainst`](crate::CountsAgainst) says; one that is no
    /// component's is not counted. A letter counts while it is kept and
    /// unreplayed: it stops counting once a replay of it lands
    /// ([`KeptLetter::replayed`]; decision 14.165), or once it is removed,
    /// drained or purged. A letter whose bytes no longer decode is counted
    /// against the component it is kept under, as the receiver: one such
    /// letter never fails the count. What a component's readiness reports
    /// as DEGRADED and UNDELIVERED (decision 14.159).
    fn letter_counts(&self) -> impl Future<Output = Result<LetterCounts, StoreError>> + MaybeSend;

    /// Every letter kept, on every stream and edition and the no-origin
    /// place ([`NO_ORIGIN`]), in id order: those after `after` (from the
    /// first with none), at most `limit`. The store-wide listing the DLQ
    /// admin pages through (`ListDeadLetters`).
    fn kept_letters(
        &self,
        after: Option<LetterId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<KeptLetter>, StoreError>> + MaybeSend;

    /// The letter of id `id`, with its replays, if one is kept.
    fn kept_letter(
        &self,
        id: LetterId,
    ) -> impl Future<Output = Result<Option<KeptLetter>, StoreError>> + MaybeSend;

    /// Record `replay` as the latest replay of the letter of id `id`: a
    /// commit. A latest replay still [`ReplayOutcome::Pending`] is replaced
    /// by it (a held replay decided), any other is kept and `replay` added
    /// after it. `false`, and nothing recorded, when no letter of that id
    /// is kept. The letter itself is never changed (keep-first). A replay
    /// that lands ([`ReplayOutcome::landed`]) takes the letter out of the
    /// park mark it is in, in the same commit (event-receivers.md §5).
    fn record_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend;

    /// Record `replay` as [`DeadLetterStore::record_replay`] does, unless
    /// a replay of the letter of id `id` has landed
    /// ([`KeptLetter::replayed`]): then nothing is recorded, and the
    /// answer says so. The check and the record are one commit, so of two
    /// writers that each read the letter unreplayed and decided on its
    /// replay (a replay asked and a readiness read settling it, decision
    /// 14.172), the first records it and the second is told it landed: a
    /// letter lands once (decision 14.168).
    fn record_unlanded_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> impl Future<Output = Result<Unlanded, StoreError>> + MaybeSend;

    /// `owner`'s park mark on `stream`: the letters parking it, by id,
    /// ascending; empty when it is not parked. A letter leaves the mark
    /// when a replay of it lands or when it is removed, drained or purged.
    fn park_mark(
        &self,
        owner: &str,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Vec<LetterId>, StoreError>> + MaybeSend;

    /// Every stream `owner` has parked, each with its mark, in
    /// [`StreamRef`]'s order: what its park bound counts, and so its halt,
    /// read from them running or restarted (decisions 14.168 and 14.176).
    fn park_marks(
        &self,
        owner: &str,
    ) -> impl Future<Output = Result<Vec<ParkMark>, StoreError>> + MaybeSend;

    /// Every feed `owner` has parked ([`Write::feed_parks`]), each with
    /// its mark, by feed name: what a restart of the owner's serve holds
    /// its parked feeds by, and its park bound counts. A letter leaves the
    /// mark when a replay of it lands or when it is removed, drained or
    /// purged.
    fn feed_park_marks(
        &self,
        owner: &str,
    ) -> impl Future<Output = Result<Vec<FeedParkMark>, StoreError>> + MaybeSend;
}

// ================================================================= export

/// One row a store keeps, as [`Export`] gives it. Pages, snapshots and
/// dead letters are given as STORED: their encoded bytes, which the store
/// never decodes, so an exporter can tell a row that does not re-encode
/// to its bytes (one carrying a field this build does not know) from one
/// that does.
#[derive(Clone, PartialEq, Debug)]
pub enum ExportRow {
    /// One of a stream's OWN pages (an edition stream's from its fork
    /// on, never main's below it): an encoded `EventPage`, with the
    /// sequence the store keeps it at.
    Page {
        stream: Cover,
        sequence: u64,
        stored: Vec<u8>,
    },
    /// The stream's snapshot: an encoded `Snapshot`.
    Snapshot { stream: Cover, stored: Vec<u8> },
    /// A handler's position on the stream, above 0 or waiting (at 0 and
    /// waiting on nothing is no position: [`Processed`]).
    Position {
        stream: Cover,
        handler: String,
        position: Position,
    },
    /// A reactor's state on the stream ([`Write::reactor_state`]): an
    /// encoded `Snapshot`.
    ReactorState {
        stream: Cover,
        reactor: String,
        stored: Vec<u8>,
    },
    /// A dead letter about the stream, where on it, and its component: an
    /// encoded `AngzarrDeadLetter`, with its id and its replays, oldest
    /// first. A letter about no stream is [`NO_ORIGIN`]'s.
    DeadLetter {
        stream: Cover,
        at: DeadLetterAt,
        component: String,
        stored: Vec<u8>,
        id: LetterId,
        replays: Vec<Replay>,
        /// The stream it parks for its component, while it does.
        parks: Option<Cover>,
    },
    /// A suspension in place ([`RuntimeStore`](crate::RuntimeStore)): the
    /// runtime's operational state, which an export carries (decision
    /// 14.165).
    Suspension(Suspension),
    /// A pending outbox entry ([`Outbox`]). Its stream is not given: an
    /// exporter refuses a store with one (store-export-import plan, D5
    /// (a)), so it is listed only so that nothing a store keeps is left
    /// out.
    Outbox(OutboxEntry),
}

/// Opt-in: every row the store keeps, at one moment, so a store can be
/// carried to a build of another proto generation (the store
/// export/import plan, D2 (a)). The base ports cannot list it all: no port
/// lists the handlers holding positions, nor the streams a dead letter is
/// about but which hold no event, nor an edition stream's own rows apart
/// from main's.
///
/// **The order.** One stream at a time, in [`StreamRef`]'s order (by
/// aggregate, then main first, then each edition by name, then root), every
/// stream holding any row: events, a snapshot, a position above 0 or
/// waiting, a reactor's state or a dead letter. Within a stream: its own pages by
/// sequence, then its snapshot, then the positions on it by handler, then
/// the reactors' states on it by reactor, then the dead letters about it in key order ([`DeadLetterKey`]). Then the suspensions in
/// place, in their order ([`Suspension`]), from a store that keeps them
/// ([`RuntimeStore`](crate::RuntimeStore)). Then the pending outbox
/// entries, as [`Outbox::pending`] gives them. The order across streams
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
/// which the store encodes and stamps as its own build writes any row. An
/// exported row's bytes are not an import's: an older export is brought to
/// the current generation first (angzarr-store-transfer).
#[derive(Clone, PartialEq, Debug)]
pub enum ImportRow {
    /// One of a stream's own pages, landing at its own sequence with its
    /// own meta, never restamped.
    Page { stream: Cover, page: Box<EventPage> },
    /// The stream's snapshot.
    Snapshot { stream: Cover, snapshot: Snapshot },
    /// A handler's position on the stream: no owner and no [`Mark`], as it
    /// was; a later write moves it from there. At 0 and waiting on nothing
    /// is none.
    Position {
        stream: Cover,
        handler: String,
        position: Position,
    },
    /// A reactor's state on the stream, as it was.
    ReactorState {
        stream: Cover,
        reactor: String,
        state: Snapshot,
    },
    /// A dead letter, under its own key ([`DeadLetter::key`]) and its own
    /// id, with its replays: a letter kept after the import is given an id
    /// above every imported one.
    DeadLetter(Box<KeptLetter>),
    /// A suspension, put in place as it was: landed only by a store that
    /// keeps the runtime's operational state
    /// ([`RuntimeStore`](crate::RuntimeStore)), refused
    /// [`StoreError::ImportUnkeptRow`] by any other.
    Suspension(Suspension),
}

/// What an import landed: how many streams held any row, and how many rows
/// of each kind.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Imported {
    pub streams: u64,
    pub pages: u64,
    pub snapshots: u64,
    pub positions: u64,
    pub reactor_states: u64,
    pub dead_letters: u64,
    pub suspensions: u64,
}

/// Opt-in: an exported store's rows landed into an EMPTY store, at once:
/// the one write that is no handling step's, the offline crossing of a
/// proto generation (decision 14.130, ruling A17; B1's sanctioned bulk
/// move), never a repair path.
///
/// - **Empty target only.** A store holding any event, snapshot, position,
///   reactor's state, dead letter, suspension or outbox entry is refused
///   [`StoreError::ImportTargetNotEmpty`], and nothing is written.
/// - **Atomic.** All of it lands, or none: after any refusal the store is
///   still empty. Watchers see one commit, and the change feed one touch
///   per stream.
/// - **As given.** Each page lands at its own sequence with its own meta;
///   nothing is restamped and no expected length is checked.
/// - **The store's shape, judged whole** ([`crate::import::plan`]): every
///   stream as stores keep it (dense from its start or its latest
///   tombstone, holes below that tombstone as purges leave them; an
///   edition stream forked once, at or below its parent's head as
///   imported, ended last), whatever order its rows come in; parent
///   editions land before the streams forked from them. A second row of
///   one snapshot, position, reactor's state or dead letter is a bad
///   file, refused
///   [`StoreError::ImportDuplicateRow`], as is a second letter of one id
///   or a second of one suspension; a snapshot at or past its stream's head,
///   [`StoreError::ImportSnapshotPastHead`].
/// - **Nothing lost.** A suspension into a store that keeps no runtime
///   state ([`EventStore::runtime_store`] none) is refused
///   [`StoreError::ImportUnkeptRow`].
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
    fn lock_wait(&self) -> Option<std::time::Duration> {
        (**self).lock_wait()
    }
    fn outbox(&self) -> Option<&dyn crate::DynOutbox> {
        (**self).outbox()
    }
    fn letter_reads(&self) -> Option<&dyn crate::DynLetterReads> {
        (**self).letter_reads()
    }
    fn runtime_store(&self) -> Option<&dyn crate::DynRuntimeStore> {
        (**self).runtime_store()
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
    fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<crate::ReactorState, StoreError>> + MaybeSend {
        (**self).read_reactor_state(key)
    }
}

impl<T: PositionStore + ?Sized> PositionStore for Arc<T> {
    fn position(
        &self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<Position, StoreError>> + MaybeSend {
        (**self).position(key)
    }

    fn waiting(
        &self,
        handler: &str,
    ) -> impl Future<Output = Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError>> + MaybeSend
    {
        (**self).waiting(handler)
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

impl<T: ReadByCorrelation + ?Sized> ReadByCorrelation for Arc<T> {
    fn read_by_correlation(
        &self,
        aggregate: Option<&str>,
        edition: Option<&str>,
        correlation_id: Uuid,
    ) -> impl Future<Output = Result<Vec<EventBook>, StoreError>> + MaybeSend {
        (**self).read_by_correlation(aggregate, edition, correlation_id)
    }
}

impl<T: ReadUntilTime + ?Sized> ReadUntilTime for Arc<T> {
    fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: &Timestamp,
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

impl<T: Outbox + ?Sized> Outbox for Arc<T> {
    fn pending(
        &self,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<OutboxEntry>, StoreError>> + MaybeSend {
        (**self).pending(limit)
    }

    fn clear(
        &self,
        owner: &str,
        ids: &[Uuid],
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend {
        (**self).clear(owner, ids)
    }
}

impl<T: Watch + ?Sized> Watch for Arc<T> {
    fn change_token(&self) -> impl Future<Output = Result<ChangeToken, StoreError>> + MaybeSend {
        (**self).change_token()
    }
}

impl<T: EditionKnown + ?Sized> EditionKnown for Arc<T> {
    fn edition_known(
        &self,
        name: &str,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend {
        (**self).edition_known(name)
    }
}

impl<T: DeadLetterStore + ?Sized> DeadLetterStore for Arc<T> {
    fn dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Vec<DeadLetter>, StoreError>> + MaybeSend {
        (**self).dead_letters(stream)
    }

    fn dead_letter(
        &self,
        key: DeadLetterKey<'_>,
    ) -> impl Future<Output = Result<Option<DeadLetter>, StoreError>> + MaybeSend {
        (**self).dead_letter(key)
    }

    fn dead_lettered(
        &self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + MaybeSend {
        (**self).dead_lettered(aggregate)
    }

    fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Vec<DeadLetter>, StoreError>> + MaybeSend {
        (**self).drain_dead_letters(stream)
    }

    fn remove_dead_letters(
        &self,
        keys: &[DeadLetterKey<'_>],
    ) -> impl Future<Output = Result<u64, StoreError>> + MaybeSend {
        (**self).remove_dead_letters(keys)
    }

    fn letter_counts(&self) -> impl Future<Output = Result<LetterCounts, StoreError>> + MaybeSend {
        (**self).letter_counts()
    }

    fn kept_letters(
        &self,
        after: Option<LetterId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<KeptLetter>, StoreError>> + MaybeSend {
        (**self).kept_letters(after, limit)
    }

    fn kept_letter(
        &self,
        id: LetterId,
    ) -> impl Future<Output = Result<Option<KeptLetter>, StoreError>> + MaybeSend {
        (**self).kept_letter(id)
    }

    fn record_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> impl Future<Output = Result<bool, StoreError>> + MaybeSend {
        (**self).record_replay(id, replay)
    }

    fn record_unlanded_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> impl Future<Output = Result<Unlanded, StoreError>> + MaybeSend {
        (**self).record_unlanded_replay(id, replay)
    }

    fn park_mark(
        &self,
        owner: &str,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Vec<LetterId>, StoreError>> + MaybeSend {
        (**self).park_mark(owner, stream)
    }

    fn park_marks(
        &self,
        owner: &str,
    ) -> impl Future<Output = Result<Vec<ParkMark>, StoreError>> + MaybeSend {
        (**self).park_marks(owner)
    }

    fn feed_park_marks(
        &self,
        owner: &str,
    ) -> impl Future<Output = Result<Vec<FeedParkMark>, StoreError>> + MaybeSend {
        (**self).feed_park_marks(owner)
    }
}

#[cfg(test)]
#[path = "store.test.rs"]
mod tests;
