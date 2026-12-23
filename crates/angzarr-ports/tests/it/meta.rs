//! Every check of the suite, run against a store broken on purpose: each
//! check must fail a store with the bug it exists to catch, so no check is
//! green by accident (annals' `contract.test.rs`, carried over and widened
//! to every section).
//!
//! `Broken` wraps the shipped `MemoryStore` and gets exactly one thing
//! wrong, its [`Bug`]. A check "catches" a bug when it panics on that store
//! with anything but `todo!()`'s "not yet implemented": a stub's panic is no
//! catch, so a test here is green only when the check really catches the
//! bug on a working store. With no bug (`Honest`), `Broken` must pass every
//! check, so a check that fails it fails it for its bug.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("the meta-tests need the `contract` and `memory` features: run `just test`");

use std::future::Future;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_ports::angzarr_proto::ids::external_fact_id;
use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Payload;
use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::fact_cause;
use angzarr_ports::angzarr_proto::v1::{
    Cover, EditionSummary, EventBook, EventMeta, EventPage, Sequence, Snapshot,
};
use angzarr_ports::contract;
use angzarr_ports::memory::{MemoryRead, MemoryStore};
use angzarr_ports::Purge;
use angzarr_ports::{
    Append, ChangeCursor, ChangeToken, Changed, Changes, CommitNotify, CommitSignal, CommitWait,
    DeadLetter, DeadLetterKey, DeadLetterStore, EditionKnown, Editions, EventStore, Export,
    ExportRow, Follower, Head, Import, ImportRow, Imported, KeptLetter, LetterCounts, LetterId,
    ListStreams, Mark, Outbox, OutboxEntry, Position, PositionKey, PositionStore, Processed,
    ReactorState, ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime, Replay, Slice,
    SnapshotStore, StateWrite, StoreError, StreamChange, StreamRef, Touched, Unlanded, Uuid,
    Waiting, Watch, Write, Written,
};
use prost_types::Timestamp;

/// What a [`Broken`] store gets wrong: one bug each.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    /// None: every check passes it.
    Honest,
    // ---- appends
    /// It numbers the pages itself, so a gap is accepted.
    AcceptsAGap,
    /// It appends at the stream's length, whatever was expected.
    IgnoresExpected,
    /// An empty append checks no expected length.
    EmptyAppendUnchecked,
    /// An empty append creates the stream.
    EmptyAppendCreates,
    /// It checks the expected length, then lands the write at the head as
    /// it is at a later await: two writes in flight both land.
    ChecksThenLands,
    // ---- reads
    /// A read ignores its `to`.
    IgnoresTo,
    /// A missing stream reads at 1.
    AbsentAtOne,
    /// A read past the end gives where it began as the end.
    ForgetsTheEnd,
    /// Its head's instant is the stream's first event's.
    HeadFirstInstant,
    /// It keys a stream by aggregate and root, so an edition's is main's.
    IgnoresTheEdition,
    /// It lists an aggregate's streams by root first.
    ListsByRoot,
    // ---- dedup
    /// It finds a command's events on every stream of the aggregate.
    FindsAcrossStreams,
    /// It indexes a command's events but not a fact's.
    FactsUnindexed,
    /// It keys a fact's events by the derivation from its external id,
    /// not by their cause: a refusal fact's id is no derivation.
    FactKeyDerived,
    // ---- snapshots and positions
    /// It keeps the snapshot of the highest sequence, not the last written.
    KeepsHighestSnapshot,
    /// A position never falls.
    PositionNeverLowers,
    /// A position is keyed by stream alone.
    PositionIgnoresHandler,
    /// A mark lands over whatever position is stored: no condition.
    MarkUnconditional,
    /// A mark lands without what it says of the wait.
    WaitingDropped,
    /// A mark keeps a wait for a target as the handler's own failure.
    TargetDropped,
    /// A step that moves its position clears the wait, whatever its mark says.
    MoveClearsTheWait,
    /// The streams waited on are every handler's.
    WaitingOfAnyHandler,
    /// Every stream the handler is on is listed as waited on.
    WaitingListsEveryPosition,
    /// A stream waited on at its first event is not listed.
    WaitingMissesTheFirstEvent,
    /// The streams waited on are listed backwards.
    WaitingReversed,
    /// A stream waited on is listed without its letters.
    WaitingHidesLetters,
    /// A mark at 0 takes the reactor's state, though it moves nothing.
    FailureForgetsState,
    /// The last letter's leaving changes nothing of what the position says.
    ReleaseKeepsTheCode,
    /// The last letter's leaving clears the wait.
    ReleaseClearsTheWait,
    /// Any letter's leaving is taken for the last one's.
    AnyLetterReleases,
    /// Another handler's letter on the stream is taken for its own.
    ReleaseAwaitsEveryHandler,
    /// A letter on the root's stream in another edition is taken for its own.
    ReleaseAwaitsEveryEdition,
    /// A letter on another aggregate's stream of the root is taken for its own.
    ReleaseAwaitsEveryAggregate,
    /// A removed letter's release lands over the same write's mark.
    ReleaseOutranksTheMark,
    /// A mark written with a letter quotes why the letter was kept.
    MarkQuotesItsLetter,
    /// A write lands another component's outbox entries and letters.
    ForeignRowsTaken,
    /// A write clears its cleared ids whoever's entries they are.
    ClearsAnyOwners,
    /// A snapshot write lands an event on its stream too.
    SnapshotIsAnEvent,
    /// A write lands without the snapshot it carries.
    WriteDropsSnapshot,
    /// A refused write lands its snapshot anyway.
    RefusedWriteLandsSnapshot,
    // ---- a reactor's state
    /// A write lands without the reactor state it carries.
    ReactorStateDropped,
    /// A refused write lands its reactor state anyway.
    RefusedWriteLandsReactorState,
    /// A reactor's state is kept as its source stream's snapshot.
    ReactorStateIsTheSnapshot,
    /// A reactor's state is keyed by stream alone.
    ReactorStateIgnoresReactor,
    /// A reactor's state is keyed by reactor, aggregate and edition: every
    /// root's is one.
    ReactorStateIgnoresRoot,
    /// A reactor's state in an edition is main's.
    ReactorStateIgnoresEdition,
    /// A reactor's state lands only in a write that marks a stream.
    ReactorStateNeedsAMark,
    /// Nothing deletes a reactor's state: neither a purge nor its position
    /// forgotten.
    ReactorStateNeverDeleted,
    /// A position forgotten takes every reactor's state on its stream.
    ForgetTakesEveryReactorsState,
    #[cfg(feature = "purge")]
    /// A purge takes one reactor's state on its stream and leaves the rest.
    PurgeTakesOneReactorsState,
    #[cfg(feature = "purge")]
    /// A purge takes the reactors' states on every stream.
    PurgeTakesEveryStreamsStates,
    /// A reactor's state lands over whatever version is stored: no condition.
    ReactorStateUnconditional,
    /// Ending an edition takes the reactors' states.
    EndTakesReactorStates,
    // ---- the change feed
    /// It misses the first stream of an answer.
    ChangesMissesWrite,
    /// It reports a stream that did not change.
    ChangesReportsUnchanged,
    #[cfg(feature = "purge")]
    /// It drops a purge from its answer.
    ChangesDropsPurge,
    #[cfg(feature = "purge")]
    /// It reports a purged and rewritten stream as only written to.
    ChangesDropsRewrite,
    /// It reports a stream twice.
    ChangesReportsTwice,
    /// Its next cursor skips a change when it answers a page of one.
    ChangesLosesBetweenReads,
    /// It answers an empty list to a cursor it does not understand.
    ChangesEmptyForOld,
    /// It refuses a cursor it does not understand, where it must overflow.
    ChangesRefusesUnknown,
    /// It reads a cursor's position and not whose feed it names, so it
    /// takes another store's.
    ChangesIgnoresIdentity,
    /// It reports a write it refused.
    ChangesReportsRefusedWrite,
    /// It reports a write that landed no event.
    ChangesReportsPositionWrite,
    /// It loses its feed when reopened, and answers nothing changed.
    ChangesLosesStateAtReopen,
    /// It reports a stream's head one short.
    ChangesStaleHead,
    /// It reports streams last touched first.
    ChangesMisorders,
    /// Each handle keeps a feed of its own commits alone.
    ChangesPerHandle,
    #[cfg(feature = "purge")]
    /// A stream once purged is reported purged for ever.
    ChangesPurgedForever,
    /// Its cursor now is one behind where its answers end.
    ChangesCursorBehind,
    /// It leaves the streams an `EndEdition` ended out of its answer.
    ChangesMissesEnd,
    // ---- the write
    /// A refused write still lands its positions.
    ConflictLandsPositions,
    /// A refused write still lands its outbox entries.
    ConflictLandsOutbox,
    /// A write's cleared entries are ignored.
    ClearedIgnored,
    /// A refused write still clears its cleared entries.
    ConflictClears,
    /// A write clears its cleared entries after adding its own, so one of
    /// the same id is lost.
    ClearsAfterAdding,
    /// A write of events and positions lands the events alone.
    PositionsDropped,
    /// A write with no stream (positions alone) writes nothing.
    PositionOnlyDropped,
    /// A writer that lost a race lands its pages after the winner's.
    LastWriterWins,
    /// A sound store refuses its test write.
    ProbeRefused,
    /// A test write leaves an event of its own.
    ProbeLeavesAnEvent,
    // ---- purge
    #[cfg(feature = "purge")]
    /// A purge keeps the snapshot.
    PurgeKeepsSnapshot,
    #[cfg(feature = "purge")]
    /// A purge takes the stream's positions.
    PurgeTakesPositions,
    #[cfg(feature = "purge")]
    /// A purge deletes nothing, and says it did.
    PurgeIsANoOp,
    #[cfg(feature = "purge")]
    /// A purge ignores the head it expects: a stale one still deletes.
    PurgeIgnoresTheHead,
    #[cfg(feature = "purge")]
    /// A purge refused for a stale head removes the positions anyway.
    RefusedPurgeTakesPositions,
    #[cfg(feature = "purge")]
    /// A purge refused for a stale head removes the snapshot anyway.
    RefusedPurgeTakesSnapshot,
    #[cfg(feature = "purge")]
    /// A purge of an edition stream is guarded by main's head.
    PurgeGuardsByMain,
    #[cfg(feature = "purge")]
    /// A purge of an edition stream with no row of its own purges main's.
    PurgeUnforkedTakesMain,
    #[cfg(not(feature = "purge"))]
    /// A purge where it is not enabled answers as if it purged.
    UnenabledPurgeAnswers,
    #[cfg(not(feature = "purge"))]
    /// A purge where it is not enabled appends a tombstone, then refuses.
    UnenabledPurgeAppends,
    #[cfg(not(feature = "purge"))]
    /// A purge where it is not enabled replaces the snapshot, then refuses.
    UnenabledPurgeTakesSnapshot,
    // ---- editions' forks (every store)
    /// An unforked edition stream reads empty, not as main's.
    UnforkedReadsEmpty,
    /// Outside input to an unforked edition stream is taken (and lost).
    AcceptsUnforkedInput,
    /// A second fork of a stream is taken.
    SecondForkAccepted,
    /// A forked stream reads main's later events too.
    ForkSeesMainsLater,
    /// An edition stream with no snapshot of its own reads main's.
    SnapshotFallsThrough,
    /// A fork is taken only at main's head: one stated below it is refused
    /// as a conflict.
    ForkOnlyAtHead,
    /// A fork is moved to main's head at write time, whatever it states.
    ForkMovedToHead,
    /// A fork stated above main's head is taken, moved down to the head.
    ForkAboveHeadAccepted,
    /// A fork's parent is dropped: every stream is forked from main.
    ForkIgnoresParent,
    /// A mark, or a reactor's state, on a stream of an edition no stream is
    /// forked in is refused.
    RecordsNeedTheirEdition,
    /// An import refuses such a position or state too.
    ImportRecordsNeedTheirEdition,
    // ---- editions (the administration)
    /// `ListEditions` lists one fork per edition, its first stream's.
    ListsOneForkPerEdition,
    /// Ending answers how many streams it ended, and writes nothing.
    EndWritesNothing,
    /// Ending answers every forked stream of the edition, ended before or
    /// not.
    EndCountsEveryStream,
    /// Ending an edition no stream is forked in answers 0.
    EndAcceptsUnknown,
    /// An event written after a stream's end is taken (and lost).
    EndedTakesEvents,
    /// A write of marks on an ended stream is refused too.
    EndedRefusesMarks,
    #[cfg(feature = "purge")]
    /// A purge of an ended stream is refused `EditionEnded`.
    EndedRefusesPurge,
    // ---- read units
    /// Its read units read the live store.
    ReadUnitIsLive,
    /// Its read units read an unknown edition (as main's), not refusing it.
    ReadUnitAnyEdition,
    /// Its read units read a forked stream's own events alone.
    ReadUnitNoFallThrough,
    /// Its read units' head is the live store's.
    ReadUnitHeadIsLive,
    /// Its read units' snapshot is the live store's, escaping the moment.
    ReadUnitSnapshotIsLive,
    // ---- watch
    /// Its token never changes.
    TokenStandsStill,
    /// Its token changes on every read of it.
    TokenChangesOnRead,
    /// Its token counts this handle's commits only.
    TokenPerHandle,
    // ---- notify
    /// It never pushes a commit.
    Unpushed,
    /// Its wait is resolved as soon as it is armed.
    PushedAtOnce,
    /// It pushes a refused write too.
    PushesRefusals,
    /// It pushes this handle's commits only.
    PushPerHandle,
    // ---- follow
    /// It hands no commit over.
    HandsOverNothing,
    /// It does not say where what a commit wrote began.
    HandsOverNoStart,
    /// It hands a stream over at the head it had before the commit.
    HandsOverStaleHead,
    /// It hands a refused write over too.
    HandsOverRefusals,
    /// It hands over the streams a write moved positions on too.
    HandsOverPositions,
    /// Of a commit to several streams it hands one over.
    HandsOverOneStream,
    // ---- core's reads
    /// `read_until_time` excludes events recorded at `until`.
    UntilTimeExclusive,
    /// `read_by_correlation` ignores its aggregate.
    CorrelationIgnoresAggregate,
    /// `read_by_correlation` ignores its edition.
    CorrelationIgnoresEdition,
    /// `read_by_correlation` in an edition finds a stream only by a
    /// correlated event in main's rows or its own, missing one whose
    /// correlated events lie in a parent edition's rows.
    CorrelationMissesAncestors,
    /// `list_streams` orders by root first.
    ListStreamsByRoot,
    /// `list_streams` lists every aggregate's streams, whatever aggregate it is
    /// given.
    ListStreamsIgnoresAggregate,
    /// `list_streams` answers a stream's last sequence as its head, not the
    /// sequence its next event takes.
    ListStreamsHeadIsLast,
    /// `processed` answers every handler's positions.
    ProcessedAnyHandler,
    /// `processed` answers a position put back to 0.
    ProcessedKeepsZero,
    /// `processed` answers the streams in reverse.
    ProcessedReversed,
    // ---- outbox
    /// An outbox entry loses its edition.
    OutboxDropsEdition,
    /// `pending` answers the newest first.
    OutboxNewestFirst,
    /// `pending` under a limit answers the newest entries, not the oldest.
    OutboxLimitTakesNewest,
    /// NOT a bug (no order across streams, ruled 2026-10-31): `pending`
    /// answers the entries origin by origin, the last origin first, each
    /// origin's in its order.
    /// The suite's outbox checks give each stream its own origin.
    OutboxOriginsReversed,
    /// Reading `pending` clears it.
    PendingClears,
    /// An entry put again replaces the first.
    OutboxKeepsLast,
    /// An id once cleared is never accepted again.
    ClearedIdsRemembered,
    /// Its change token counts events only, not outbox writes.
    OutboxUnwatched,
    /// It keeps an outbox and offers none ([`EventStore::outbox`]).
    OutboxHidden,
    /// It keeps dead letters and offers no reads of them, so a runtime
    /// holding it as a plain store parks nothing (decision 14.163).
    LetterReadsHidden,
    // ---- dead letters
    /// A refused write still lands its dead letters.
    ConflictLandsLetters,
    /// A write of a position and dead letters lands the position alone.
    LettersDropped,
    /// A write of dead letters alone writes nothing.
    LetterOnlyDropped,
    /// A letter is kept without when it occurred.
    LetterLosesOccurredAt,
    /// A letter about a malformed stream is dropped, the rest landing.
    MalformedLetterDropped,
    /// A stream's letters are read with every stream's of its aggregate.
    LettersAcrossStreams,
    /// A stream's letters are read by component first.
    LettersByComponent,
    /// An edition stream's letters are read as main's.
    LettersFallThrough,
    /// A letter is read by its stream and place, whatever its component.
    LetterKeyIgnoresComponent,
    /// A letter written again replaces the one kept, where keep-first
    /// (decision 14.162) leaves it.
    LetterReplaces,
    /// A removal answers how many keys it was given.
    RemovalCountsKeys,
    /// A removal removes nothing, and says it did.
    RemovalIsANoOp,
    /// A drain takes every stream's letters of the aggregate.
    DrainTakesTheAggregate,
    /// A drain reads and removes nothing.
    DrainKeeps,
    /// `dead_lettered` lists a stream once per letter.
    DeadLetteredRepeats,
    /// `dead_lettered` ignores its aggregate.
    DeadLetteredAnyAggregate,
    #[cfg(feature = "purge")]
    /// A purge keeps the stream's letters.
    PurgeKeepsLetters,
    #[cfg(feature = "purge")]
    /// A purge refused for a stale head removes the letters anyway.
    RefusedPurgeTakesLetters,
    /// Its change token counts events only, not dead letters' changes.
    LettersUnwatched,
    /// It counts every letter against its `source_component` as the
    /// receiver's, a sent command's included.
    CountsBySource,
    /// It counts main's letters only, not an edition's.
    CountsMainOnly,
    /// The store-wide listing ignores the id it is to list after.
    KeptLettersIgnoreAfter,
    /// A letter's id is its place in the listing, so a removed letter's id
    /// is given to the next.
    IdsArePositions,
    /// A write removes the letters of its ids whoever's they are.
    RemovalByIdIgnoresOwner,
    /// A write's removals land even when the write is refused.
    RemovalByIdUnconditional,
    /// A replayed letter still counts.
    CountsReplayed,
    /// A replay recorded is answered, and dropped.
    ReplayDropped,
    /// A replay recorded unless one landed is recorded whether or not one
    /// did: a letter lands twice.
    LandsTwice,
    /// A write's parks are dropped: its letters kept, parking nothing.
    ParkDropped,
    /// A replay that lands leaves its letter in the park mark.
    LandedReplayKeepsPark,
    /// A write's feed parks are dropped: its letters kept, parking no
    /// feed.
    FeedParkDropped,
    /// A replay that lands leaves its letter in its feed's park mark.
    LandedReplayKeepsFeedPark,
    /// A write's claims are cleared as its clears are, the write landing
    /// whether or not they were pending.
    ClaimUnchecked,
    /// An entry a write claims twice is taken as claimed once.
    ClaimedTwiceTaken,
    // ---- the order a write is judged in
    /// It looks for the entries a write claims before all else.
    ClaimsJudgedFirst,
    /// It judges a write's expected length before all else.
    LengthJudgedFirst,
    /// It judges a write's marks before all else, each over the position
    /// it holds.
    PositionsJudgedFirst,
    /// It judges a write's reactor state's version before all else.
    StateJudgedFirst,
    /// It judges a write's letters before all else.
    LettersJudgedFirst,
    /// An import drops each letter's replays.
    ImportDropsReplays,
    /// A letter removed or drained still counts.
    CountsRemoved,
    // ---- export
    /// The export leaves the pending outbox out.
    ExportDropsOutbox,
    /// The export gives a stream's snapshot twice.
    ExportSnapshotTwice,
    /// The export orders the streams by root first.
    ExportStreamsByRoot,
    /// The export gives a stream's pages newest first.
    ExportPagesReversed,
    /// The export gives an edition stream as it reads: main's pages below
    /// its fork too.
    ExportEditionReadsMain,
    /// The export gives positions only on streams holding events (as a
    /// lister of `covers` would).
    ExportPositionsOfEventStreamsOnly,
    /// The export gives a position put back to 0.
    ExportKeepsZeroPositions,
    /// It exports a position without what it says of the wait.
    ExportDropsWaiting,
    /// It exports a wait for a target as the handler's own failure.
    ExportDropsTarget,
    /// The export gives dead letters only about streams holding events.
    ExportLettersOfEventStreamsOnly,
    /// The export gives a stream's letters by component first.
    ExportLettersByComponent,
    /// The export gives a stream's reactors' states before its positions.
    ExportReactorStatesFirst,
    /// The export leaves the reactors' states out.
    ExportDropsReactorStates,
    /// The export reads its pages at one moment and the rest at another.
    ExportTwoMoments,
    // ---- import
    /// An import into a store holding rows answers as if it landed.
    ImportOverNonEmpty,
    /// An import's empty-target fence looks at events only: over a store
    /// holding no event it answers as if it landed.
    ImportFenceEventsOnly,
    /// A refused import lands what came before the refused stream.
    ImportLandsPartly,
    /// An import numbers main's pages itself, so a hole is accepted.
    ImportAcceptsAGap,
    /// An import stamps every page's instant afresh (here: drops it).
    ImportRestampsMeta,
    /// An import refuses any hole, a purge's below its tombstone too.
    ImportStrictlyDense,
    /// An import numbers the pages after a stream's latest tombstone
    /// itself, so a hole above it is accepted.
    ImportAnyHoleAfterTombstone,
    /// An import checks forks against the rows before them, in row order.
    ImportInRowOrder,
    /// An import drops an edition stream with no fork, answering as if it
    /// landed.
    ImportUnforkedEdition,
    /// An import drops the events after an edition's end, answering as if
    /// they landed.
    ImportAfterEnd,
    /// An import drops the suspensions it cannot keep, answering as if
    /// they landed.
    ImportDropsUnkept,
    /// An import drops the positions.
    ImportDropsPositions,
    /// It lands a position without what it says of the wait.
    ImportDropsWaiting,
    /// It lands a wait for a target as the handler's own failure.
    ImportDropsTarget,
    /// An import drops the snapshots.
    ImportDropsSnapshots,
    /// An import drops the dead letters.
    ImportDropsLetters,
    /// An import drops the reactors' states.
    ImportDropsReactorStates,
    /// Its change token does not see an import.
    ImportUnwatched,
    /// An import takes the last of two rows of one key, as a write would.
    ImportKeepsLastDuplicate,
    /// An import drops a snapshot past its stream's head, landing the rest.
    ImportDropsSnapshotPastHead,
}

/// One handle's own bookkeeping (a pair's two handles have one each).
#[derive(Default)]
struct Local {
    /// Commits through this handle.
    commits: AtomicU64,
    /// This handle's own signal, for the push bugs.
    signal: CommitSignal,
    /// Reads of the change token.
    token_reads: AtomicU64,
    /// What this handle committed, for a feed of its own.
    touched: Mutex<Vec<(Cover, bool)>>,
    /// This handle was opened again.
    reopened: std::sync::atomic::AtomicBool,
}

/// What every handle on one broken store shares.
#[derive(Default)]
struct Shared {
    /// Streams an empty append created.
    created: Mutex<Vec<Owned>>,
    /// Every position ever put: (handler, stream).
    positions: Mutex<Vec<(String, Owned)>>,
    /// Every outbox id ever cleared.
    cleared: Mutex<Vec<Uuid>>,
    /// Every stream an `EndEdition` ended.
    ended: Mutex<Vec<Cover>>,
    /// Every stream ever purged.
    #[cfg(feature = "purge")]
    purged_ever: Mutex<Vec<Cover>>,
    /// Streams a feed reports that did not change: refused writes, positions.
    phantoms: Mutex<Vec<Cover>>,
    /// Every letter removed or drained.
    removed: Mutex<Vec<DeadLetter>>,
    /// Every reactor's state, for the bugs that keep them otherwise than
    /// the store underneath: (reactor, stream, state), as the bug keys it.
    states: Mutex<Vec<(String, Owned, Snapshot)>>,
}

/// A stream key that owns its strings.
#[derive(Clone, PartialEq, Debug)]
struct Owned(String, Option<String>, Uuid);

impl Owned {
    fn of(s: StreamRef<'_>) -> Owned {
        Owned(
            s.aggregate.to_string(),
            s.edition.map(str::to_string),
            s.root,
        )
    }
    fn get(&self) -> StreamRef<'_> {
        StreamRef {
            aggregate: &self.0,
            edition: self.1.as_deref(),
            root: self.2,
        }
    }
}

#[derive(Clone)]
struct Broken {
    inner: MemoryStore,
    bug: Bug,
    local: Arc<Local>,
    shared: Arc<Shared>,
}

fn broken(bug: Bug) -> Broken {
    Broken {
        inner: MemoryStore::new(),
        bug,
        local: Arc::default(),
        shared: Arc::default(),
    }
}

fn broken_pair(bug: Bug) -> (Broken, Broken) {
    let a = broken(bug);
    let b = Broken {
        local: Arc::default(),
        ..a.clone()
    };
    (a, b)
}

fn is_fork(page: &EventPage) -> bool {
    angzarr_ports::is_fork(page)
}

fn is_ended(page: &EventPage) -> bool {
    angzarr_ports::is_ended(page)
}

fn main_of(s: StreamRef<'_>) -> StreamRef<'_> {
    StreamRef { edition: None, ..s }
}

impl Broken {
    fn is(&self, bug: Bug) -> bool {
        self.bug == bug
    }

    fn keyed<'a>(&self, s: StreamRef<'a>) -> StreamRef<'a> {
        if self.is(Bug::IgnoresTheEdition) {
            main_of(s)
        } else {
            s
        }
    }

    /// A write's dead letters, as the bug bends them; `with_positions`,
    /// whether the write moves a position.
    async fn bent_letters(
        &self,
        given: &[DeadLetter],
        with_positions: bool,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        let mut letters = given.to_vec();
        match self.bug {
            Bug::LettersDropped if with_positions => letters.clear(),
            Bug::LetterLosesOccurredAt => {
                for letter in &mut letters {
                    letter.letter.occurred_at = None;
                }
            }
            Bug::MalformedLetterDropped => letters.retain(|l| l.key().is_ok()),
            _ => {}
        }
        if self.is(Bug::LetterReplaces) {
            // The kept letter removed first, so the write puts the new one.
            let keys = (letters.iter().map(DeadLetter::key)).collect::<Result<Vec<_>, _>>()?;
            self.inner.remove_dead_letters(&keys).await?;
        }
        Ok(letters)
    }

    /// A write's letter removals, as the bug bends them: removed at once,
    /// before the write is judged, those of `owner`'s or, with
    /// [`Bug::RemovalByIdIgnoresOwner`], those of others too.
    async fn bent_removed(
        &self,
        owner: &str,
        ids: &[LetterId],
    ) -> Result<Vec<LetterId>, StoreError> {
        let early = match self.bug {
            Bug::RemovalByIdUnconditional => true,
            Bug::RemovalByIdIgnoresOwner => false,
            _ => return Ok(ids.to_vec()),
        };
        for id in ids {
            let Some(kept) = self.inner.kept_letter(*id).await? else {
                continue;
            };
            let of = kept.letter.letter.source_component.as_str();
            if early || of != owner {
                let one = [*id];
                let write = Write {
                    removed_letters: &one,
                    ..Write::by(of)
                };
                self.inner.write(write).await?;
            }
        }
        Ok(ids.to_vec())
    }

    /// Every letter kept, with [`Bug::IdsArePositions`] each numbered by
    /// its place in the listing.
    async fn listed(&self) -> Result<Vec<KeptLetter>, StoreError> {
        let mut kept = self.inner.kept_letters(None, usize::MAX).await?;
        if self.is(Bug::IdsArePositions) {
            for (place, kept) in kept.iter_mut().enumerate() {
                kept.id = LetterId(place as u64 + 1);
            }
        }
        Ok(kept)
    }

    /// The letters about `stream`, as a purge must leave them:
    /// read before it, to put back after it.
    #[cfg(feature = "purge")]
    async fn letters_kept(&self, stream: StreamRef<'_>, bug: Bug) -> Vec<DeadLetter> {
        match self.is(bug) {
            true => self.inner.dead_letters(stream).await.unwrap(),
            false => Vec::new(),
        }
    }

    /// Put `letters` back.
    async fn put_back(&self, letters: &[DeadLetter]) -> Result<(), StoreError> {
        for letter in letters {
            self.inner
                .write(Write {
                    dead_letters: std::slice::from_ref(letter),
                    ..Write::by(&letter.letter.source_component)
                })
                .await?;
        }
        Ok(())
    }

    /// `slice` without the history below its fork (a forked stream's own
    /// events alone).
    fn strip_history(mut slice: Slice) -> Slice {
        if let Some(at) = slice.pages.iter().position(is_fork) {
            slice.pages.drain(..at);
        }
        slice
    }

    /// Every stream of edition `name` that holds a row, as `(stream, its
    /// fork's sequence)`.
    async fn edition_streams(&self, name: &str) -> Vec<(Owned, u64)> {
        let mut found = Vec::new();
        for (cover, _) in self.inner.list_streams(None).await.unwrap() {
            if cover.edition.as_deref() != Some(name) {
                continue;
            }
            let s = StreamRef::try_from(&cover).unwrap();
            let pages = self.inner.read(s, 0, None).await.unwrap().pages;
            let at = (pages.iter().find(|p| is_fork(p))).map_or(0, EventPage::plain_sequence);
            found.push((Owned::of(s), at));
        }
        found
    }
}

/// A write as a [`Broken`] store's bug bends it, owning its parts.
struct Bent<'a> {
    /// Whose write it is.
    owner: &'a str,
    /// The stream and the length expected of it, if the write names one.
    stream: Option<(StreamRef<'a>, u64)>,
    pages: Vec<EventPage>,
    positions: Vec<Mark<'a>>,
    outbox: Vec<OutboxEntry>,
    cleared: Vec<angzarr_ports::Uuid>,
    claimed: Vec<angzarr_ports::Uuid>,
    letters: Vec<DeadLetter>,
    removed: Vec<LetterId>,
    parks: Vec<angzarr_ports::Park<'a>>,
    feed_parks: Vec<angzarr_ports::FeedPark<'a>>,
    snapshot: Option<&'a Snapshot>,
    reactor_state: Option<StateWrite<'a>>,
}

impl Bent<'_> {
    /// The write to hand the honest store.
    fn write(&self) -> Write<'_> {
        Write {
            owner: self.owner,
            events: self.stream.map(|(stream, expected)| Append {
                stream,
                expected,
                pages: &self.pages,
                snapshot: self.snapshot,
            }),
            marks: &self.positions,
            outbox: &self.outbox,
            cleared: &self.cleared,
            claimed: &self.claimed,
            dead_letters: &self.letters,
            removed_letters: &self.removed,
            parks: &self.parks,
            feed_parks: &self.feed_parks,
            reactor_state: self.reactor_state,
        }
    }

    /// What a store that took the write would answer: the stream's length
    /// after its pages.
    fn as_if_landed(&self) -> Written {
        let (_, expected) = self.stream.expect("a write to a stream");
        Written {
            next_sequence: Some(expected + self.pages.len() as u64),
        }
    }

    /// Whether the write holds dead letters alone.
    fn letters_only(&self) -> bool {
        self.stream.is_none() && self.positions.is_empty() && self.outbox.is_empty()
    }
}

impl Broken {
    /// A write's clears and claims, as the bug bends them.
    fn bent_clears(
        &self,
        write: &Write<'_>,
    ) -> (Vec<angzarr_ports::Uuid>, Vec<angzarr_ports::Uuid>) {
        match self.bug {
            Bug::ClearedIgnored => (Vec::new(), write.claimed.to_vec()),
            Bug::ClaimedTwiceTaken => {
                let mut claimed = write.claimed.to_vec();
                claimed.dedup();
                (write.cleared.to_vec(), claimed)
            }
            Bug::ClaimUnchecked => ([write.cleared, write.claimed].concat(), Vec::new()),
            _ => (write.cleared.to_vec(), write.claimed.to_vec()),
        }
    }
}

/// Clear `entries` from `store`, each as its origin's.
async fn clear_entries<S: Outbox>(store: &S, entries: &[OutboxEntry]) -> Result<(), StoreError> {
    for entry in entries {
        store.clear(&entry.origin, &[entry.id]).await?;
    }
    Ok(())
}

/// Number `pages` on from `from`, whatever they stated.
fn renumber(pages: &mut [EventPage], from: u64) {
    for (due, page) in (from..).zip(pages) {
        page.sequence = Some(Sequence::at(due));
    }
}

impl Broken {
    /// A write's stream part, as the bug bends it: the stream, the length
    /// expected and the pages to write, or the answer the bug gives at once.
    async fn bent_events<'a>(
        &self,
        append: Append<'a>,
    ) -> Result<ControlFlow<Written, (StreamRef<'a>, u64, Vec<EventPage>)>, StoreError> {
        let stream = self.keyed(append.stream);
        if append.pages.is_empty() {
            match self.bug {
                Bug::EmptyAppendUnchecked => {
                    return Ok(ControlFlow::Break(Written {
                        next_sequence: Some(append.expected),
                    }))
                }
                Bug::EmptyAppendCreates => {
                    self.shared.created.lock().unwrap().push(Owned::of(stream))
                }
                _ => {}
            }
        }
        let mut expected = match self.bug {
            Bug::IgnoresExpected => self.inner.head(stream).await?.next_sequence,
            _ => append.expected,
        };
        let mut pages = append.pages.to_vec();
        if pages.first().is_some_and(is_fork) && stream.edition.is_some() {
            expected = self.bent_fork(stream, expected, &mut pages).await?;
        }
        if self.is(Bug::ChecksThenLands) {
            expected = self
                .checked_then_landed(stream, expected, &mut pages)
                .await?;
        }
        if self.is(Bug::AcceptsAGap) {
            renumber(&mut pages, expected);
        }
        Ok(ControlFlow::Continue((stream, expected, pages)))
    }

    /// [`Bug::ChecksThenLands`]: the expected length checked, an await, and
    /// then the pages renumbered to land at the head as it is by then.
    async fn checked_then_landed(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        pages: &mut [EventPage],
    ) -> Result<u64, StoreError> {
        let head = self.inner.head(stream).await?.next_sequence;
        if head != expected {
            return Err(StoreError::conflict(stream, expected, head));
        }
        YieldOnce(false).await;
        let head = self.inner.head(stream).await?.next_sequence;
        renumber(pages, head);
        Ok(head)
    }

    /// A fork's pages, as the bug bends them: the length now expected.
    async fn bent_fork(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        pages: &mut [EventPage],
    ) -> Result<u64, StoreError> {
        if self.is(Bug::ForkIgnoresParent) {
            pages[0] = contract::created_page(pages[0].plain_sequence());
        }
        let head = self.inner.head(stream).await?.next_sequence;
        let moved = match self.bug {
            Bug::ForkOnlyAtHead if expected < head => {
                return Err(StoreError::conflict(stream, expected, head));
            }
            Bug::ForkMovedToHead => true,
            Bug::ForkAboveHeadAccepted => expected > head,
            _ => false,
        };
        let expected = if moved {
            renumber(pages, head);
            head
        } else {
            expected
        };
        Ok(expected)
    }

    /// The position key `key` is kept under, as the bug bends it.
    fn position_key<'a>(&self, key: PositionKey<'a>) -> PositionKey<'a> {
        match self.bug {
            Bug::PositionIgnoresHandler => PositionKey { handler: "", ..key },
            _ => key,
        }
    }

    /// The rows of `write` another component owns, each landed in a write
    /// of its own owner's.
    async fn take_foreign(&self, write: &Write<'_>) -> Result<(), StoreError> {
        for entry in write.outbox.iter().filter(|e| e.origin != write.owner) {
            self.inner
                .write(Write {
                    outbox: std::slice::from_ref(entry),
                    ..Write::by(&entry.origin)
                })
                .await?;
        }
        let foreign = |l: &&DeadLetter| l.letter.source_component != write.owner;
        for letter in write.dead_letters.iter().filter(foreign) {
            self.put_back(std::slice::from_ref(letter)).await?;
        }
        Ok(())
    }

    /// A write's owner, as the bug bends it.
    fn owner<'a>(&self, owner: &'a str) -> &'a str {
        self.position_key(PositionKey {
            handler: owner,
            stream: StreamRef::main("", angzarr_ports::Uuid::nil()),
        })
        .handler
    }

    /// `owner`'s marks in a write, as the bug bends them; `with_events`,
    /// whether the write names a stream.
    async fn bent_positions<'a>(
        &self,
        owner: &'a str,
        given: &[Mark<'a>],
        with_events: bool,
    ) -> Result<Vec<Mark<'a>>, StoreError> {
        if self.is(Bug::PositionsDropped) && with_events {
            return Ok(Vec::new());
        }
        let mut positions = Vec::new();
        for mark in given {
            let key = self.position_key(PositionKey {
                handler: owner,
                stream: mark.stream,
            });
            let next = match self.bug {
                Bug::PositionNeverLowers => mark.next.max(self.inner.position(key).await?.next),
                _ => mark.next,
            };
            let expected = match self.bug {
                Bug::MarkUnconditional => self.inner.position(key).await?.next,
                _ => mark.expected,
            };
            let waiting = match self.bug {
                Bug::WaitingDropped => None,
                Bug::MoveClearsTheWait if next != expected => None,
                Bug::TargetDropped => target_dropped(&mark.waiting),
                _ => mark.waiting.clone(),
            };
            positions.push(Mark {
                expected,
                next,
                waiting,
                ..*mark
            });
        }
        Ok(positions)
    }

    /// `marks`, each saying why the first of `letters` was kept where the bug
    /// quotes it.
    fn quoting<'a>(&self, mut marks: Vec<Mark<'a>>, letters: &[DeadLetter]) -> Vec<Mark<'a>> {
        if let (Bug::MarkQuotesItsLetter, Some(letter)) = (self.bug, letters.first()) {
            for mark in &mut marks {
                mark.waiting = Some(Waiting::Failed(format!("{:?}", letter.letter.why)));
            }
        }
        marks
    }

    /// A write's outbox entries, as the bug bends them.
    async fn bent_outbox(&self, given: &[OutboxEntry]) -> Result<Vec<OutboxEntry>, StoreError> {
        let mut outbox = given.to_vec();
        match self.bug {
            Bug::ClearedIdsRemembered => {
                let cleared = self.shared.cleared.lock().unwrap().clone();
                outbox.retain(|e| !cleared.contains(&e.id));
            }
            Bug::OutboxKeepsLast => {
                let mut last: Vec<OutboxEntry> = Vec::new();
                for e in outbox {
                    last.retain(|kept| kept.id != e.id);
                    last.push(e);
                }
                clear_entries(&self.inner, &last).await?;
                outbox = last;
            }
            Bug::OutboxDropsEdition => {
                for e in &mut outbox {
                    e.edition = None;
                }
            }
            _ => {}
        }
        Ok(outbox)
    }

    /// The honest store's refusal of `bent`, as the bug bends it: the
    /// refusal, a retry that landed, or the answer the bug gives instead.
    async fn on_refusal(
        &self,
        refused: StoreError,
        bent: &mut Bent<'_>,
    ) -> Result<ControlFlow<Written, Written>, StoreError> {
        self.kept_despite(bent).await?;
        match refused {
            StoreError::Conflict { actual, .. } if self.is(Bug::LastWriterWins) => {
                renumber(&mut bent.pages, actual);
                bent.stream = bent.stream.map(|(stream, _)| (stream, actual));
                Ok(ControlFlow::Continue(self.inner.write(bent.write()).await?))
            }
            StoreError::Conflict { .. } => {
                if let Some(landed) = self.landed_despite(bent) {
                    self.inner.write(landed).await?;
                }
                if let (true, Some((stream, _))) =
                    (self.is(Bug::ChangesReportsRefusedWrite), bent.stream)
                {
                    self.shared.phantoms.lock().unwrap().push(stream.to_cover());
                }
                Err(refused)
            }
            StoreError::EditionEnded { .. } if self.is(Bug::EndedTakesEvents) => {
                Ok(ControlFlow::Break(bent.as_if_landed()))
            }
            StoreError::EditionNotForked { .. } if self.is(Bug::AcceptsUnforkedInput) => {
                Ok(ControlFlow::Break(bent.as_if_landed()))
            }
            StoreError::EditionAlreadyForked { .. } if self.is(Bug::SecondForkAccepted) => {
                Ok(ControlFlow::Break(bent.as_if_landed()))
            }
            refused => Err(refused),
        }
    }

    /// The snapshot or the reactor's state of a refused write, landed
    /// anyway, as the bug says.
    async fn kept_despite(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        if let (Bug::RefusedWriteLandsSnapshot, Some((stream, _)), Some(snapshot)) =
            (self.bug, bent.stream, bent.snapshot)
        {
            contract::put_snapshot(&self.inner, stream, snapshot).await?;
        }
        if self.is(Bug::RefusedWriteLandsReactorState) {
            self.keep_state(bent).await?;
        }
        Ok(())
    }

    /// Whether the bug keeps the reactors' states itself.
    fn keeps_states(&self) -> bool {
        #[cfg(feature = "purge")]
        if matches!(
            self.bug,
            Bug::PurgeTakesOneReactorsState | Bug::PurgeTakesEveryStreamsStates
        ) {
            return true;
        }
        matches!(
            self.bug,
            Bug::RefusedWriteLandsReactorState
                | Bug::ReactorStateIgnoresReactor
                | Bug::ReactorStateIgnoresRoot
                | Bug::ReactorStateIgnoresEdition
                | Bug::ReactorStateNeverDeleted
                | Bug::ForgetTakesEveryReactorsState
                | Bug::EndTakesReactorStates
                | Bug::FailureForgetsState
        )
    }

    /// The reactor and stream a state is kept under, as the bug keys it.
    fn state_key(&self, key: PositionKey<'_>) -> (String, Owned) {
        let (handler, stream) = match self.bug {
            Bug::ReactorStateIgnoresReactor => ("", key.stream),
            Bug::ReactorStateIgnoresRoot => (
                key.handler,
                StreamRef {
                    root: Uuid::nil(),
                    ..key.stream
                },
            ),
            Bug::ReactorStateIgnoresEdition => (key.handler, main_of(key.stream)),
            _ => (key.handler, key.stream),
        };
        (handler.to_string(), Owned::of(stream))
    }

    /// The states the bug keeps itself that `taken` picks, by how many it
    /// picked before, gone.
    fn states_taken(&self, taken: impl Fn(usize, &Owned) -> bool) {
        let mut picked = 0;
        self.shared.states.lock().unwrap().retain(|(_, stream, _)| {
            let takes = taken(picked, stream);
            picked += usize::from(takes);
            !takes
        });
    }

    /// `bent`'s reactor state kept where the bug keeps it, if elsewhere
    /// than the store underneath.
    async fn keep_state(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        let Some(StateWrite { stream, state, .. }) = bent.reactor_state else {
            return Ok(());
        };
        if self.is(Bug::ReactorStateIsTheSnapshot) {
            return contract::put_snapshot(&self.inner, stream, state).await;
        }
        if self.keeps_states() {
            let handler = bent.owner;
            let (handler, stream) = self.state_key(PositionKey { handler, stream });
            let mut states = self.shared.states.lock().unwrap();
            states.retain(|(h, s, _)| (h, s) != (&handler, &stream));
            states.push((handler, stream, state.clone()));
        }
        Ok(())
    }

    /// The reactor's state a write carries, as the bug bends it: dropped,
    /// or landed over whatever version is stored.
    async fn bent_state<'a>(
        &self,
        write: &Write<'a>,
    ) -> Result<Option<StateWrite<'a>>, StoreError> {
        let Some(state) = write.reactor_state else {
            return Ok(None);
        };
        let key = PositionKey {
            handler: write.owner,
            stream: state.stream,
        };
        Ok(match self.bug {
            Bug::ReactorStateDropped => None,
            Bug::ReactorStateNeedsAMark if write.marks.is_empty() => None,
            Bug::ReactorStateUnconditional => Some(StateWrite {
                expected: self.inner.read_reactor_state(key).await?.version,
                ..state
            }),
            _ => Some(state),
        })
    }

    /// The snapshot a write carries, as the bug bends it: dropped, or only
    /// one no lower than the one kept.
    async fn bent_snapshot<'a>(
        &self,
        write: &Write<'a>,
    ) -> Result<Option<&'a Snapshot>, StoreError> {
        let Some((stream, snapshot)) = write.events.and_then(|e| Some((e.stream, e.snapshot?)))
        else {
            return Ok(None);
        };
        let lower = match self.bug {
            Bug::KeepsHighestSnapshot => (self.inner.read_snapshot(stream).await?)
                .is_some_and(|kept| kept.plain_sequence() > snapshot.plain_sequence()),
            _ => false,
        };
        Ok(Some(snapshot).filter(|_| !lower && !self.is(Bug::WriteDropsSnapshot)))
    }

    /// What the bug does to a landed write's rows after it: an event landed
    /// for its snapshot, its reactor state kept elsewhere, its cleared
    /// entries cleared late or too widely.
    async fn rows_after(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        if let (Bug::SnapshotIsAnEvent, Some((stream, _)), Some(_)) =
            (self.bug, bent.stream, bent.snapshot)
        {
            let head = self.inner.head(stream).await?.next_sequence;
            contract::append(&self.inner, stream, head, &[contract::page(head, 0)]).await?;
        }
        self.keep_state(bent).await?;
        if self.is(Bug::ForgetTakesEveryReactorsState) || self.is(Bug::FailureForgetsState) {
            for forgot in bent.positions.iter().filter(|mark| mark.next == 0) {
                self.states_taken(|_, stream| stream.get() == forgot.stream);
            }
        }
        if self.is(Bug::ClearsAfterAdding) {
            self.inner.clear(bent.owner, &bent.cleared).await?;
        }
        if self.is(Bug::ClearsAnyOwners) {
            let pending = self.inner.pending(usize::MAX).await?;
            let any: Vec<OutboxEntry> = (pending.into_iter())
                .filter(|e| bent.cleared.contains(&e.id))
                .collect();
            clear_entries(&self.inner, &any).await?;
        }
        Ok(())
    }

    /// The part of `write` the bug judges before all the rest, judged.
    async fn judged_early(&self, write: &Write<'_>) -> Result<(), StoreError> {
        match self.bug {
            Bug::ClaimsJudgedFirst => self.claims_judged(write).await,
            Bug::LengthJudgedFirst => self.length_judged(write).await,
            Bug::RecordsNeedTheirEdition => self.editions_judged(write).await,
            Bug::PositionsJudgedFirst => self.positions_judged(write).await,
            Bug::StateJudgedFirst => self.state_judged(write).await,
            Bug::EndedRefusesMarks if write.events.is_none() => self.ends_judged(write).await,
            Bug::LettersJudgedFirst => {
                (write.dead_letters.iter()).try_for_each(|letter| letter.key().map(drop))
            }
            _ => Ok(()),
        }
    }

    async fn ends_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        for mark in write.marks {
            let last = self.inner.read(mark.stream, 0, None).await?.pages.pop();
            if last.as_ref().is_some_and(is_ended) {
                return Err(StoreError::edition_ended(mark.stream));
            }
        }
        Ok(())
    }

    async fn claims_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let pending = self.inner.pending(usize::MAX).await?;
        let gone = |id: &&Uuid| !pending.iter().any(|kept| kept.id == **id);
        match write.claimed.iter().find(gone) {
            Some(id) => Err(StoreError::NotPending {
                owner: write.owner.into(),
                id: *id,
            }),
            None => Ok(()),
        }
    }

    async fn length_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let Some(append) = write.events else {
            return Ok(());
        };
        let length = self.inner.head(append.stream).await?.next_sequence;
        if append.expected > length {
            return Err(StoreError::conflict(append.stream, append.expected, length));
        }
        Ok(())
    }

    async fn editions_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let marked = write.marks.iter().map(|mark| mark.stream);
        let kept = write.reactor_state.map(|kept| kept.stream);
        for name in marked.chain(kept).filter_map(|stream| stream.edition) {
            if !self.inner.edition_known(name).await? {
                return Err(StoreError::EditionNotFound { name: name.into() });
            }
        }
        Ok(())
    }

    async fn positions_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        for mark in write.marks {
            let at = PositionKey {
                handler: write.owner,
                stream: mark.stream,
            };
            let actual = self.inner.position(at).await?.next;
            if actual != mark.expected {
                return Err(StoreError::position_moved(
                    write.owner,
                    mark.stream,
                    mark.expected,
                    actual,
                ));
            }
        }
        Ok(())
    }

    async fn state_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let Some(kept) = write.reactor_state else {
            return Ok(());
        };
        let at = PositionKey {
            handler: write.owner,
            stream: kept.stream,
        };
        let actual = self.inner.read_reactor_state(at).await?.version;
        if actual != kept.expected {
            return Err(StoreError::reactor_state_moved(
                write.owner,
                kept.stream,
                kept.expected,
                actual,
            ));
        }
        Ok(())
    }

    /// What of a write refused for a conflict the bug lands anyway.
    fn landed_despite<'a>(&self, bent: &'a Bent<'_>) -> Option<Write<'a>> {
        match self.bug {
            Bug::ConflictLandsPositions => Some(Write::marks(bent.owner, &bent.positions)),
            Bug::ConflictLandsOutbox => Some(Write {
                outbox: &bent.outbox,
                ..Write::by(bent.owner)
            }),
            Bug::ConflictClears => Some(Write {
                cleared: &bent.cleared,
                ..Write::by(bent.owner)
            }),
            Bug::ConflictLandsLetters => Some(Write {
                dead_letters: &bent.letters,
                ..Write::by(bent.owner)
            }),
            _ => None,
        }
    }

    /// Whether the bug is in what it hands to its followers.
    fn hands_over_wrongly(&self) -> bool {
        matches!(
            self.bug,
            Bug::HandsOverNothing
                | Bug::HandsOverNoStart
                | Bug::HandsOverStaleHead
                | Bug::HandsOverRefusals
                | Bug::HandsOverPositions
                | Bug::HandsOverOneStream
        )
    }

    /// `stream` handed to this handle's own followers at `head`.
    fn hands_over(&self, stream: StreamRef<'_>, head: u64) {
        self.local
            .signal
            .wrote(&[Touched::at(stream.to_cover(), head)]);
    }

    /// `bent`, landed or refused, handed over as the bug has it.
    fn hands_over_write(&self, bent: &Bent<'_>) {
        match (self.bug, bent.stream) {
            (Bug::HandsOverStaleHead, Some((stream, expected))) => {
                self.hands_over(stream, expected);
            }
            (Bug::HandsOverNoStart | Bug::HandsOverRefusals, Some((stream, expected))) => {
                self.hands_over(stream, expected + bent.pages.len() as u64);
            }
            (Bug::HandsOverPositions, _) => {
                for mark in &bent.positions {
                    self.hands_over(mark.stream, mark.next);
                }
            }
            _ => {}
        }
    }

    /// The bookkeeping after `bent` landed: its positions put, its commit
    /// counted.
    async fn landed(&self, bent: &Bent<'_>) {
        self.hands_over_write(bent);
        for mark in &bent.positions {
            self.shared
                .positions
                .lock()
                .unwrap()
                .push((bent.owner.to_string(), Owned::of(mark.stream)));
        }
        if bent.stream.is_some() && !bent.pages.is_empty() {
            self.local.commits.fetch_add(1, Ordering::SeqCst);
        }
        if let Some((stream, _)) = bent.stream {
            if !bent.pages.is_empty() {
                self.local
                    .touched
                    .lock()
                    .unwrap()
                    .push((stream.to_cover(), false));
            }
        } else if self.is(Bug::ChangesReportsPositionWrite) {
            for mark in &bent.positions {
                self.shared
                    .phantoms
                    .lock()
                    .unwrap()
                    .push(mark.stream.to_cover());
            }
        }
    }
}

impl EventStore for Broken {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.judged_early(&write).await?;
        let (stream, pages) = match write.events {
            Some(append) => match self.bent_events(append).await? {
                ControlFlow::Break(answer) => return Ok(answer),
                ControlFlow::Continue((stream, expected, pages)) => {
                    (Some((stream, expected)), pages)
                }
            },
            None if self.is(Bug::PositionOnlyDropped) => return Ok(Written::default()),
            None => (None, Vec::new()),
        };
        if self.is(Bug::ForeignRowsTaken) {
            self.take_foreign(&write).await?;
        }
        let owner = self.owner(write.owner);
        let positions = self
            .bent_positions(write.owner, write.marks, stream.is_some())
            .await?;
        let positions = self.quoting(positions, write.dead_letters);
        let outbox = self.bent_outbox(write.outbox).await?;
        let letters = self
            .bent_letters(write.dead_letters, !positions.is_empty())
            .await?;
        let parks = match self.is(Bug::ParkDropped) || letters.len() != write.dead_letters.len() {
            true => Vec::new(),
            false => write.parks.to_vec(),
        };
        let feed_parks =
            match self.is(Bug::FeedParkDropped) || letters.len() != write.dead_letters.len() {
                true => Vec::new(),
                false => write.feed_parks.to_vec(),
            };
        let (outbox, letters) = match self.bug {
            Bug::ForeignRowsTaken => (
                (outbox.into_iter()).filter(|e| e.origin == owner).collect(),
                (letters.into_iter())
                    .filter(|l| l.letter.source_component == owner)
                    .collect(),
            ),
            _ => (outbox, letters),
        };
        let (cleared, claimed) = self.bent_clears(&write);
        let mut bent = Bent {
            owner,
            stream,
            pages,
            positions,
            outbox,
            cleared,
            claimed,
            letters,
            removed: self
                .bent_removed(write.owner, write.removed_letters)
                .await?,
            parks,
            feed_parks,
            snapshot: self.bent_snapshot(&write).await?,
            reactor_state: self.bent_state(&write).await?,
        };
        if self.is(Bug::LetterOnlyDropped) && bent.letters_only() {
            return Ok(Written::default());
        }
        let waited = self.waits().await?;
        let written = match self.inner.write(bent.write()).await {
            Ok(written) => written,
            Err(refused) if self.is(Bug::PushesRefusals) => {
                self.local.signal.notify();
                return Err(refused);
            }
            Err(refused) if self.is(Bug::HandsOverRefusals) => {
                self.hands_over_write(&bent);
                return Err(refused);
            }
            Err(refused) => match self.on_refusal(refused, &mut bent).await? {
                ControlFlow::Break(answer) => return Ok(answer),
                ControlFlow::Continue(written) => written,
            },
        };
        self.landed(&bent).await;
        self.rows_after(&bent).await?;
        self.released(waited).await?;
        if self.is(Bug::PushPerHandle) || self.is(Bug::PushesRefusals) {
            self.local.signal.notify();
        }
        Ok(written)
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let stream = self.keyed(stream);
        let to = if self.is(Bug::IgnoresTo) { None } else { to };
        let mut slice = self.inner.read(stream, from, to).await?;
        if self.is(Bug::AbsentAtOne) && slice.next_sequence == 0 {
            slice.next_sequence = 1;
        }
        if self.is(Bug::ForgetsTheEnd) && slice.pages.is_empty() {
            slice.next_sequence = from;
        }
        let forked_at = (slice.pages.iter().find(|p| is_fork(p))).map(EventPage::plain_sequence);
        if self.is(Bug::UnforkedReadsEmpty) && stream.edition.is_some() && forked_at.is_none() {
            return Ok(Slice::default());
        }
        if let (Bug::ForkSeesMainsLater, Some(at)) = (self.bug, forked_at) {
            let later = self.inner.read(main_of(stream), at, None).await?.pages;
            let after = slice.pages.iter().position(is_fork).unwrap() + 1;
            slice.pages.splice(after..after, later);
        }
        Ok(slice)
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        let mut head = self.read(stream, u64::MAX, None).await?.head();
        if self.is(Bug::HeadFirstInstant) {
            let all = self.read(stream, 0, None).await?;
            head.last_recorded_at = all
                .pages
                .first()
                .and_then(|p| p.meta.as_ref())
                .and_then(|m| m.recorded_at);
        }
        Ok(head)
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        let stream = self.keyed(stream);
        if self.is(Bug::FindsAcrossStreams) {
            let mut found = Vec::new();
            for cover in self.inner.covers(stream.aggregate).await? {
                let other = StreamRef::try_from(&cover)?;
                found.extend(self.inner.find_command(other, command_id).await?);
            }
            return Ok(found);
        }
        let mut found = self.inner.find_command(stream, command_id).await?;
        if self.is(Bug::FactKeyDerived) {
            let all = self.inner.read(stream, 0, None).await?;
            return Ok(all
                .pages
                .into_iter()
                .filter(|p| key_derived(p) == Some(command_id))
                .collect());
        }
        if self.is(Bug::FactsUnindexed) {
            found.retain(|p| !by_fact(p));
        }
        Ok(found)
    }

    /// Its own outbox, as a store keeping one offers it, unless the bug
    /// hides it.
    fn outbox(&self) -> Option<&dyn angzarr_ports::DynOutbox> {
        let offered: &dyn angzarr_ports::DynOutbox = self;
        (!self.is(Bug::OutboxHidden)).then_some(offered)
    }

    /// Its own letters' reads, as a store keeping letters offers them,
    /// unless the bug hides them.
    fn letter_reads(&self) -> Option<&dyn angzarr_ports::DynLetterReads> {
        let offered: &dyn angzarr_ports::DynLetterReads = self;
        (!self.is(Bug::LetterReadsHidden)).then_some(offered)
    }

    async fn probe(&self) -> Result<(), StoreError> {
        if self.is(Bug::ProbeRefused) {
            return Err(StoreError::unwritable(angzarr_ports::Cause::new("x", [])));
        }
        if self.is(Bug::ProbeLeavesAnEvent) {
            let own = contract::main_stream("account", 9);
            contract::append(&self.inner, own, 0, &[contract::page(0, 1)]).await?;
        }
        self.inner.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        let mut covers = self.inner.covers(aggregate).await?;
        if self.is(Bug::EmptyAppendCreates) {
            for s in self.shared.created.lock().unwrap().iter() {
                if s.0 == aggregate {
                    covers.push(s.get().to_cover());
                }
            }
        }
        if self.is(Bug::ListsByRoot) {
            covers.sort_by_key(|c| (c.root.clone().map(|r| r.value), c.edition.clone()));
        }
        Ok(covers)
    }
}

impl SnapshotStore for Broken {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        let own = self.inner.read_snapshot(stream).await?;
        if own.is_none() && self.is(Bug::SnapshotFallsThrough) && stream.edition.is_some() {
            return self.inner.read_snapshot(main_of(stream)).await;
        }
        Ok(own)
    }

    async fn read_reactor_state(&self, key: PositionKey<'_>) -> Result<ReactorState, StoreError> {
        let kept = self.inner.read_reactor_state(key).await?;
        let version = kept.version;
        if self.is(Bug::ReactorStateIsTheSnapshot) {
            let state = self.inner.read_snapshot(key.stream).await?;
            return Ok(ReactorState { version, state });
        }
        if !self.keeps_states() {
            return Ok(kept);
        }
        let (handler, stream) = self.state_key(key);
        let states = self.shared.states.lock().unwrap();
        let kept = states
            .iter()
            .find(|(h, s, _)| (h, s) == (&handler, &stream));
        let state = kept.map(|(_, _, state)| state.clone());
        Ok(ReactorState { version, state })
    }
}

impl PositionStore for Broken {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        self.inner.position(self.position_key(key)).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<angzarr_ports::LetterId>)>, StoreError> {
        let mut listed = self.inner.waiting(handler).await?;
        let puts = self.shared.positions.lock().unwrap().clone();
        for (of, stream) in puts {
            let stream = stream.get();
            let of = PositionKey {
                handler: &of,
                stream,
            };
            let at = self.inner.position(of).await?;
            let stray = match self.bug {
                Bug::WaitingOfAnyHandler => of.handler != handler && at.waiting.is_some(),
                Bug::WaitingListsEveryPosition => of.handler == handler && at.waiting.is_none(),
                _ => false,
            };
            if stray {
                listed.push((stream.to_cover(), at, Vec::new()));
            }
        }
        match self.bug {
            Bug::WaitingMissesTheFirstEvent => listed.retain(|(_, at, _)| at.next > 0),
            Bug::WaitingReversed => listed.reverse(),
            Bug::WaitingHidesLetters => listed.iter_mut().for_each(|(.., l)| l.clear()),
            _ => {}
        }
        Ok(listed)
    }
}

/// What a store said of a handler's wait on a stream, and how many letters
/// parked it.
type Waited = (String, Cover, Position, usize);

impl Broken {
    /// Whether the bug is of what a letter's leaving says of the wait.
    fn bends_releases(&self) -> bool {
        matches!(
            self.bug,
            Bug::ReleaseKeepsTheCode
                | Bug::ReleaseClearsTheWait
                | Bug::AnyLetterReleases
                | Bug::ReleaseAwaitsEveryHandler
                | Bug::ReleaseAwaitsEveryEdition
                | Bug::ReleaseAwaitsEveryAggregate
                | Bug::ReleaseOutranksTheMark
        )
    }

    /// Every stream parked, for whom, before a change: what the bugs of a
    /// release set right, or wrong, after it.
    async fn waits(&self) -> Result<Vec<Waited>, StoreError> {
        let mut waits: Vec<Waited> = Vec::new();
        if !self.bends_releases() {
            return Ok(waits);
        }
        for kept in self.inner.kept_letters(None, usize::MAX).await? {
            let owner = kept.letter.letter.source_component;
            let Some(stream) = kept.parks else { continue };
            if let Some(held) = (waits.iter_mut()).find(|w| w.0 == owner && w.1 == stream) {
                held.3 += 1;
                continue;
            }
            let key = PositionKey {
                handler: &owner,
                stream: StreamRef::try_from(&stream)?,
            };
            let at = self.inner.position(key).await?;
            waits.push((owner, stream, at, 1));
        }
        Ok(waits)
    }

    /// Whether the bug takes a letter kept for one still parking `stream`
    /// for `owner`: another handler's on it, or `owner`'s on its root in
    /// another edition or aggregate.
    async fn awaits_another(&self, owner: &str, stream: StreamRef<'_>) -> Result<bool, StoreError> {
        let kept = self.inner.kept_letters(None, usize::MAX).await?;
        let mut parked = Vec::new();
        for kept in &kept {
            if let Some(parks) = &kept.parks {
                let of = kept.letter.letter.source_component.as_str();
                parked.push((of, StreamRef::try_from(parks)?));
            }
        }
        Ok(parked.into_iter().any(|(of, on)| match self.bug {
            Bug::ReleaseAwaitsEveryHandler => on == stream,
            Bug::ReleaseAwaitsEveryEdition => {
                of == owner && (on.aggregate, on.root) == (stream.aggregate, stream.root)
            }
            Bug::ReleaseAwaitsEveryAggregate => {
                of == owner && (on.edition, on.root) == (stream.edition, stream.root)
            }
            _ => false,
        }))
    }

    /// What the bug leaves beside the position of each stream `waited`
    /// lists, once a change has let letters of it go.
    async fn released(&self, waited: Vec<Waited>) -> Result<(), StoreError> {
        for (owner, cover, before, letters) in waited {
            let stream = StreamRef::try_from(&cover)?;
            let left = self.inner.park_mark(&owner, stream).await?.len();
            let awaits = left == 0 && self.awaits_another(&owner, stream).await?;
            let waiting = match self.bug {
                Bug::ReleaseKeepsTheCode if left == 0 => before.waiting,
                _ if awaits => before.waiting,
                Bug::ReleaseClearsTheWait if left == 0 => None,
                Bug::ReleaseOutranksTheMark if left == 0 => Some(Waiting::Unfinished),
                Bug::AnyLetterReleases if left < letters => Some(Waiting::Unfinished),
                _ => continue,
            };
            let key = PositionKey {
                handler: &owner,
                stream,
            };
            let next = self.inner.position(key).await?.next;
            let marks = [Mark {
                stream,
                expected: next,
                next,
                waiting,
            }];
            self.inner.write(Write::marks(&owner, &marks)).await?;
        }
        Ok(())
    }
}

impl Broken {
    #[cfg(feature = "purge")]
    /// The head a purge of `stream` expecting `expected` is guarded by, as
    /// the bug bends it.
    async fn purge_guard(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        match self.bug {
            Bug::PurgeIgnoresTheHead => Ok(self.inner.head(stream).await?.next_sequence),
            Bug::PurgeGuardsByMain if stream.edition.is_some() => {
                let mains = self.inner.head(main_of(stream)).await?.next_sequence;
                if expected != mains {
                    return Err(StoreError::conflict(stream, expected, mains));
                }
                Ok(self.inner.head(stream).await?.next_sequence)
            }
            _ => Ok(expected),
        }
    }

    /// Each handler's position on `stream`, of those ever put on it.
    #[cfg(feature = "purge")]
    async fn positions_on(&self, stream: StreamRef<'_>) -> Result<Vec<(String, u64)>, StoreError> {
        let puts = self.shared.positions.lock().unwrap().clone();
        let mut found = Vec::new();
        for (handler, s) in puts.iter().filter(|(_, s)| s.get() == stream) {
            let key = PositionKey {
                handler,
                stream: s.get(),
            };
            found.push((handler.clone(), self.inner.position(key).await?.next));
        }
        Ok(found)
    }

    /// Put each handler's position on `stream` back where `positions` say.
    #[cfg(feature = "purge")]
    async fn put_positions(
        &self,
        stream: StreamRef<'_>,
        positions: Vec<(String, u64)>,
    ) -> Result<(), StoreError> {
        for (handler, next) in positions {
            let key = PositionKey {
                handler: &handler,
                stream,
            };
            let expected = self.inner.position(key).await?.next;
            let marks = [Mark {
                stream,
                expected,
                next,
                waiting: None,
            }];
            self.inner.write(Write::marks(&handler, &marks)).await?;
        }
        Ok(())
    }

    #[cfg(feature = "purge")]
    /// What a purge of `stream` refused at head `actual` takes anyway, as
    /// the bug bends it.
    async fn taken_despite_refusal(
        &self,
        stream: StreamRef<'_>,
        actual: u64,
    ) -> Result<(), StoreError> {
        match self.bug {
            Bug::RefusedPurgeTakesLetters => {
                let letters = self.inner.dead_letters(stream).await?;
                let keys: Vec<DeadLetterKey<'_>> =
                    letters.iter().map(|l| l.key().unwrap()).collect();
                self.inner.remove_dead_letters(&keys).await?;
            }
            Bug::RefusedPurgeTakesPositions => {
                let zeroed = self.positions_on(stream).await?;
                let zeroed = zeroed.into_iter().map(|(handler, _)| (handler, 0));
                self.put_positions(stream, zeroed.collect()).await?;
            }
            Bug::RefusedPurgeTakesSnapshot => {
                // Purge at the head found, then put back all but the
                // snapshot: the events and the positions.
                let pages = self.inner.read(stream, 0, None).await?.pages;
                let kept = self.positions_on(stream).await?;
                self.inner.purge(stream, actual).await?;
                (self
                    .inner
                    .write(Write::append(stream.aggregate, stream, 0, &pages)))
                .await?;
                self.put_positions(stream, kept).await?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(feature = "purge")]
impl Purge for Broken {
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        if self.is(Bug::PurgeIsANoOp) {
            return Ok(self.inner.head(stream).await?.next_sequence);
        }
        if self.is(Bug::PurgeUnforkedTakesMain) && stream.edition.is_some() {
            let main = StreamRef::main(stream.aggregate, stream.root);
            let head = self.inner.head(main).await?.next_sequence;
            if head == expected {
                self.inner.purge(main, head).await?;
            }
        }
        let expected = self.purge_guard(stream, expected).await?;
        let snapshot = self.inner.read_snapshot(stream).await?;
        let letters = self.letters_kept(stream, Bug::PurgeKeepsLetters).await;
        let taken = match self.bug {
            Bug::PurgeTakesPositions => self.positions_on(stream).await?,
            _ => Vec::new(),
        };
        if self.is(Bug::EndedRefusesPurge) {
            let read = self.inner.read(stream, 0, None).await?;
            if read.pages.iter().any(angzarr_ports::is_ended) {
                return Err(StoreError::edition_ended(stream));
            }
        }
        let waited = self.waits().await?;
        let deleted = match self.inner.purge(stream, expected).await {
            Err(refused @ StoreError::Conflict { actual, .. }) => {
                self.taken_despite_refusal(stream, actual).await?;
                return Err(refused);
            }
            deleted => deleted?,
        };
        self.shared
            .purged_ever
            .lock()
            .unwrap()
            .push(stream.to_cover());
        self.local
            .touched
            .lock()
            .unwrap()
            .push((stream.to_cover(), true));
        if let (Bug::PurgeKeepsSnapshot, Some(s)) = (self.bug, snapshot) {
            contract::put_snapshot(&self.inner, stream, &s).await?;
        }
        self.put_back(&letters).await?;
        match self.bug {
            Bug::PurgeTakesOneReactorsState => {
                self.states_taken(|picked, on| picked == 0 && on.get() == stream)
            }
            Bug::PurgeTakesEveryStreamsStates => self.states_taken(|_, _| true),
            _ => {}
        }
        let zeroed = taken.into_iter().map(|(handler, _)| (handler, 0));
        self.put_positions(stream, zeroed.collect()).await?;
        self.released(waited).await?;
        Ok(deleted)
    }
}

/// Where purge is not enabled the store underneath refuses and keeps
/// everything; each bug lies about it or changes what it was to keep.
#[cfg(not(feature = "purge"))]
impl Purge for Broken {
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        match self.bug {
            Bug::UnenabledPurgeAnswers => return Ok(0),
            Bug::UnenabledPurgeAppends => {
                let tombstone = [angzarr_ports::tombstone::page(expected)];
                let write = Write::append(stream.aggregate, stream, expected, &tombstone);
                self.inner.write(write).await?;
            }
            Bug::UnenabledPurgeTakesSnapshot => {
                let purged = contract::snapshot(0, "purged");
                contract::put_snapshot(&self.inner, stream, &purged).await?;
            }
            _ => {}
        }
        self.inner.purge(stream, expected).await
    }
}

impl Changes for Broken {
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        if self.is(Bug::ChangesPerHandle) {
            return Ok(ChangeCursor::at(
                1,
                self.local.touched.lock().unwrap().len() as u64,
            ));
        }
        let cursor = self.inner.changes_cursor().await?;
        match (self.is(Bug::ChangesCursorBehind), cursor.parts()) {
            (true, Some((identity, position))) => {
                Ok(ChangeCursor::at(identity, position.saturating_sub(1)))
            }
            _ => Ok(cursor),
        }
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        if self.is(Bug::ChangesPerHandle) {
            return self.own_changes(since, limit).await;
        }
        if self.is(Bug::ChangesLosesStateAtReopen) && self.local.reopened.load(Ordering::SeqCst) {
            return Ok(Changed::Streams {
                changes: Vec::new(),
                next: since.clone(),
            });
        }
        let since = self.as_own(since).await?;
        match self.inner.changed_since(&since, limit).await? {
            Changed::Overflow { next } if self.is(Bug::ChangesEmptyForOld) => {
                Ok(Changed::Streams {
                    changes: Vec::new(),
                    next,
                })
            }
            Changed::Overflow { .. } if self.is(Bug::ChangesRefusesUnknown) => {
                Err(StoreError::transient(angzarr_ports::Cause::new(
                    angzarr_ports::faulty::INJECTED,
                    [],
                )))
            }
            overflow @ Changed::Overflow { .. } => Ok(overflow),
            Changed::Streams { changes, next } => Ok(self.bent_changes(changes, next, limit)),
        }
    }
}

impl Broken {
    /// `since`, as the feed reads it: with [`Bug::ChangesIgnoresIdentity`],
    /// any well-formed cursor is taken as this store's, at its position.
    async fn as_own(&self, since: &ChangeCursor) -> Result<ChangeCursor, StoreError> {
        let own = self.inner.changes_cursor().await?.parts();
        Ok(match (self.bug, since.parts(), own) {
            (Bug::ChangesIgnoresIdentity, Some((_, position)), Some((identity, _))) => {
                ChangeCursor::at(identity, position)
            }
            _ => since.clone(),
        })
    }

    /// A handle's own commits as a feed: what only it wrote.
    async fn own_changes(&self, since: &ChangeCursor, limit: usize) -> Result<Changed, StoreError> {
        let touched = self.local.touched.lock().unwrap().clone();
        let at = match since.parts() {
            Some((1, position)) if position as usize <= touched.len() => position as usize,
            _ => {
                return Ok(Changed::Overflow {
                    next: ChangeCursor::at(1, touched.len() as u64),
                })
            }
        };
        let taken: Vec<_> = touched
            .iter()
            .skip(at)
            .take(limit.max(1))
            .cloned()
            .collect();
        let mut changes: Vec<StreamChange> = Vec::new();
        for (stream, purged) in &taken {
            if changes.iter().any(|c| &c.stream == stream) {
                continue;
            }
            let head = self
                .inner
                .head(StreamRef::try_from(stream)?)
                .await?
                .next_sequence;
            changes.push(StreamChange {
                stream: stream.clone(),
                head,
                purged: *purged,
            });
        }
        Ok(Changed::Streams {
            changes,
            next: ChangeCursor::at(1, (at + taken.len()) as u64),
        })
    }

    /// An honest answer, as the bug bends it.
    fn bent_changes(
        &self,
        mut changes: Vec<StreamChange>,
        mut next: ChangeCursor,
        limit: usize,
    ) -> Changed {
        if self.is(Bug::ChangesMissesWrite) && !changes.is_empty() {
            changes.remove(0);
        }
        if self.is(Bug::ChangesReportsUnchanged) {
            let bogus = StreamRef::main("feed", Uuid::from_bytes([1; 16])).to_cover();
            if !changes.iter().any(|c| c.stream == bogus) {
                changes.push(StreamChange {
                    stream: bogus,
                    head: 1,
                    purged: false,
                });
            }
        }
        if self.is(Bug::ChangesReportsTwice) {
            changes = changes
                .iter()
                .flat_map(|c| [c.clone(), c.clone()])
                .collect();
        }
        #[cfg(feature = "purge")]
        if self.is(Bug::ChangesDropsPurge) {
            changes.retain(|c| !c.purged);
        }
        #[cfg(feature = "purge")]
        if self.is(Bug::ChangesDropsRewrite) {
            for change in &mut changes {
                if change.head > 0 {
                    change.purged = false;
                }
            }
        }
        #[cfg(feature = "purge")]
        if self.is(Bug::ChangesPurgedForever) {
            let purged = self.shared.purged_ever.lock().unwrap();
            for change in &mut changes {
                change.purged |= purged.contains(&change.stream);
            }
        }
        if self.is(Bug::ChangesStaleHead) {
            for change in &mut changes {
                change.head = change.head.saturating_sub(1);
            }
        }
        if self.is(Bug::ChangesMisorders) {
            changes.reverse();
        }
        if self.is(Bug::ChangesMissesEnd) {
            let ended = self.shared.ended.lock().unwrap().clone();
            changes.retain(|change| !ended.contains(&change.stream));
        }
        if self.is(Bug::ChangesReportsRefusedWrite) || self.is(Bug::ChangesReportsPositionWrite) {
            for phantom in self.shared.phantoms.lock().unwrap().iter() {
                if !changes.iter().any(|c| &c.stream == phantom) {
                    changes.push(StreamChange {
                        stream: phantom.clone(),
                        head: 1,
                        purged: false,
                    });
                }
            }
        }
        if let (true, 1, false, Some((identity, position))) = (
            self.is(Bug::ChangesLosesBetweenReads),
            limit,
            changes.is_empty(),
            next.parts(),
        ) {
            next = ChangeCursor::at(identity, position + 1);
        }
        Changed::Streams { changes, next }
    }
}

impl Editions for Broken {
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        let mut listed = self.inner.list_editions().await?;
        if self.is(Bug::ListsOneForkPerEdition) {
            for summary in &mut listed {
                summary.forks.truncate(1);
            }
        }
        Ok(listed)
    }

    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        let streams = self.edition_streams(name).await;
        if streams.is_empty() && self.is(Bug::EndAcceptsUnknown) {
            return Ok(0);
        }
        if self.is(Bug::EndWritesNothing) {
            return Ok(streams.len() as u64);
        }
        let ended = self.inner.end_edition(name, meta).await?;
        if let (Bug::HandsOverOneStream, Some((stream, _))) = (self.bug, streams.first()) {
            let head = self.inner.head(stream.get()).await?.next_sequence;
            self.local.signal.wrote(&[Touched {
                stream: stream.get().to_cover(),
                from: head - 1,
                head,
            }]);
        }
        self.shared
            .ended
            .lock()
            .unwrap()
            .extend(streams.iter().map(|(stream, _)| stream.get().to_cover()));
        match self.bug {
            Bug::EndTakesReactorStates => {
                self.states_taken(|_, _| true);
                Ok(ended)
            }
            Bug::EndCountsEveryStream => Ok(streams.len() as u64),
            _ => Ok(ended),
        }
    }
}

/// A read unit on a [`Broken`] store.
struct BrokenRead {
    inner: MemoryRead,
    store: Broken,
}

impl ReadStore for Broken {
    type Reads<'s> = BrokenRead;

    async fn begin_read(&self) -> Result<BrokenRead, StoreError> {
        Ok(BrokenRead {
            inner: self.inner.begin_read().await?,
            store: self.clone(),
        })
    }
}

impl ReadUnit for BrokenRead {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        if self.store.is(Bug::ReadUnitIsLive) {
            return self.store.covers(aggregate).await;
        }
        self.inner.covers(aggregate).await
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        if self.store.is(Bug::ReadUnitIsLive) {
            return self.store.read(stream, from, to).await;
        }
        match self.inner.read(stream, from, to).await {
            Err(StoreError::UnknownEdition { .. }) if self.store.is(Bug::ReadUnitAnyEdition) => {
                self.store.read(stream, from, to).await
            }
            Ok(slice) if self.store.is(Bug::ReadUnitNoFallThrough) => {
                Ok(Broken::strip_history(slice))
            }
            read => read,
        }
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        if self.store.is(Bug::ReadUnitHeadIsLive) {
            return self.store.head(stream).await;
        }
        ReadUnit::head(&mut self.inner, stream).await
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        if self.store.is(Bug::ReadUnitSnapshotIsLive) {
            return self.store.read_snapshot(stream).await;
        }
        self.inner.read_snapshot(stream).await
    }
}

impl CommitNotify for Broken {
    fn next_commit(&self) -> CommitWait {
        match self.bug {
            Bug::Unpushed | Bug::PushPerHandle | Bug::PushesRefusals => self.local.signal.wait(),
            Bug::PushedAtOnce => {
                let wait = self.local.signal.wait();
                self.local.signal.notify();
                wait
            }
            _ => self.inner.next_commit(),
        }
    }

    fn follow(&self) -> Follower {
        match self.hands_over_wrongly() {
            true => self.local.signal.follow(),
            false => self.inner.follow(),
        }
    }
}

impl Watch for Broken {
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        match self.bug {
            Bug::TokenStandsStill => Ok(ChangeToken::new([0, 0])),
            Bug::TokenChangesOnRead => Ok(ChangeToken::new([
                self.local.token_reads.fetch_add(1, Ordering::SeqCst),
                0,
            ])),
            Bug::OutboxUnwatched | Bug::LettersUnwatched | Bug::ImportUnwatched => {
                Ok(ChangeToken::new([
                    self.local.commits.load(Ordering::SeqCst),
                    0,
                ]))
            }
            Bug::TokenPerHandle => Ok(ChangeToken::new([
                self.local.commits.load(Ordering::SeqCst),
                0,
            ])),
            _ => self.inner.change_token().await,
        }
    }
}

impl ReadUntilTime for Broken {
    async fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: &Timestamp,
    ) -> Result<Slice, StoreError> {
        let mut until = *until;
        if self.is(Bug::UntilTimeExclusive) {
            until.nanos -= 1;
        }
        self.inner.read_until_time(stream, &until).await
    }
}

impl ReadByCorrelation for Broken {
    async fn read_by_correlation(
        &self,
        aggregate: Option<&str>,
        edition: Option<&str>,
        correlation_id: Uuid,
    ) -> Result<Vec<EventBook>, StoreError> {
        let aggregate = if self.is(Bug::CorrelationIgnoresAggregate) {
            None
        } else {
            aggregate
        };
        let edition = if self.is(Bug::CorrelationIgnoresEdition) {
            None
        } else {
            edition
        };
        let books = self
            .inner
            .read_by_correlation(aggregate, edition, correlation_id)
            .await?;
        if !self.is(Bug::CorrelationMissesAncestors) {
            return Ok(books);
        }
        let mut found = Vec::new();
        for book in books {
            if self.in_main_or_own(&book).await? {
                found.push(book);
            }
        }
        Ok(found)
    }
}

impl Broken {
    /// Whether one of `book`'s pages is in its stream's main rows or its
    /// own (at or above its own fork): what a store that looks for a
    /// correlation there alone would find.
    async fn in_main_or_own(&self, book: &EventBook) -> Result<bool, StoreError> {
        let cover = book.cover.clone().expect("a cover");
        let root = angzarr_proto::uuid::Uuid::try_from(cover.root.as_ref().expect("a root"))
            .expect("a root of 16 bytes");
        let stream = StreamRef {
            aggregate: &cover.aggregate,
            root,
            edition: cover.edition.as_deref(),
        };
        let main = StreamRef {
            edition: None,
            ..stream
        };
        let mains = self.inner.read(main, 0, None).await?.pages;
        let timeline = self.inner.read(stream, 0, None).await?.pages;
        let own_from = timeline
            .iter()
            .rposition(angzarr_ports::is_fork)
            .map_or(0, |at| timeline[at].plain_sequence());
        Ok(book
            .pages
            .iter()
            .any(|page| mains.contains(page) || page.plain_sequence() >= own_from))
    }
}

impl ListStreams for Broken {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let aggregate = aggregate.filter(|_| !self.is(Bug::ListStreamsIgnoresAggregate));
        let mut all = self.inner.list_streams(aggregate).await?;
        if self.is(Bug::ListStreamsByRoot) {
            all.sort_by_key(|(c, _)| c.root.clone().map(|r| r.value));
        }
        if self.is(Bug::ListStreamsHeadIsLast) {
            all.iter_mut()
                .for_each(|(_, head)| *head = head.saturating_sub(1));
        }
        Ok(all)
    }
}

impl Processed for Broken {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut listed = self.inner.processed(handler).await?;
        let puts = self.shared.positions.lock().unwrap().clone();
        for (of, stream) in puts {
            let key = PositionKey {
                handler: &of,
                stream: stream.get(),
            };
            let next = self.inner.position(key).await?.next;
            let stray = match self.bug {
                Bug::ProcessedAnyHandler => of != handler && next > 0,
                Bug::ProcessedKeepsZero => of == handler && next == 0,
                _ => false,
            };
            if stray {
                listed.push((stream.get().to_cover(), next));
            }
        }
        if self.is(Bug::ProcessedReversed) {
            listed.reverse();
        }
        Ok(listed)
    }
}

impl Outbox for Broken {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        let mut pending = self.inner.pending(usize::MAX).await?;
        if self.is(Bug::OutboxNewestFirst) {
            pending.reverse();
        }
        if self.is(Bug::OutboxOriginsReversed) {
            // A stable sort: each origin's entries keep their order.
            pending.sort_by(|a, b| b.origin.cmp(&a.origin));
        }
        if self.is(Bug::OutboxLimitTakesNewest) {
            pending.drain(..pending.len().saturating_sub(limit));
        }
        pending.truncate(limit);
        if self.is(Bug::PendingClears) {
            clear_entries(&self.inner, &pending).await?;
        }
        Ok(pending)
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.shared.cleared.lock().unwrap().extend_from_slice(ids);
        if self.is(Bug::ClearsAnyOwners) {
            let pending = self.inner.pending(usize::MAX).await?;
            let any: Vec<OutboxEntry> = (pending.into_iter())
                .filter(|e| ids.contains(&e.id))
                .collect();
            clear_entries(&self.inner, &any).await?;
            return Ok(any.len() as u64);
        }
        self.inner.clear(owner, ids).await
    }
}

impl Broken {
    /// The letter of `id` and the feed mark it is in, if it parks a feed.
    async fn feed_parked(
        &self,
        id: LetterId,
    ) -> Result<Option<(DeadLetter, angzarr_ports::FeedParkMark)>, StoreError> {
        let Some(kept) = self.inner.kept_letter(id).await? else {
            return Ok(None);
        };
        let owner = &kept.letter.letter.source_component;
        let marks = self.inner.feed_park_marks(owner).await?;
        let mark = marks.into_iter().find(|mark| mark.letters.contains(&id));
        Ok(mark.map(|mark| (kept.letter, mark)))
    }
}

impl DeadLetterStore for Broken {
    async fn dead_letters(&self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        let mut letters = match self.bug {
            Bug::LettersFallThrough => self.inner.dead_letters(main_of(stream)).await?,
            Bug::LettersAcrossStreams => {
                let mut every = Vec::new();
                for cover in self.inner.dead_lettered(stream.aggregate).await? {
                    let s = StreamRef::try_from(&cover)?;
                    every.extend(self.inner.dead_letters(s).await?);
                }
                every
            }
            _ => self.inner.dead_letters(stream).await?,
        };
        if self.is(Bug::LettersByComponent) {
            letters.sort_by(|a, b| a.letter.source_component.cmp(&b.letter.source_component));
        }
        Ok(letters)
    }

    async fn dead_letter(&self, key: DeadLetterKey<'_>) -> Result<Option<DeadLetter>, StoreError> {
        if self.is(Bug::LetterKeyIgnoresComponent) {
            let letters = self.inner.dead_letters(key.stream).await?;
            return Ok(letters.into_iter().find(|l| l.at == key.at));
        }
        self.inner.dead_letter(key).await
    }

    async fn dead_lettered(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        if self.is(Bug::DeadLetteredAnyAggregate) {
            let mut every = Vec::new();
            for (cover, _) in self.inner.list_streams(None).await? {
                every.extend(self.inner.dead_lettered(&cover.aggregate).await?);
            }
            for d in ["ledger", "order", "nothing"] {
                every.extend(self.inner.dead_lettered(d).await?);
            }
            every.sort_by(|a, b| {
                let (a, b) = (
                    StreamRef::try_from(a).unwrap(),
                    StreamRef::try_from(b).unwrap(),
                );
                a.cmp(&b)
            });
            every.dedup();
            return Ok(every);
        }
        let streams = self.inner.dead_lettered(aggregate).await?;
        if !self.is(Bug::DeadLetteredRepeats) {
            return Ok(streams);
        }
        let mut repeated = Vec::new();
        for cover in streams {
            let n = self
                .inner
                .dead_letters(StreamRef::try_from(&cover)?)
                .await?
                .len();
            repeated.extend(std::iter::repeat_n(cover, n));
        }
        Ok(repeated)
    }

    async fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        if self.is(Bug::CountsRemoved) {
            let drained = self.inner.drain_dead_letters(stream).await?;
            self.shared.removed.lock().unwrap().extend(drained.clone());
            return Ok(drained);
        }
        match self.bug {
            Bug::DrainKeeps => self.inner.dead_letters(stream).await,
            Bug::DrainTakesTheAggregate => {
                let drained = self.inner.drain_dead_letters(stream).await?;
                for cover in self.inner.dead_lettered(stream.aggregate).await? {
                    self.inner
                        .drain_dead_letters(StreamRef::try_from(&cover)?)
                        .await?;
                }
                Ok(drained)
            }
            _ => {
                let waited = self.waits().await?;
                let drained = self.inner.drain_dead_letters(stream).await?;
                self.released(waited).await?;
                Ok(drained)
            }
        }
    }

    async fn remove_dead_letters(&self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        match self.bug {
            Bug::RemovalIsANoOp => Ok(keys.len() as u64),
            Bug::RemovalCountsKeys => {
                self.inner.remove_dead_letters(keys).await?;
                Ok(keys.len() as u64)
            }
            Bug::CountsRemoved => {
                for key in keys {
                    let letter = self.inner.dead_letter(*key).await?;
                    self.shared.removed.lock().unwrap().extend(letter);
                }
                self.inner.remove_dead_letters(keys).await
            }
            _ => {
                let waited = self.waits().await?;
                let removed = self.inner.remove_dead_letters(keys).await?;
                self.released(waited).await?;
                Ok(removed)
            }
        }
    }

    async fn kept_letters(
        &self,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<KeptLetter>, StoreError> {
        let after = after.filter(|_| !self.is(Bug::KeptLettersIgnoreAfter));
        let listed = self.listed().await?.into_iter();
        Ok(listed
            .filter(|kept| after.is_none_or(|after| kept.id > after))
            .take(limit)
            .collect())
    }

    async fn kept_letter(&self, id: LetterId) -> Result<Option<KeptLetter>, StoreError> {
        Ok(self.listed().await?.into_iter().find(|kept| kept.id == id))
    }

    async fn record_unlanded_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> Result<Unlanded, StoreError> {
        if !self.is(Bug::LandsTwice) {
            return self.inner.record_unlanded_replay(id, replay).await;
        }
        match self.record_replay(id, replay).await? {
            true => Ok(Unlanded::Recorded),
            false => Ok(Unlanded::NoLetter),
        }
    }

    async fn record_replay(&self, id: LetterId, replay: &Replay) -> Result<bool, StoreError> {
        if self.is(Bug::ReplayDropped) {
            return Ok(self.inner.kept_letter(id).await?.is_some());
        }
        let parked = match self.is(Bug::LandedReplayKeepsPark) {
            true => self.inner.kept_letter(id).await?,
            false => None,
        };
        let feed_parked = match self.is(Bug::LandedReplayKeepsFeedPark) {
            true => self.feed_parked(id).await?,
            false => None,
        };
        let waited = self.waits().await?;
        let recorded = self.inner.record_replay(id, replay).await?;
        self.released(waited).await?;
        if let Some((letter, mark)) = feed_parked {
            let parks = [angzarr_ports::FeedPark {
                feed: &mark.feed,
                held: mark.held.as_deref(),
                past: mark.past.as_deref(),
                letter: 0,
            }];
            let write = Write {
                dead_letters: std::slice::from_ref(&letter),
                feed_parks: &parks,
                ..Write::by(&letter.letter.source_component)
            };
            self.inner.write(write).await?;
        }
        if let Some(KeptLetter {
            letter,
            parks: Some(stream),
            ..
        }) = parked
        {
            let parks = [angzarr_ports::Park {
                stream: StreamRef::try_from(&stream)?,
                letter: 0,
            }];
            let write = Write {
                dead_letters: std::slice::from_ref(&letter),
                parks: &parks,
                ..Write::by(&letter.letter.source_component)
            };
            self.inner.write(write).await?;
        }
        Ok(recorded)
    }

    async fn park_mark(
        &self,
        owner: &str,
        stream: StreamRef<'_>,
    ) -> Result<Vec<LetterId>, StoreError> {
        self.inner.park_mark(owner, stream).await
    }

    async fn park_marks(&self, owner: &str) -> Result<Vec<angzarr_ports::ParkMark>, StoreError> {
        self.inner.park_marks(owner).await
    }

    async fn feed_park_marks(
        &self,
        owner: &str,
    ) -> Result<Vec<angzarr_ports::FeedParkMark>, StoreError> {
        self.inner.feed_park_marks(owner).await
    }

    async fn letter_counts(&self) -> Result<LetterCounts, StoreError> {
        if self.is(Bug::CountsReplayed) {
            let kept = self.inner.kept_letters(None, usize::MAX).await?;
            return Ok(LetterCounts::tally(kept.iter().map(|k| &k.letter.letter)));
        }
        let bent = [Bug::CountsBySource, Bug::CountsMainOnly, Bug::CountsRemoved];
        if !bent.contains(&self.bug) {
            return self.inner.letter_counts().await;
        }
        // The checks' letters are all about "order" streams.
        let mut kept = Vec::new();
        for cover in self.inner.dead_lettered("order").await? {
            if cover.edition.is_some() && self.is(Bug::CountsMainOnly) {
                continue;
            }
            kept.extend(
                self.inner
                    .dead_letters(StreamRef::try_from(&cover)?)
                    .await?,
            );
        }
        kept.extend(self.shared.removed.lock().unwrap().iter().cloned());
        let mut counts = LetterCounts::default();
        for mut letter in kept.into_iter().map(|l| l.letter) {
            if self.is(Bug::CountsBySource) {
                letter.payload = Some(Payload::RejectedEvents(EventBook::default()));
            }
            counts.count(&letter);
        }
        Ok(counts)
    }
}

/// The id a store with [`Bug::FactKeyDerived`] keys `page` by: a fact's
/// derivation from its origin's external id, a command's own id.
fn key_derived(page: &EventPage) -> Option<Uuid> {
    match page.meta.as_ref()?.causation.as_ref()? {
        Causation::Fact(cause) => match cause.provenance.as_ref()? {
            fact_cause::Provenance::External(origin) => {
                Uuid::try_from(&external_fact_id(&origin.external_id)).ok()
            }
            fact_cause::Provenance::Produced(_) => Uuid::try_from(cause.fact_id.as_ref()?).ok(),
        },
        Causation::Command(cause) => Uuid::try_from(cause.command_id.as_ref()?).ok(),
        Causation::Event(_) => None,
    }
}

/// Whether a fact produced `page` (its causation's fact arm).
fn by_fact(page: &EventPage) -> bool {
    matches!(
        page.meta.as_ref().and_then(|m| m.causation.as_ref()),
        Some(Causation::Fact(_))
    )
}

/// Yields once, waking itself: an await point inside an export.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            return std::task::Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

/// The stream an exported row is on (`None`: a suspension or an outbox
/// entry).
fn row_stream(row: &ExportRow) -> Option<&Cover> {
    match row {
        ExportRow::Page { stream, .. }
        | ExportRow::Snapshot { stream, .. }
        | ExportRow::Position { stream, .. }
        | ExportRow::ReactorState { stream, .. }
        | ExportRow::DeadLetter { stream, .. } => Some(stream),
        ExportRow::Suspension(_) | ExportRow::Outbox(_) => None,
    }
}

/// `rows` grouped by stream, in their order: each stream's rows, then the
/// outbox's as one last group.
fn by_stream(rows: Vec<ExportRow>) -> Vec<Vec<ExportRow>> {
    let mut groups: Vec<Vec<ExportRow>> = Vec::new();
    for row in rows {
        let same = groups
            .last()
            .and_then(|g| g.last())
            .is_some_and(|last| row_stream(last) == row_stream(&row));
        match groups.last_mut() {
            Some(group) if same => group.push(row),
            _ => groups.push(vec![row]),
        }
    }
    groups
}

/// Whether `stream` holds pages among `rows`.
fn holds_pages(rows: &[ExportRow], stream: &Cover) -> bool {
    rows.iter()
        .any(|r| matches!(r, ExportRow::Page { stream: s, .. } if s == stream))
}

impl Broken {
    /// The honest export, bent by the bug.
    async fn bent_export(&self) -> Result<Vec<ExportRow>, StoreError> {
        let rows = self.inner.export().await?;
        if self.is(Bug::ExportTwoMoments) {
            YieldOnce(false).await;
            let later = self.inner.export().await?;
            let mut mixed: Vec<ExportRow> = rows
                .into_iter()
                .filter(|r| matches!(r, ExportRow::Page { .. }))
                .collect();
            mixed.extend(
                later
                    .into_iter()
                    .filter(|r| !matches!(r, ExportRow::Page { .. })),
            );
            return Ok(mixed);
        }
        let all = rows.clone();
        let mut groups = by_stream(rows);
        for group in &mut groups {
            self.bend_group(group, &all).await?;
        }
        if self.is(Bug::ExportStreamsByRoot) {
            groups.sort_by_key(|g| {
                g.first()
                    .and_then(row_stream)
                    .and_then(|c| c.root.clone())
                    .map(|r| r.value)
            });
        }
        Ok(groups.into_iter().flatten().collect())
    }

    /// One stream's exported rows, as the bug bends them.
    async fn bend_group(
        &self,
        group: &mut Vec<ExportRow>,
        all: &[ExportRow],
    ) -> Result<(), StoreError> {
        let Some(stream) = group.first().and_then(row_stream).cloned() else {
            if self.is(Bug::ExportDropsOutbox) {
                group.clear();
            }
            return Ok(());
        };
        let has_pages = holds_pages(group, &stream);
        match self.bug {
            Bug::ExportSnapshotTwice => {
                if let Some(at) = group
                    .iter()
                    .position(|r| matches!(r, ExportRow::Snapshot { .. }))
                {
                    let again = group[at].clone();
                    group.insert(at, again);
                }
            }
            Bug::ExportPagesReversed => {
                let pages = group
                    .iter()
                    .take_while(|r| matches!(r, ExportRow::Page { .. }))
                    .count();
                group[..pages].reverse();
            }
            Bug::ExportEditionReadsMain if stream.edition.is_some() => {
                let fork = group.iter().find_map(|r| match r {
                    ExportRow::Page { sequence, .. } => Some(*sequence),
                    _ => None,
                });
                let main = Cover {
                    edition: None,
                    ..stream.clone()
                };
                let below: Vec<ExportRow> = all
                    .iter()
                    .filter_map(|r| match r {
                        ExportRow::Page {
                            stream: s,
                            sequence,
                            stored,
                        } if *s == main && fork.is_some_and(|f| *sequence < f) => {
                            Some(ExportRow::Page {
                                stream: stream.clone(),
                                sequence: *sequence,
                                stored: stored.clone(),
                            })
                        }
                        _ => None,
                    })
                    .collect();
                group.splice(0..0, below);
            }
            Bug::ExportPositionsOfEventStreamsOnly if !has_pages => {
                group.retain(|r| !matches!(r, ExportRow::Position { .. }));
            }
            Bug::ExportLettersOfEventStreamsOnly if !has_pages => {
                group.retain(|r| !matches!(r, ExportRow::DeadLetter { .. }));
            }
            Bug::ExportLettersByComponent => {
                let from = group
                    .iter()
                    .position(|r| matches!(r, ExportRow::DeadLetter { .. }))
                    .unwrap_or(group.len());
                group[from..].sort_by(|a, b| match (a, b) {
                    (
                        ExportRow::DeadLetter { component: a, .. },
                        ExportRow::DeadLetter { component: b, .. },
                    ) => a.cmp(b),
                    _ => std::cmp::Ordering::Equal,
                });
            }
            Bug::ExportDropsReactorStates => {
                group.retain(|r| !matches!(r, ExportRow::ReactorState { .. }));
            }
            Bug::ExportReactorStatesFirst => {
                group.sort_by_key(|r| !matches!(r, ExportRow::ReactorState { .. }));
            }
            Bug::ExportDropsWaiting => {
                for row in group {
                    if let ExportRow::Position { position, .. } = row {
                        position.waiting = None;
                    }
                }
            }
            Bug::ExportDropsTarget => {
                for row in group {
                    if let ExportRow::Position { position, .. } = row {
                        position.waiting = target_dropped(&position.waiting);
                    }
                }
            }
            Bug::ExportKeepsZeroPositions => self.zero_positions(group, &stream).await?,
            _ => {}
        }
        Ok(())
    }

    /// Add to `group` the positions on `stream` once put and now 0, after
    /// its other positions.
    async fn zero_positions(
        &self,
        group: &mut Vec<ExportRow>,
        stream: &Cover,
    ) -> Result<(), StoreError> {
        let puts = self.shared.positions.lock().unwrap().clone();
        let at = group
            .iter()
            .rposition(|r| matches!(r, ExportRow::Position { .. }))
            .map_or(group.len(), |i| i + 1);
        for (handler, owned) in puts {
            let key = PositionKey {
                handler: &handler,
                stream: owned.get(),
            };
            if owned.get().to_cover() == *stream && self.inner.position(key).await?.next == 0 {
                group.insert(
                    at,
                    ExportRow::Position {
                        stream: stream.clone(),
                        handler: handler.clone(),
                        position: Position::default(),
                    },
                );
            }
        }
        Ok(())
    }
}

impl Export for Broken {
    fn backend(&self) -> &str {
        self.inner.backend()
    }

    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        self.bent_export().await
    }
}

/// A page row's stream and page.
fn page_row(row: &ImportRow) -> Option<(&Cover, &EventPage)> {
    match row {
        ImportRow::Page { stream, page } => Some((stream, page)),
        _ => None,
    }
}

/// `rows` with each stream's pages from `from(stream's pages)` on
/// renumbered to run on, in row order.
fn renumbered(mut rows: Vec<ImportRow>, from: fn(&[&EventPage]) -> usize) -> Vec<ImportRow> {
    let streams: Vec<Cover> = rows
        .iter()
        .filter_map(|r| page_row(r).map(|(s, _)| s.clone()))
        .collect();
    for stream in streams {
        let pages: Vec<&EventPage> = rows
            .iter()
            .filter_map(page_row)
            .filter(|(s, _)| **s == stream)
            .map(|(_, p)| p)
            .collect();
        let at = from(&pages);
        let Some(start) = pages.get(at).map(|p| p.plain_sequence()) else {
            continue;
        };
        let mut due = start;
        let mut seen = 0;
        for row in &mut rows {
            if let ImportRow::Page { stream: s, page } = row {
                if *s == stream {
                    if seen >= at {
                        page.sequence = Some(Sequence::at(due));
                        due += 1;
                    }
                    seen += 1;
                }
            }
        }
    }
    rows
}

/// Whether any stream's pages, by sequence, hold a hole.
fn holed(rows: &[ImportRow]) -> Option<(Cover, u64, u64)> {
    let mut by: Vec<(Cover, Vec<u64>)> = Vec::new();
    for (stream, page) in rows.iter().filter_map(page_row) {
        match by.iter_mut().find(|(s, _)| s == stream) {
            Some((_, seqs)) => seqs.push(page.plain_sequence()),
            None => by.push((stream.clone(), vec![page.plain_sequence()])),
        }
    }
    by.into_iter().find_map(|(stream, mut seqs)| {
        seqs.sort_unstable();
        seqs.windows(2)
            .find(|w| w[1] != w[0] + 1)
            .map(|w| (stream.clone(), w[0] + 1, w[1]))
    })
}

/// That each position and reactor's state of `rows` is on a stream of main,
/// or of an edition a page of `rows` is in: what
/// ImportRecordsNeedTheirEdition refuses.
fn records_in_editions_held(rows: &[ImportRow]) -> Result<(), StoreError> {
    let held = |name| (rows.iter().filter_map(page_row)).any(|(s, _)| s.edition == name);
    for row in rows {
        if let ImportRow::Position { stream, .. } | ImportRow::ReactorState { stream, .. } = row {
            if let (Some(name), false) = (&stream.edition, held(stream.edition.clone())) {
                return Err(StoreError::EditionNotFound { name: name.clone() });
            }
        }
    }
    Ok(())
}

/// `waiting` without the target it names.
fn target_dropped(waiting: &Option<Waiting>) -> Option<Waiting> {
    (waiting.as_ref()).map(|waiting| Waiting::of(waiting.code(), None))
}

/// `row` with no replay, if it is a letter: what ImportDropsReplays lands.
fn replays_dropped(row: &mut ImportRow) {
    if let ImportRow::DeadLetter(kept) = row {
        kept.replays.clear();
    }
}

impl Broken {
    /// Each position of `rows` waiting on nothing, or on no target.
    fn bend_waits(&self, rows: &mut [ImportRow]) {
        for row in rows {
            if let ImportRow::Position { position, .. } = row {
                position.waiting = match self.bug {
                    Bug::ImportDropsTarget => target_dropped(&position.waiting),
                    _ => None,
                };
            }
        }
    }

    /// The rows as the import bug bends them, or the bug's own refusal.
    fn bent_import(&self, rows: &[ImportRow]) -> Result<Vec<ImportRow>, StoreError> {
        let mut rows = rows.to_vec();
        match self.bug {
            Bug::ImportDropsReplays => rows.iter_mut().for_each(replays_dropped),
            Bug::ImportAcceptsAGap => {
                rows = renumbered(rows, |pages| {
                    if pages.iter().any(|p| angzarr_ports::tombstone::is(p)) {
                        pages.len()
                    } else {
                        0
                    }
                })
            }
            Bug::ImportAnyHoleAfterTombstone => {
                rows = renumbered(rows, |pages| {
                    pages
                        .iter()
                        .rposition(|p| angzarr_ports::tombstone::is(p))
                        .unwrap_or(pages.len())
                })
            }
            Bug::ImportRestampsMeta => {
                for row in &mut rows {
                    if let ImportRow::Page { page, .. } = row {
                        if let Some(meta) = page.meta.as_mut() {
                            meta.recorded_at = None;
                        }
                    }
                }
            }
            Bug::ImportStrictlyDense => {
                if let Some((stream, due, found)) = holed(&rows) {
                    return Err(StoreError::discontinuous(stream, due, found));
                }
            }
            Bug::ImportInRowOrder => {
                let mut seen: Vec<Cover> = Vec::new();
                for (stream, page) in rows.iter().filter_map(page_row) {
                    if let Some(parent) = fork_parent(page) {
                        let parent = Cover {
                            edition: Some(parent.to_string()),
                            ..stream.clone()
                        };
                        if !seen.contains(&parent) {
                            return Err(StoreError::edition_not_forked(parent));
                        }
                    }
                    seen.push(stream.clone());
                }
            }
            Bug::ImportRecordsNeedTheirEdition => records_in_editions_held(&rows)?,
            Bug::ImportUnforkedEdition => {
                let forked: Vec<Cover> = (rows.iter().filter_map(page_row))
                    .filter(|(_, p)| is_fork(p))
                    .map(|(s, _)| s.clone())
                    .collect();
                rows.retain(|r| {
                    page_row(r).is_none_or(|(s, _)| s.edition.is_none() || forked.contains(s))
                });
            }
            Bug::ImportAfterEnd => {
                let ends: Vec<(Cover, u64)> = (rows.iter().filter_map(page_row))
                    .filter(|(_, p)| is_ended(p))
                    .map(|(s, p)| (s.clone(), p.plain_sequence()))
                    .collect();
                rows.retain(|r| {
                    page_row(r).is_none_or(|(s, p)| {
                        angzarr_ports::tombstone::is(p)
                            || !ends
                                .iter()
                                .any(|(e, at)| e == s && p.plain_sequence() > *at)
                    })
                });
            }
            Bug::ImportKeepsLastDuplicate => rows = last_of_each_key(rows),
            Bug::ImportDropsSnapshotPastHead => {
                let heads: Vec<(Cover, u64)> = (rows.iter().filter_map(page_row))
                    .map(|(s, p)| (s.clone(), p.plain_sequence() + 1))
                    .collect();
                rows.retain(|r| match r {
                    ImportRow::Snapshot { stream, snapshot } => {
                        let head = (heads.iter().filter(|(s, _)| s == stream))
                            .map(|(_, h)| *h)
                            .max()
                            .unwrap_or(0);
                        snapshot.sequence.map_or(0, |s| s.sequence) < head
                    }
                    _ => true,
                });
            }
            Bug::ImportDropsPositions => rows.retain(|r| !matches!(r, ImportRow::Position { .. })),
            Bug::ImportDropsWaiting | Bug::ImportDropsTarget => self.bend_waits(&mut rows),
            Bug::ImportDropsSnapshots => rows.retain(|r| !matches!(r, ImportRow::Snapshot { .. })),
            Bug::ImportDropsLetters => rows.retain(|r| !matches!(r, ImportRow::DeadLetter(_))),
            Bug::ImportDropsReactorStates => {
                rows.retain(|r| !matches!(r, ImportRow::ReactorState { .. }))
            }
            Bug::ImportDropsUnkept => rows.retain(|r| !matches!(r, ImportRow::Suspension(_))),
            _ => {}
        }
        Ok(rows)
    }
}

impl Broken {
    /// Whether the store under it holds any event.
    async fn holds_an_event(&self) -> bool {
        (self.inner.export().await.unwrap().iter()).any(|row| matches!(row, ExportRow::Page { .. }))
    }
}

/// `rows` with each snapshot, position and letter key's last row only.
fn last_of_each_key(rows: Vec<ImportRow>) -> Vec<ImportRow> {
    let key = |row: &ImportRow| match row {
        ImportRow::Snapshot { stream, .. } => Some(format!("s{stream:?}")),
        ImportRow::Position {
            stream, handler, ..
        } => Some(format!("p{stream:?}{handler}")),
        ImportRow::ReactorState {
            stream, reactor, ..
        } => Some(format!("r{stream:?}{reactor}")),
        ImportRow::DeadLetter(l) => Some(format!(
            "d{:?}{:?}{}",
            l.letter.stream, l.letter.at, l.letter.letter.source_component
        )),
        ImportRow::Suspension(s) => Some(format!("u{s:?}")),
        ImportRow::Page { .. } => None,
    };
    let keys: Vec<Option<String>> = rows.iter().map(key).collect();
    (rows.into_iter().enumerate())
        .filter(|(i, _)| keys[*i].is_none() || !keys[i + 1..].contains(&keys[*i]))
        .map(|(_, row)| row)
        .collect()
}

/// The parent edition a fork page names.
fn fork_parent(page: &EventPage) -> Option<&str> {
    use angzarr_ports::angzarr_proto::v1::{event_page, meta_event, MetaEvent};
    match &page.body {
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(created)),
        })) => created.parent.as_deref(),
        _ => None,
    }
}

impl Import for Broken {
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let rows = self.bent_import(rows)?;
        match self.inner.import(&rows).await {
            Err(StoreError::ImportTargetNotEmpty) if self.is(Bug::ImportOverNonEmpty) => {
                Ok(Imported::default())
            }
            Err(StoreError::ImportTargetNotEmpty)
                if self.is(Bug::ImportFenceEventsOnly) && !self.holds_an_event().await =>
            {
                Ok(Imported::default())
            }
            Err(refused) if self.is(Bug::ImportLandsPartly) => {
                let mut landed = rows.len();
                while landed > 0 && MemoryStore::new().import(&rows[..landed]).await.is_err() {
                    landed -= 1;
                }
                self.inner.import(&rows[..landed]).await?;
                Err(refused)
            }
            done => done,
        }
    }
}

// ------------------------------------------------------------------ harness

/// Run `check` to its end on a fresh current-thread runtime: `Ok` if it
/// passed, else the panic's message.
fn run<F: Future>(check: F) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    std::panic::catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(check);
    }))
    .map_err(|payload| {
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default()
    })
}

/// Whether `check` CAUGHT the bug: it panicked, and not on a stub.
fn caught<F: Future>(check: F) -> Result<(), String> {
    match run(check) {
        Ok(()) => Err("passed: the check does not catch this bug".to_string()),
        Err(m) if m.contains("not yet implemented") => {
            Err(format!("panicked on a stub, which is no catch: {m}"))
        }
        Err(_) => Ok(()),
    }
}

/// Panic unless `outcome`, a run of `check` on the honest wrapper, passed.
fn honest_passed(check: &str, outcome: Result<(), String>) {
    if let Err(why) = outcome {
        panic!("{check} fails an honest store: {why}");
    }
}

/// Panic unless `outcome`, a run of `check` on a store with `bug`, caught it.
fn bug_caught(check: &str, bug: Bug, outcome: Result<(), String>) {
    if let Err(why) = outcome {
        panic!("{check} on a store that {bug:?}: {why}");
    }
}

/// Require `check` to pass the honest wrapper, then to catch each bug, on
/// a fresh store or pair.
macro_rules! catches {
    ($check:ident, $make:ident, $($bug:ident),+ $(,)?) => {
        // A catch proves something only if the same wrapper with no bug
        // passes the check: otherwise the check fails for the store's own
        // gap, whatever the bug, and no catch counts.
        honest_passed(stringify!($check), run(contract::$check($make(Bug::Honest))));
        $(
            bug_caught(stringify!($check), Bug::$bug, caught(contract::$check($make(Bug::$bug))));
        )+
    };
}

/// Require `Honest` to pass each check.
macro_rules! passes {
    ($make:ident; $($check:ident),+ $(,)?) => {
        $(
            honest_passed(stringify!($check), run(contract::$check($make(Bug::Honest))));
        )+
    };
}

// ------------------------------------------------- base: each check catches

/// Why: the order of judging is proven only if a store with any one part
/// judged ahead of its place is caught, by the section that holds that part.
#[test]
fn the_order_checks_catch_each_part_judged_ahead_of_its_place() {
    catches!(
        a_write_wrong_in_two_ways_is_refused_alike_by_every_store,
        broken,
        LengthJudgedFirst,
        PositionsJudgedFirst,
        StateJudgedFirst,
    );
    catches!(
        a_write_wrong_in_its_claim_and_another_way_is_refused_alike_by_every_store,
        broken,
        ClaimsJudgedFirst,
        LengthJudgedFirst,
        PositionsJudgedFirst,
        StateJudgedFirst,
    );
    catches!(
        a_write_wrong_in_its_letter_and_another_way_is_refused_alike_by_every_store,
        broken,
        LettersJudgedFirst,
    );
}

/// Why: a write may move one stream twice and may not claim one entry
/// twice, and a store judging each part over what it holds has both wrong.
#[test]
fn the_checks_of_one_thing_named_twice_catch_a_store_judging_each_alone() {
    catches!(
        a_second_mark_on_a_stream_is_judged_over_the_first,
        broken,
        PositionsJudgedFirst,
    );
    catches!(
        an_entry_claimed_twice_by_one_write_refuses_it,
        broken,
        ClaimedTwiceTaken,
        ClaimUnchecked,
    );
}

#[test]
fn the_append_checks_catch_a_gap_and_an_unchecked_expected_length() {
    catches!(
        append_checks_the_expected_length_and_continuity,
        broken,
        AcceptsAGap
    );
    catches!(
        append_refuses_a_stale_first_sequence,
        broken,
        IgnoresExpected
    );
}

#[test]
fn the_probe_check_catches_a_sound_store_refusing_it_and_one_that_leaves_something() {
    catches!(
        a_probe_lands_and_leaves_the_store_as_it_was,
        broken,
        ProbeRefused,
        ProbeLeavesAnEvent
    );
}

#[test]
fn the_empty_append_check_catches_one_that_skips_the_check_or_creates() {
    catches!(
        an_empty_append_checks_and_creates_nothing,
        broken,
        EmptyAppendUnchecked,
        EmptyAppendCreates,
        PositionsDropped,
    );
}

#[test]
fn the_read_checks_catch_a_wrong_range_start_or_end() {
    catches!(read_is_bounded_by_from_and_to, broken, IgnoresTo);
    catches!(
        a_read_of_no_such_stream_is_empty_at_zero,
        broken,
        AbsentAtOne
    );
    catches!(
        a_read_past_the_end_is_empty_but_knows_the_end,
        broken,
        ForgetsTheEnd
    );
    catches!(
        head_is_the_next_sequence_and_the_last_recorded_at,
        broken,
        HeadFirstInstant
    );
}

#[test]
fn the_stream_checks_catch_a_lost_edition_and_a_wrong_order() {
    catches!(
        a_stream_is_aggregate_edition_and_root,
        broken,
        IgnoresTheEdition
    );
    catches!(
        covers_orders_main_first_then_by_edition_and_root,
        broken,
        ListsByRoot
    );
}

#[test]
fn the_dedup_checks_catch_lookups_too_wide() {
    catches!(
        find_command_finds_a_commands_events_on_its_stream,
        broken,
        FindsAcrossStreams
    );
    catches!(
        find_command_finds_a_retried_facts_events_by_its_id,
        broken,
        FactsUnindexed
    );
    catches!(
        find_command_finds_a_refusal_fact_on_the_trigger_stream_by_the_refused_id,
        broken,
        FactKeyDerived
    );
}

#[test]
fn the_snapshot_and_position_checks_catch_a_store_that_judges_or_merges() {
    catches!(
        a_store_keeps_the_newest_snapshot_per_stream,
        broken,
        KeepsHighestSnapshot,
        SnapshotIsAnEvent,
    );
    catches!(
        a_position_is_zero_until_put_then_the_last_put,
        broken,
        PositionNeverLowers
    );
    catches!(
        positions_are_per_handler_and_per_stream,
        broken,
        PositionIgnoresHandler
    );
    catches!(
        a_mark_lands_only_over_the_position_it_expects,
        broken,
        MarkUnconditional
    );
    catches!(
        a_writes_marks_are_its_owners_positions,
        broken,
        PositionIgnoresHandler
    );
}

/// Why: a handler's wait lost, misplaced or misread is a stream no start
/// ever carries on with, and nothing else in the store would say so.
#[test]
fn the_waiting_checks_catch_a_wait_lost_misplaced_or_unlisted() {
    catches!(
        a_mark_says_its_root_waits_beside_its_position,
        broken,
        WaitingDropped,
        TargetDropped,
        PositionIgnoresHandler,
    );
    catches!(
        a_slow_copy_cannot_mark_a_root_that_moved,
        broken,
        MarkUnconditional
    );
    catches!(
        a_mark_outlives_a_first_book_that_did_not_reach_the_end,
        broken,
        MoveClearsTheWait
    );
    catches!(
        the_streams_a_handler_waits_on_are_listed_in_stream_order,
        broken,
        WaitingOfAnyHandler,
        WaitingListsEveryPosition,
        WaitingMissesTheFirstEvent,
        WaitingReversed,
    );
    catches!(
        a_failure_at_the_first_event_keeps_the_reactors_state,
        broken,
        FailureForgetsState,
        ReactorStateNeverDeleted,
    );
}

/// Why: when the letters parking a stream go, what is beside the position is
/// all that is left to find it by.
#[test]
fn the_parked_stream_checks_catch_a_release_that_loses_the_stream() {
    catches!(
        a_stream_waited_on_names_the_letters_that_park_it,
        broken,
        WaitingHidesLetters
    );
    catches!(
        a_crash_after_the_last_letter_leaves_does_not_lose_the_root,
        broken,
        ReleaseKeepsTheCode,
        ReleaseClearsTheWait,
        AnyLetterReleases,
    );
    catches!(
        a_handler_is_released_whoever_else_is_parked_on_its_stream,
        broken,
        ReleaseAwaitsEveryHandler,
        ReleaseKeepsTheCode,
    );
    catches!(
        a_stream_is_released_whatever_parks_its_root_elsewhere,
        broken,
        ReleaseAwaitsEveryEdition,
        ReleaseAwaitsEveryAggregate,
        ReleaseKeepsTheCode,
    );
    catches!(
        a_removing_writes_own_mark_is_the_last_word,
        broken,
        ReleaseOutranksTheMark
    );
    catches!(
        a_mark_holds_no_content_of_the_event,
        broken,
        MarkQuotesItsLetter
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_leaves_a_parked_stream_unfinished,
        broken,
        ReleaseKeepsTheCode,
        ReleaseClearsTheWait,
        PurgeTakesPositions,
    );
}

/// Why: a store moved by its file must not leave behind what its handlers
/// wait on.
#[test]
fn the_carried_wait_checks_catch_a_wait_left_behind() {
    catches!(
        export_gives_what_a_handler_waits_on_with_its_position,
        broken,
        ExportDropsWaiting,
        ExportDropsTarget,
        ExportPositionsOfEventStreamsOnly,
    );
    catches!(
        an_import_into_a_store_holding_only_a_wait_at_0_is_refused,
        broken,
        ImportFenceEventsOnly
    );
    catches!(
        an_imported_position_waits_as_it_did,
        broken,
        ImportDropsWaiting,
        ImportDropsTarget,
        ImportDropsPositions,
    );
    catches!(
        export_of_an_import_is_its_rows,
        broken,
        ExportDropsWaiting,
        ImportDropsWaiting,
    );
}

/// Why: a store that lands a write without its snapshot, or a refused
/// write's snapshot without its events, passes every check of the events.
#[test]
fn the_snapshot_in_a_write_checks_catch_one_dropped_or_landed_alone() {
    catches!(
        a_writes_snapshot_lands_with_its_events,
        broken,
        WriteDropsSnapshot
    );
    catches!(
        a_refused_write_leaves_the_earlier_snapshot,
        broken,
        RefusedWriteLandsSnapshot
    );
}

/// Why: a store may keep a reactor's state anywhere but where it is taken
/// for another's: its source stream's snapshot, another reactor's, another
/// root's or another edition's.
#[test]
fn the_reactor_state_checks_catch_a_state_lost_early_or_misplaced() {
    catches!(
        a_reactors_state_lands_with_its_position_and_outbox_or_not_at_all,
        broken,
        ReactorStateDropped,
        RefusedWriteLandsReactorState,
    );
    catches!(
        a_reactors_state_and_its_source_streams_snapshot_never_meet,
        broken,
        ReactorStateIsTheSnapshot,
    );
    catches!(
        two_reactors_on_one_stream_keep_their_own_state,
        broken,
        ReactorStateIgnoresReactor,
    );
    catches!(
        a_reactors_state_is_per_stream_and_edition,
        broken,
        ReactorStateIgnoresRoot,
        ReactorStateIgnoresEdition,
    );
}

/// Why: a state landed only beside a mark is lost by the one answer that
/// marks nothing, a refusal's; one tied to an edition of the store's own
/// is refused the reactor of another store's.
#[test]
fn the_reactor_state_checks_catch_a_state_tied_to_a_mark_or_to_an_edition() {
    catches!(
        a_reactors_state_lands_with_no_mark,
        broken,
        ReactorStateNeedsAMark,
    );
    catches!(
        a_refusals_answer_lands_its_state_with_its_entry_claimed,
        broken,
        ReactorStateNeedsAMark,
        RefusedWriteLandsReactorState,
    );
    catches!(
        a_reactors_state_needs_no_edition_the_store_holds,
        broken,
        RecordsNeedTheirEdition,
        ReactorStateNeedsAMark,
    );
}

/// Why: a store that lands a state over whatever version it holds loses
/// one of two copies' records, or brings back a state removed, and passes
/// every check that writes one state at a time.
#[test]
fn the_reactor_state_checks_catch_a_state_landed_over_one_it_did_not_read() {
    catches!(
        a_reactor_alone_writes_its_state_time_after_time,
        broken,
        ReactorStateDropped,
    );
    catches!(
        two_writers_of_one_state_land_the_first_alone,
        broken,
        ReactorStateUnconditional,
    );
    catches!(
        two_first_states_of_a_reactor_land_the_first_alone,
        broken,
        ReactorStateUnconditional,
    );
    catches!(
        a_state_read_before_a_reset_is_not_put_back_after_it,
        broken,
        ReactorStateUnconditional,
    );
    catches!(
        a_state_in_the_write_that_resets_replaces_the_one_before,
        broken,
        ReactorStateUnconditional,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_state_read_before_a_purge_is_not_put_back_after_it,
        broken,
        ReactorStateUnconditional,
    );
    catches!(
        a_stale_state_refuses_everything_in_its_write,
        broken,
        ReactorStateUnconditional,
    );
}

/// Why: whatever deletes a reactor's position or its stream's history
/// deletes its state, that reactor's and that stream's alone, and what
/// deletes neither deletes none.
#[test]
fn the_reactor_state_checks_catch_a_state_deleted_too_little_or_too_much() {
    catches!(
        a_forgotten_position_takes_its_reactors_state_with_it,
        broken,
        ReactorStateNeverDeleted,
        ForgetTakesEveryReactorsState,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_removes_every_reactors_state_of_its_stream,
        broken,
        ReactorStateNeverDeleted,
        PurgeTakesOneReactorsState,
        PurgeTakesEveryStreamsStates,
        PurgeTakesPositions,
    );
    catches!(
        ending_an_edition_keeps_its_reactors_positions_and_states,
        broken,
        EndTakesReactorStates,
    );
}

/// Why: a state carried to another store under no reactor, twice, over
/// another store's, or not at all, is a reactor going on from another
/// state than its own.
#[test]
fn the_reactor_state_crossing_checks_catch_a_state_lost_or_misplaced() {
    catches!(
        export_gives_each_reactors_state_after_its_streams_positions,
        broken,
        ExportDropsReactorStates,
        ExportReactorStatesFirst,
    );
    catches!(
        an_imported_reactor_state_reads_back,
        broken,
        ImportDropsReactorStates,
    );
    catches!(
        a_reactors_state_crosses_an_export_and_an_import,
        broken,
        ImportDropsReactorStates,
        ExportDropsReactorStates,
    );
    catches!(
        an_import_into_a_store_holding_only_a_reactors_state_is_refused,
        broken,
        ImportFenceEventsOnly,
    );
    catches!(
        an_import_refuses_a_reactors_second_state,
        broken,
        ImportKeepsLastDuplicate,
    );
}

/// Why: an export that leaves out a kind of row reads whole; a store that
/// loses the state exports the same two moments alike.
#[test]
fn the_reactor_state_export_check_catches_a_state_left_out() {
    catches!(export_carries_a_reactors_state, broken, ReactorStateDropped);
}

#[test]
fn the_write_checks_catch_a_split_or_lost_write() {
    catches!(
        a_write_lands_its_events_and_positions_together,
        broken,
        PositionsDropped
    );
    catches!(
        a_refused_write_lands_nothing,
        broken,
        ConflictLandsPositions
    );
    catches!(
        a_position_only_write_is_a_step_with_no_stream,
        broken,
        PositionOnlyDropped
    );
}

/// Why: a store that checks the expected length and lands the write at a
/// later await passes every check that awaits one write before the next,
/// and lands both of two steps that read the stream together.
#[test]
fn the_writes_in_flight_check_catches_a_check_apart_from_its_landing() {
    catches!(
        two_writes_in_flight_at_one_expected_length_land_one,
        broken,
        ChecksThenLands
    );
}

#[test]
fn the_pair_check_catches_a_lost_race_landing() {
    catches!(
        two_writers_racing_on_one_stream_land_one,
        broken_pair,
        LastWriterWins,
        ConflictLandsPositions,
    );
    catches!(
        two_instances_racing_on_one_position_land_one,
        broken_pair,
        MarkUnconditional,
    );
}

#[test]
fn the_purge_checks_catch_what_a_purge_leaves() {
    #[cfg(feature = "purge")]
    catches!(
        a_purge_deletes_a_streams_events_snapshot_and_command_ids,
        broken,
        PurgeKeepsSnapshot,
        PurgeIsANoOp,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_keeps_the_streams_positions,
        broken,
        PurgeTakesPositions
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_deletes_a_snapshot_with_no_events,
        broken,
        PurgeKeepsSnapshot
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purged_stream_continues_after_its_tombstone,
        broken,
        PurgeIsANoOp
    );
    #[cfg(feature = "purge")]
    catches!(
        a_second_purge_keeps_the_first_tombstone,
        broken,
        PurgeIsANoOp
    );
    #[cfg(feature = "purge")]
    catches!(
        an_edition_purge_continues_and_repeats_like_a_mains,
        broken,
        PurgeIsANoOp
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_of_an_unforked_edition_stream_removes_nothing,
        broken,
        PurgeUnforkedTakesMain
    );
}

/// Why: without the `purge` feature the port is visible and must refuse
/// and keep everything (the owner's rule, 2026-12-12): a store that answers
/// as if it purged, or that changes the stream or its snapshot before
/// refusing, fails the check.
#[cfg(not(feature = "purge"))]
#[test]
fn the_not_enabled_check_catches_a_purge_that_answers_or_changes_history() {
    catches!(
        a_purge_is_not_enabled_and_removes_nothing,
        broken,
        UnenabledPurgeAnswers,
        UnenabledPurgeAppends,
        UnenabledPurgeTakesSnapshot,
    );
}

#[test]
fn the_purge_head_checks_catch_an_unguarded_purge() {
    #[cfg(feature = "purge")]
    catches!(
        a_purge_at_the_streams_head_removes_it,
        broken,
        PurgeIsANoOp,
        PurgeKeepsSnapshot,
        PurgeTakesPositions,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_at_a_stale_head_is_a_conflict_and_removes_nothing,
        broken,
        PurgeIgnoresTheHead,
        RefusedPurgeTakesPositions,
        RefusedPurgeTakesSnapshot,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_of_an_absent_stream_is_at_zero,
        broken,
        PurgeIgnoresTheHead,
        PurgeIsANoOp,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_never_takes_the_positions_on_its_stream,
        broken,
        RefusedPurgeTakesPositions,
        PurgeTakesPositions,
        PurgeIgnoresTheHead,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_of_a_forked_stream_is_guarded_by_its_head_as_read,
        broken,
        PurgeGuardsByMain,
        PurgeIgnoresTheHead,
    );
}

#[test]
fn the_read_unit_head_and_snapshot_checks_catch_a_live_unit() {
    catches!(
        a_read_unit_heads_and_snapshots_as_it_began,
        broken_pair,
        ReadUnitHeadIsLive,
        ReadUnitSnapshotIsLive,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began,
        broken_pair,
        ReadUnitHeadIsLive,
        ReadUnitSnapshotIsLive,
    );
}

#[test]
fn the_read_unit_checks_catch_a_live_unit() {
    catches!(
        a_read_unit_sees_the_store_as_it_began,
        broken_pair,
        ReadUnitIsLive
    );
    #[cfg(feature = "purge")]
    catches!(
        a_read_unit_keeps_a_stream_purged_after_it_began,
        broken_pair,
        ReadUnitIsLive
    );
}

#[test]
fn the_fork_checks_catch_a_store_that_breaks_the_fork_rule() {
    catches!(
        an_unforked_edition_stream_reads_as_main,
        broken,
        UnforkedReadsEmpty,
        SnapshotFallsThrough,
    );
    catches!(
        an_edition_stream_takes_only_a_fork_as_its_first_own_event,
        broken,
        AcceptsUnforkedInput,
        SecondForkAccepted,
    );
    catches!(
        a_forked_stream_reads_main_below_its_fork_then_its_own,
        broken,
        ForkSeesMainsLater,
        SnapshotFallsThrough,
        UnforkedReadsEmpty,
    );
}

#[test]
fn the_fork_point_checks_catch_a_store_that_moves_or_refuses_a_stated_fork() {
    catches!(
        a_fork_below_mains_head_lands_at_its_stated_sequence,
        broken,
        ForkOnlyAtHead,
        ForkMovedToHead,
        ForkSeesMainsLater,
    );
    catches!(
        a_fork_above_mains_head_is_a_conflict,
        broken,
        ForkAboveHeadAccepted,
    );
}

/// Why: a store that ties a handler's records to its own editions stops
/// every handler of another store's; one that takes such a record for a fork
/// takes events into an edition nobody made.
#[test]
fn the_record_checks_catch_a_store_that_ties_them_to_its_editions() {
    catches!(
        a_position_needs_no_edition_the_store_holds,
        broken,
        RecordsNeedTheirEdition,
        AcceptsUnforkedInput,
        WaitingDropped,
    );
    catches!(
        a_released_park_needs_no_edition_the_store_holds,
        broken,
        RecordsNeedTheirEdition,
        ReleaseClearsTheWait,
    );
    catches!(
        processed_is_a_handlers_record_in_stream_order,
        broken,
        RecordsNeedTheirEdition,
    );
    catches!(
        records_of_an_edition_not_held_cross_an_export_and_an_import,
        broken,
        ImportRecordsNeedTheirEdition,
        ImportDropsWaiting,
        ImportDropsReactorStates,
    );
}

#[test]
fn the_fork_from_an_edition_checks_catch_a_store_that_forks_from_main_alone() {
    catches!(
        a_stream_forked_from_an_edition_reads_through_its_ancestors,
        broken,
        ForkIgnoresParent,
        ForkSeesMainsLater,
    );
    catches!(
        a_fork_from_an_edition_needs_the_parent_to_hold_the_stream,
        broken,
        ForkIgnoresParent,
        AcceptsUnforkedInput,
    );
}

#[test]
fn the_edition_checks_catch_a_wrong_list_or_end() {
    catches!(
        list_editions_derives_each_edition_from_its_fork_events,
        broken,
        ListsOneForkPerEdition
    );
    catches!(
        ending_an_edition_appends_an_edition_ended_to_each_forked_stream,
        broken,
        EndWritesNothing,
    );
    catches!(
        ending_an_edition_again_ends_only_what_has_not_ended,
        broken,
        EndCountsEveryStream,
    );
    catches!(
        ending_needs_an_edition_that_exists,
        broken,
        EndAcceptsUnknown
    );
    catches!(
        an_ended_stream_takes_no_more_events,
        broken,
        EndedTakesEvents,
        EndedRefusesMarks,
    );
    catches!(
        a_what_if_edition_runs_beside_main_and_leaves_main_untouched,
        broken,
        ForkSeesMainsLater,
        EndWritesNothing,
    );
    #[cfg(feature = "purge")]
    catches!(
        an_ended_stream_is_purged_and_stays_ended,
        broken,
        EndedRefusesPurge,
        EndedTakesEvents,
    );
}

#[test]
fn the_read_unit_edition_checks_catch_a_lax_unit_and_a_wrong_fall_through() {
    catches!(
        a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main,
        broken_pair,
        ReadUnitAnyEdition
    );
    catches!(
        a_read_unit_reads_a_forked_stream_through_to_main,
        broken,
        ReadUnitNoFallThrough
    );
}

#[test]
fn the_watch_checks_catch_a_token_still_restless_or_per_handle() {
    catches!(
        a_change_token_changes_when_its_own_store_commits,
        broken,
        TokenStandsStill,
        TokenChangesOnRead,
    );
    catches!(
        a_change_token_changes_when_another_handle_commits,
        broken_pair,
        TokenPerHandle
    );
}

#[test]
fn the_notify_checks_catch_a_push_missing_early_on_refusals_or_per_handle() {
    catches!(
        a_commit_wakes_a_wait_armed_before_it,
        broken,
        Unpushed,
        PushedAtOnce,
        PushesRefusals,
    );
    catches!(
        a_commit_through_another_handle_wakes_a_wait,
        broken_pair,
        Unpushed,
        PushPerHandle,
    );
}

#[test]
fn the_follow_checks_catch_a_hand_over_missing_stale_partial_or_of_no_event() {
    catches!(
        a_follower_misses_no_commit_after_it_attached,
        broken,
        HandsOverNothing,
        HandsOverNoStart,
        HandsOverStaleHead,
    );
    catches!(
        a_slow_follower_costs_one_entry_for_each_stream_behind,
        broken,
        HandsOverNothing,
        HandsOverNoStart,
        HandsOverStaleHead,
    );
    catches!(
        a_refused_write_is_handed_to_nobody,
        broken,
        HandsOverRefusals
    );
    catches!(
        a_position_saved_is_handed_to_nobody,
        broken,
        HandsOverPositions
    );
    catches!(
        every_stream_an_ended_edition_wrote_is_handed_over,
        broken,
        HandsOverNothing,
        HandsOverOneStream,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_purge_and_an_edition_ended_are_handed_over,
        broken,
        HandsOverNothing,
        HandsOverOneStream,
    );
    catches!(
        a_stream_no_longer_parked_is_handed_over,
        broken,
        HandsOverNothing
    );
    catches!(
        a_released_stream_is_left_unfinished_and_handed_over,
        broken,
        HandsOverNothing,
        ReleaseKeepsTheCode,
        ReleaseClearsTheWait,
    );
    catches!(
        every_stream_imported_is_handed_over,
        broken,
        HandsOverNothing
    );
}

#[test]
fn the_core_read_checks_catch_a_wrong_bound_filter_or_order() {
    catches!(
        read_until_time_is_the_prefix_recorded_by_then,
        broken,
        UntilTimeExclusive
    );
    catches!(
        read_by_correlation_gives_one_book_per_stream,
        broken,
        CorrelationIgnoresAggregate,
        CorrelationIgnoresEdition,
    );
    catches!(
        list_streams_is_every_aggregates_covers_in_order,
        broken,
        ListStreamsByRoot
    );
    catches!(
        list_streams_for_an_aggregate_is_that_aggregates_covers,
        broken,
        ListStreamsIgnoresAggregate
    );
    catches!(
        list_streams_answers_each_streams_head,
        broken,
        ListStreamsHeadIsLast
    );
    catches!(
        processed_is_a_handlers_record_in_stream_order,
        broken,
        ProcessedAnyHandler,
        ProcessedKeepsZero,
        ProcessedReversed,
    );
    #[cfg(feature = "purge")]
    catches!(
        a_handlers_record_outlives_a_purge_until_forgotten,
        broken,
        PurgeTakesPositions,
        ProcessedKeepsZero,
    );
}

/// Ruled 2026-10-31: the outbox promises order within a stream and none
/// across streams, so a store answering another stream's entries first
/// passes.
#[test]
fn the_outbox_check_promises_no_order_across_streams() {
    if let Err(why) = run(contract::the_outbox_drains_each_stream_in_order_and_clears(
        broken(Bug::OutboxOriginsReversed),
    )) {
        panic!("a store answering streams in another order is no bug: {why}");
    }
}

/// Why: a store keeping an outbox that offers none, held as a plain
/// `Store`, has a coordinator refuse every process manager on it (decision
/// 14.118) though it could run them.
#[test]
fn the_outbox_offer_check_catches_a_store_that_offers_none() {
    catches!(a_store_keeping_an_outbox_offers_it, broken, OutboxHidden);
}

/// Why: a store keeping letters that offers no reads of them leaves a
/// runtime holding it as a plain store unable to see a parked stream, so
/// every parked event would be handed again (decision 14.163).
#[test]
fn the_letter_reads_check_catches_a_store_that_offers_none() {
    catches!(
        a_store_keeping_dead_letters_offers_their_reads,
        broken,
        LetterReadsHidden
    );
}

#[test]
fn the_outbox_checks_catch_early_lost_reordered_or_replaced_entries() {
    catches!(
        an_outbox_entry_lands_with_its_write_or_not_at_all,
        broken,
        ConflictLandsOutbox
    );
    catches!(
        a_write_clears_outbox_entries_with_its_own,
        broken,
        ClearedIgnored,
        ConflictClears,
        ConflictLandsOutbox,
        ClearsAfterAdding
    );
    catches!(
        the_outbox_drains_each_stream_in_order_and_clears,
        broken,
        OutboxNewestFirst,
        OutboxLimitTakesNewest,
        ClearsAnyOwners,
    );
    catches!(
        a_write_holding_another_components_entry_is_refused,
        broken,
        ForeignRowsTaken
    );
    catches!(
        a_write_clears_only_its_owners_entries,
        broken,
        ClearsAnyOwners
    );
    catches!(
        a_pending_entry_is_redelivered_until_cleared,
        broken,
        PendingClears
    );
    catches!(
        an_entry_put_again_while_pending_keeps_its_first_message,
        broken,
        OutboxKeepsLast
    );
    catches!(
        a_cleared_id_put_again_is_a_new_pending_entry,
        broken,
        ClearedIdsRemembered
    );
    catches!(
        an_outbox_entry_keeps_its_edition,
        broken,
        OutboxDropsEdition
    );
    catches!(
        an_outbox_write_changes_the_change_token,
        broken,
        OutboxUnwatched
    );
}

// -------------------- and with no bug, every check passes the same wrapper

#[test]
fn an_honest_broken_store_passes_every_check() {
    passes!(broken;
        append_checks_the_expected_length_and_continuity,
        append_refuses_a_stale_first_sequence,
        an_empty_append_checks_and_creates_nothing,
        a_probe_lands_and_leaves_the_store_as_it_was,
        read_is_bounded_by_from_and_to,
        a_read_of_no_such_stream_is_empty_at_zero,
        a_read_past_the_end_is_empty_but_knows_the_end,
        head_is_the_next_sequence_and_the_last_recorded_at,
        a_stream_is_aggregate_edition_and_root,
        covers_orders_main_first_then_by_edition_and_root,
        an_unforked_edition_stream_reads_as_main,
        an_edition_stream_takes_only_a_fork_as_its_first_own_event,
        a_forked_stream_reads_main_below_its_fork_then_its_own,
        a_fork_below_mains_head_lands_at_its_stated_sequence,
        a_fork_above_mains_head_is_a_conflict,
        a_stream_forked_from_an_edition_reads_through_its_ancestors,
        a_fork_from_an_edition_needs_the_parent_to_hold_the_stream,
        find_command_finds_a_commands_events_on_its_stream,
        find_command_finds_a_retried_facts_events_by_its_id,
        find_command_finds_a_refusal_fact_on_the_trigger_stream_by_the_refused_id,
        a_write_lands_its_events_and_positions_together,
        a_refused_write_lands_nothing,
        a_position_only_write_is_a_step_with_no_stream,
        a_store_keeps_the_newest_snapshot_per_stream,
        a_position_is_zero_until_put_then_the_last_put,
        positions_are_per_handler_and_per_stream,
        a_mark_lands_only_over_the_position_it_expects,
        a_writes_marks_are_its_owners_positions,
        list_editions_derives_each_edition_from_its_fork_events,
        ending_an_edition_appends_an_edition_ended_to_each_forked_stream,
        ending_an_edition_again_ends_only_what_has_not_ended,
        ending_needs_an_edition_that_exists,
        an_ended_stream_takes_no_more_events,
        a_position_needs_no_edition_the_store_holds,
        a_what_if_edition_runs_beside_main_and_leaves_main_untouched,
        a_read_unit_reads_a_forked_stream_through_to_main,
        a_change_token_changes_when_its_own_store_commits,
        read_until_time_is_the_prefix_recorded_by_then,
        read_by_correlation_gives_one_book_per_stream,
        list_streams_is_every_aggregates_covers_in_order,
        list_streams_for_an_aggregate_is_that_aggregates_covers,
        list_streams_answers_each_streams_head,
        processed_is_a_handlers_record_in_stream_order,
        an_outbox_entry_lands_with_its_write_or_not_at_all,
        a_write_clears_outbox_entries_with_its_own,
        the_outbox_drains_each_stream_in_order_and_clears,
        a_pending_entry_is_redelivered_until_cleared,
        an_entry_put_again_while_pending_keeps_its_first_message,
        a_cleared_id_put_again_is_a_new_pending_entry,
        an_outbox_entry_keeps_its_edition,
        a_write_holding_another_components_entry_is_refused,
        a_write_clears_only_its_owners_entries,
        a_claimed_entry_is_cleared_and_the_write_lands_only_while_it_is_pending,
        an_outbox_write_changes_the_change_token,
        export_yields_every_row_kind_once,
        export_orders_a_streams_pages_by_sequence_and_streams_as_list_streams,
        export_of_an_edition_stream_holds_only_its_own_rows,
        export_includes_positions_of_a_handler_no_one_names,
        export_includes_dead_letters_about_a_stream_with_no_events,
    );
    #[cfg(feature = "purge")]
    passes!(broken;
        a_purge_deletes_a_streams_events_snapshot_and_command_ids,
        a_purge_keeps_the_streams_positions,
        a_purge_deletes_a_snapshot_with_no_events,
        a_purged_stream_continues_after_its_tombstone,
        a_purge_at_the_streams_head_removes_it,
        a_purge_at_a_stale_head_is_a_conflict_and_removes_nothing,
        a_purge_of_an_absent_stream_is_at_zero,
        a_purge_never_takes_the_positions_on_its_stream,
        a_purge_of_a_forked_stream_is_guarded_by_its_head_as_read,
        a_purge_of_an_unforked_edition_stream_removes_nothing,
        an_edition_purge_continues_and_repeats_like_a_mains,
        a_second_purge_keeps_the_first_tombstone,
        a_handlers_record_outlives_a_purge_until_forgotten,
        a_purge_removes_the_dead_letters_about_its_stream,
        an_ended_stream_is_purged_and_stays_ended,
    );
    passes!(broken_pair;
        export_is_one_moment_while_a_writer_writes,
        two_writers_racing_on_one_stream_land_one,
        a_read_unit_sees_the_store_as_it_began,
        a_read_unit_heads_and_snapshots_as_it_began,
        a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main,
        a_change_token_changes_when_another_handle_commits,
    );
    #[cfg(feature = "purge")]
    passes!(broken_pair;
        a_read_unit_keeps_a_stream_purged_after_it_began,
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began,
    );
}

/// The dead-letter checks pass the honest wrapper too: what the bugs above
/// break, not the wrapper.
#[test]
fn an_honest_broken_store_passes_every_dead_letter_check() {
    passes!(broken;
        a_dead_letter_lands_with_its_write_or_not_at_all,
        a_dead_letter_alone_is_a_write,
        dead_letters_are_read_per_stream_in_key_order,
        a_dead_letter_is_read_by_its_key,
        a_dead_letter_written_again_leaves_the_one_kept,
        dead_letters_are_removed_by_key,
        a_drain_takes_one_streams_dead_letters,
        dead_lettered_lists_an_aggregates_streams_holding_letters,
        a_dead_letter_on_a_malformed_stream_refuses_its_write,
        a_write_holding_another_components_letter_is_refused,
        letter_counts_tally_every_kept_letter_by_receiver_and_sender,
        a_letter_removed_drained_or_raised_again_counts_as_kept,
        dead_letters_written_drained_and_removed_change_the_change_token,
        kept_letters_are_listed_store_wide_in_id_order_and_read_by_id,
        a_letter_raised_again_keeps_its_id_and_a_removed_ones_is_never_given_again,
        a_write_removes_its_owners_letters_by_id_with_its_marks_or_not_at_all,
        a_landed_replay_is_recorded_beside_its_letter_and_stops_it_counting,
        a_park_lands_its_letter_in_its_owners_mark_with_its_write,
        a_landed_replay_or_a_removal_takes_its_letter_out_of_its_mark,
        a_feed_park_lands_its_letter_in_its_owners_feed_mark_with_its_write,
        a_landed_replay_or_a_removal_takes_its_letter_out_of_its_feed_mark,
        a_held_replay_is_decided_in_place_with_its_warnings_and_preview,
        an_unlanded_replay_is_recorded_only_while_no_replay_of_its_letter_landed,
        an_import_keeps_each_letters_id_and_replays_and_new_ids_are_above_them,
    );
}

/// The one-handle read-unit checks catch a unit that is live: it sees what
/// the SAME handle commits after the unit began.
#[test]
fn the_one_handle_read_unit_checks_catch_a_live_unit() {
    catches!(
        a_read_unit_sees_the_store_as_it_began_through_one_handle,
        broken,
        ReadUnitIsLive
    );
    catches!(
        a_read_unit_heads_and_snapshots_as_it_began_through_one_handle,
        broken,
        ReadUnitHeadIsLive,
        ReadUnitSnapshotIsLive,
    );
    catches!(
        a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main_through_one_handle,
        broken,
        ReadUnitAnyEdition
    );
    #[cfg(feature = "purge")]
    catches!(
        a_read_unit_keeps_a_stream_purged_after_it_began_through_one_handle,
        broken,
        ReadUnitIsLive
    );
    #[cfg(feature = "purge")]
    catches!(
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began_through_one_handle,
        broken,
        ReadUnitHeadIsLive,
        ReadUnitSnapshotIsLive,
    );
}

/// Two handles that share nothing, as a single-process store's pair.
fn isolated_pair() -> (MemoryStore, MemoryStore) {
    (MemoryStore::new(), MemoryStore::new())
}

/// The shared-handles capability's checks each fail on handles that share
/// nothing (the bug is the missing capability), and pass on handles that
/// do; the list the macro's sections agree with (`contract::SHARED_HANDLES`)
/// names exactly these.
#[test]
fn the_shared_handles_checks_catch_handles_that_share_nothing() {
    let mut named: Vec<&str> = Vec::new();
    macro_rules! isolated {
        ($($check:ident),+ $(,)?) => {$(
            named.push(stringify!($check));
            honest_passed(
                stringify!($check),
                run(contract::$check({
                    let a = MemoryStore::new();
                    (a.clone(), a)
                })),
            );
            if let Err(why) = caught(contract::$check(isolated_pair())) {
                panic!("{} on handles that share nothing: {why}", stringify!($check));
            }
        )+};
    }
    isolated!(
        two_writers_racing_on_one_stream_land_one,
        two_instances_racing_on_one_position_land_one,
        a_change_token_changes_when_another_handle_commits,
        a_commit_through_another_handle_wakes_a_wait,
        a_read_unit_sees_the_store_as_it_began,
        a_read_unit_heads_and_snapshots_as_it_began,
        a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main,
        export_is_one_moment_while_a_writer_writes,
    );
    #[cfg(feature = "purge")]
    isolated!(
        a_read_unit_keeps_a_stream_purged_after_it_began,
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began,
    );
    let mut listed: Vec<&str> = contract::SHARED_HANDLES.to_vec();
    named.sort_unstable();
    listed.sort_unstable();
    assert_eq!(named, listed);
}

// ============================================== migrations and backups

/// The migrations sections' checks, run against a backend simulated here
/// with a schema (`MemoryStore` has none): a build of four migrations, 1
/// and 2 with no down, 3 and 4 reversible; stores at places of their own,
/// each a ledger and a `MemoryStore` of its data; opens that migrate and
/// back up first. `Sim` gets exactly one thing wrong, its [`MBug`].
mod migrations {
    use super::{caught, run};

    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use angzarr_ports::angzarr_proto::v1::{Cover, EventPage, Snapshot};
    use angzarr_ports::contract::{self, migration_content};
    use angzarr_ports::memory::{BackupSlot, MemoryStore};
    use angzarr_ports::migrate::{latest, plan_run, plan_undo, validate};
    use angzarr_ports::{
        AppliedMigration, Backup, ChangeCursor, Changed, Changes, EventStore, Migration,
        Migrations, Position, PositionKey, PositionStore, Slice, SnapshotStore, StoreError,
        StreamRef, Uuid, Write, Written,
    };
    use prost_types::Timestamp;

    /// What a [`Sim`] gets wrong: one bug each.
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum MBug {
        /// None: every check passes it.
        Honest,
        // ---- an opened store
        /// Its ledger omits its last row.
        LedgerShort,
        /// A run answers every migration as applied again.
        RunReapplies,
        /// A run or undo to a target not in the build does nothing, Ok.
        TakesUnknownTarget,
        /// An undo to the latest reverts the latest.
        UndoAtLatestReverts,
        // ---- backups
        /// A backup shares the store's data, so later writes reach it.
        BackupAliases,
        /// A backup's ledger is empty.
        BackupDropsLedger,
        /// A backup overwrites what is at its target.
        BackupOverwrites,
        /// A backup keeps the change feed of the store it copies, so it
        /// takes that store's cursors as its own.
        BackupKeepsFeed,
        // ---- opens
        /// An open leaves the last pending migration unapplied.
        OpenLeavesOnePending,
        /// An open loses the store's events.
        OpenLosesEvents,
        /// An open rewrites the rows it keeps (their install time).
        OpenRewritesKeptRows,
        /// Two opens at once each apply what is pending (no lock).
        RacingOpensApplyTwice,
        /// An open takes a newer store, as if current.
        OpenTakesNewer,
        /// An open refuses a newer store, but touches its ledger first.
        OpenTouchesNewer,
        /// An open takes a dirty store.
        OpenTakesDirty,
        /// An open takes a store with a changed migration.
        OpenTakesChanged,
        // ---- to a target
        /// An undo answers what it reverted, but keeps the rows.
        UndoKeepsRows,
        /// An undo reverts lowest first.
        UndoLowestFirst,
        /// A run to a target runs to the latest.
        RunToOvershoots,
        /// An undo past an irreversible migration reverts everything.
        UndoTakesIrreversible,
        /// An undo past an irreversible migration reverts the reversible
        /// ones above it, then refuses.
        UndoRevertsBeforeRefusing,
        // ---- backups before changes
        /// An open with migrations pending takes no backup.
        NoBackupOnOpen,
        /// An open backs up after migrating, not before.
        BackupAfterMigrating,
        /// Every open takes a backup, nothing pending or not.
        BackupEveryOpen,
        /// A refused open takes a backup.
        RefusedOpenBacksUp,
        /// An undo takes no backup.
        UndoNoBackup,
        /// A refused undo takes a backup.
        RefusedUndoBacksUp,
    }

    /// The simulated build: 1 and 2 with no down, 3 and 4 reversible.
    fn build() -> Vec<Migration> {
        (1..=4)
            .map(|version| Migration {
                version,
                description: format!("step {version}"),
                checksum: vec![version as u8],
                reversible: version >= 3,
            })
            .collect()
    }

    /// One store's place.
    #[derive(Default)]
    struct Db {
        /// Whether anything is there.
        filled: bool,
        ledger: Vec<AppliedMigration>,
        data: MemoryStore,
        /// The places of the backups taken of it, oldest first.
        backups: Vec<usize>,
        /// The change feed its cursors name, when not its own place's:
        /// the store's a backup kept ([`MBug::BackupKeepsFeed`]).
        feed: Option<u64>,
    }

    /// The simulated backend: its places, and a clock for install times.
    #[derive(Clone)]
    struct Sim {
        bug: MBug,
        dbs: Arc<Mutex<Vec<Db>>>,
        clock: Arc<AtomicI64>,
        /// Opens so far.
        opens: Arc<AtomicU64>,
    }

    fn sim(bug: MBug) -> Sim {
        Sim {
            bug,
            dbs: Arc::default(),
            clock: Arc::default(),
            opens: Arc::default(),
        }
    }

    impl Sim {
        fn is(&self, bug: MBug) -> bool {
            self.bug == bug
        }

        fn with<T>(&self, f: impl FnOnce(&mut Vec<Db>) -> T) -> T {
            f(&mut self.dbs.lock().unwrap_or_else(|p| p.into_inner()))
        }

        /// A row for `version` of the build, installed now.
        fn row(&self, version: u64) -> AppliedMigration {
            let m = build().into_iter().find(|m| m.version == version);
            let (description, checksum) = m.map_or_else(
                || (format!("step {version}"), vec![version as u8]),
                |m| (m.description, m.checksum),
            );
            AppliedMigration {
                version,
                description,
                checksum,
                success: true,
                installed_on: Timestamp {
                    seconds: self.clock.fetch_add(1, Ordering::Relaxed),
                    nanos: 0,
                },
                execution_time: Duration::from_millis(1),
            }
        }

        /// A new place holding `ledger` and the suite's content.
        async fn make(&self, ledger: Vec<AppliedMigration>) -> usize {
            let data = MemoryStore::new();
            let (stream, pages) = migration_content();
            contract::append(&data, stream, 0, &pages).await.unwrap();
            self.with(|dbs| {
                dbs.push(Db {
                    filled: true,
                    ledger,
                    data,
                    backups: Vec::new(),
                    feed: None,
                });
                dbs.len() - 1
            })
        }

        fn ledger_at(&self, at: usize) -> Vec<AppliedMigration> {
            self.with(|dbs| dbs[at].ledger.clone())
        }

        fn data_at(&self, at: usize) -> MemoryStore {
            self.with(|dbs| dbs[at].data.clone())
        }

        /// The change feed the cursors of the store at `at` name: its
        /// place's own, unless a backup kept another's.
        fn feed_of(&self, at: usize) -> u64 {
            self.with(|dbs| dbs[at].feed.unwrap_or(at as u64 + 1))
        }

        /// Copy the store at `at` to `target`, as [`Backup`] does.
        async fn copy(&self, at: usize, target: usize) -> Result<(), StoreError> {
            let occupied = self.with(|dbs| dbs[target].filled);
            if occupied && !self.is(MBug::BackupOverwrites) {
                return Err(StoreError::BackupExists {
                    target: target.to_string(),
                });
            }
            let source = self.data_at(at);
            let data = if self.is(MBug::BackupAliases) {
                source
            } else {
                let slot = BackupSlot::new();
                source.backup(&slot).await?;
                slot.store().expect("the slot holds the copy")
            };
            let ledger = if self.is(MBug::BackupDropsLedger) {
                Vec::new()
            } else {
                self.ledger_at(at)
            };
            let feed = self.is(MBug::BackupKeepsFeed).then(|| self.feed_of(at));
            self.with(|dbs| {
                dbs[target] = Db {
                    filled: true,
                    ledger,
                    data,
                    backups: Vec::new(),
                    feed,
                }
            });
            Ok(())
        }

        /// A backup of the store at `at` beside it, before its schema
        /// changes.
        async fn back_up(&self, at: usize) {
            let target = self.vacant_place();
            self.copy(at, target).await.expect("a vacant place");
            self.with(|dbs| dbs[at].backups.push(target));
        }

        fn vacant_place(&self) -> usize {
            self.with(|dbs| {
                dbs.push(Db::default());
                dbs.len() - 1
            })
        }

        /// The open: validate, back up if anything is pending, run to the
        /// latest.
        async fn open_at(&self, at: usize) -> Result<SimStore, StoreError> {
            let build = build();
            let ledger = self.ledger_at(at);
            let refusal = match validate(&build, &ledger) {
                Err(StoreError::NewerThanBuild { .. }) if self.is(MBug::OpenTakesNewer) => None,
                Err(StoreError::MigrationFailed { .. }) if self.is(MBug::OpenTakesDirty) => None,
                Err(StoreError::MigrationChanged { .. }) if self.is(MBug::OpenTakesChanged) => None,
                Err(e) => Some(e),
                Ok(()) => None,
            };
            if let Some(e) = refusal {
                if self.is(MBug::OpenTouchesNewer) {
                    self.with(|dbs| dbs[at].ledger[0].installed_on.nanos += 1);
                }
                if self.is(MBug::RefusedOpenBacksUp) {
                    self.back_up(at).await;
                }
                return Err(e);
            }
            // Each open waits once more than the last before it writes, so
            // two at once finish on different polls; without the lock
            // (the bug) both have read the ledger before either writes.
            let opens = self.opens.fetch_add(1, Ordering::Relaxed);
            for _ in 0..=opens {
                tokio::task::yield_now().await;
            }
            let ledger = if self.is(MBug::RacingOpensApplyTwice) {
                ledger
            } else {
                self.ledger_at(at)
            };
            let pending: Vec<u64> = build
                .iter()
                .map(|m| m.version)
                .filter(|v| !ledger.iter().any(|r| r.version == *v))
                .collect();
            let backing = (!pending.is_empty() && !self.is(MBug::NoBackupOnOpen))
                || self.is(MBug::BackupEveryOpen);
            if backing && !self.is(MBug::BackupAfterMigrating) {
                self.back_up(at).await;
            }
            let mut applying = pending.clone();
            if self.is(MBug::OpenLeavesOnePending) {
                applying.pop();
            }
            let rows: Vec<AppliedMigration> = applying.iter().map(|v| self.row(*v)).collect();
            let racing = self.is(MBug::RacingOpensApplyTwice);
            let rewrite = self.is(MBug::OpenRewritesKeptRows) && !pending.is_empty();
            self.with(|dbs| {
                let db = &mut dbs[at];
                if rewrite {
                    for row in &mut db.ledger {
                        row.installed_on.nanos += 1;
                    }
                }
                for row in rows {
                    // With the lock a second migrator finds it applied.
                    if racing || !db.ledger.iter().any(|r| r.version == row.version) {
                        db.ledger.push(row);
                    }
                }
                db.ledger.sort_by_key(|r| r.version);
            });
            if backing && self.is(MBug::BackupAfterMigrating) {
                self.back_up(at).await;
            }
            if self.is(MBug::OpenLosesEvents) && !pending.is_empty() {
                self.with(|dbs| dbs[at].data = MemoryStore::new());
            }
            Ok(SimStore {
                sim: self.clone(),
                at,
                data: self.data_at(at),
            })
        }
    }

    /// A store opened on a [`Sim`].
    struct SimStore {
        sim: Sim,
        at: usize,
        data: MemoryStore,
    }

    impl EventStore for SimStore {
        async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
            self.data.write(write).await
        }

        async fn read(
            &self,
            stream: StreamRef<'_>,
            from: u64,
            to: Option<u64>,
        ) -> Result<Slice, StoreError> {
            self.data.read(stream, from, to).await
        }

        async fn find_command(
            &self,
            stream: StreamRef<'_>,
            command_id: Uuid,
        ) -> Result<Vec<EventPage>, StoreError> {
            self.data.find_command(stream, command_id).await
        }

        async fn probe(&self) -> Result<(), StoreError> {
            self.data.probe().await
        }

        async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
            self.data.covers(aggregate).await
        }
    }

    impl SnapshotStore for SimStore {
        async fn read_snapshot(
            &self,
            stream: StreamRef<'_>,
        ) -> Result<Option<Snapshot>, StoreError> {
            self.data.read_snapshot(stream).await
        }

        async fn read_reactor_state(
            &self,
            key: PositionKey<'_>,
        ) -> Result<angzarr_ports::ReactorState, StoreError> {
            self.data.read_reactor_state(key).await
        }
    }

    impl PositionStore for SimStore {
        async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
            self.data.position(key).await
        }

        async fn waiting(
            &self,
            handler: &str,
        ) -> Result<Vec<(Cover, Position, Vec<angzarr_ports::LetterId>)>, StoreError> {
            self.data.waiting(handler).await
        }
    }

    impl Migrations for SimStore {
        fn migrations(&self) -> Vec<Migration> {
            build()
        }

        async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
            let mut ledger = self.sim.ledger_at(self.at);
            if self.sim.is(MBug::LedgerShort) {
                ledger.pop();
            }
            Ok(ledger)
        }

        async fn run_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
            let build = build();
            let ledger = self.sim.ledger_at(self.at);
            let goal = if self.sim.is(MBug::RunToOvershoots) {
                latest(&build)
            } else {
                target
            };
            let planned = match plan_run(&build, &ledger, goal) {
                Err(StoreError::MigrationUnknown { .. })
                    if self.sim.is(MBug::TakesUnknownTarget) =>
                {
                    return Ok(Vec::new())
                }
                planned => planned?,
            };
            if self.sim.is(MBug::RunReapplies) {
                return Ok(ledger);
            }
            let rows: Vec<AppliedMigration> = planned.iter().map(|v| self.sim.row(*v)).collect();
            self.sim.with(|dbs| {
                dbs[self.at].ledger.extend(rows.iter().cloned());
                dbs[self.at].ledger.sort_by_key(|r| r.version);
            });
            Ok(rows)
        }

        async fn undo_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
            let build = build();
            let ledger = self.sim.ledger_at(self.at);
            if self.sim.is(MBug::UndoAtLatestReverts) && target == latest(&build) {
                let row = self.sim.with(|dbs| dbs[self.at].ledger.pop());
                return Ok(row.into_iter().collect());
            }
            let above = |t: u64| -> Vec<u64> {
                let mut v: Vec<u64> = ledger
                    .iter()
                    .map(|r| r.version)
                    .filter(|v| *v > t)
                    .collect();
                v.sort_unstable_by(|a, b| b.cmp(a));
                v
            };
            let planned = match plan_undo(&build, &ledger, target) {
                Err(StoreError::MigrationUnknown { .. })
                    if self.sim.is(MBug::TakesUnknownTarget) =>
                {
                    return Ok(Vec::new())
                }
                Err(StoreError::MigrationIrreversible { .. })
                    if self.sim.is(MBug::UndoTakesIrreversible) =>
                {
                    above(target)
                }
                Err(e @ StoreError::MigrationIrreversible { .. }) => {
                    if self.sim.is(MBug::RefusedUndoBacksUp) {
                        self.sim.back_up(self.at).await;
                    }
                    if self.sim.is(MBug::UndoRevertsBeforeRefusing) {
                        let reversible: Vec<u64> = build
                            .iter()
                            .filter(|m| m.reversible)
                            .map(|m| m.version)
                            .collect();
                        self.sim.with(|dbs| {
                            dbs[self.at]
                                .ledger
                                .retain(|r| !reversible.contains(&r.version))
                        });
                    }
                    return Err(e);
                }
                planned => planned?,
            };
            if !planned.is_empty() && !self.sim.is(MBug::UndoNoBackup) {
                self.sim.back_up(self.at).await;
            }
            let mut undone: Vec<AppliedMigration> = planned
                .iter()
                .filter_map(|v| ledger.iter().find(|r| r.version == *v).cloned())
                .collect();
            if self.sim.is(MBug::UndoLowestFirst) {
                undone.reverse();
            }
            if !self.sim.is(MBug::UndoKeepsRows) {
                self.sim.with(|dbs| {
                    dbs[self.at]
                        .ledger
                        .retain(|r| !planned.contains(&r.version))
                });
            }
            Ok(undone)
        }
    }

    /// The data's feed, its cursors naming the place's feed
    /// ([`Sim::feed_of`]): a cursor naming another is not understood.
    impl Changes for SimStore {
        async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
            let inner = self.data.changes_cursor().await?;
            Ok(self.outer(&inner))
        }

        async fn changed_since(
            &self,
            since: &ChangeCursor,
            limit: usize,
        ) -> Result<Changed, StoreError> {
            let own = self.data.changes_cursor().await?.parts();
            let inner = match (since.parts(), own) {
                (Some((feed, position)), Some((identity, _)))
                    if feed == self.sim.feed_of(self.at) =>
                {
                    ChangeCursor::at(identity, position)
                }
                _ => ChangeCursor::default(),
            };
            Ok(match self.data.changed_since(&inner, limit).await? {
                Changed::Streams { changes, next } => Changed::Streams {
                    changes,
                    next: self.outer(&next),
                },
                Changed::Overflow { next } => Changed::Overflow {
                    next: self.outer(&next),
                },
            })
        }
    }

    impl SimStore {
        /// The data's cursor `inner`, naming the place's feed.
        fn outer(&self, inner: &ChangeCursor) -> ChangeCursor {
            let position = inner.parts().map_or(0, |(_, position)| position);
            ChangeCursor::at(self.sim.feed_of(self.at), position)
        }
    }

    impl Backup for SimStore {
        type Target = usize;

        async fn backup(&self, target: &usize) -> Result<(), StoreError> {
            self.sim.copy(self.at, *target).await
        }
    }

    impl contract::BackupFixture for Sim {
        type Store = SimStore;
        type Target = usize;

        async fn store(&self) -> SimStore {
            let ledger = build().iter().map(|m| self.row(m.version)).collect();
            let at = self.make(ledger).await;
            self.open_at(at).await.expect("a current store opens")
        }

        fn vacant(&self) -> usize {
            self.vacant_place()
        }

        async fn occupied(&self) -> usize {
            self.make(vec![self.row(1)]).await
        }

        async fn occupied_intact(&self, target: &usize) -> bool {
            self.ledger_at(*target).iter().map(|r| r.version).eq([1])
        }

        async fn open_backup(&self, target: &usize) -> Result<SimStore, StoreError> {
            self.open_at(*target).await
        }
    }

    impl contract::OpenFixture for Sim {
        type Location = usize;
        type Store = SimStore;

        fn build(&self) -> Vec<Migration> {
            build()
        }

        async fn older(&self) -> usize {
            self.make(vec![self.row(1)]).await
        }

        async fn newer(&self) -> usize {
            let ledger = [1, 2, 3, 4, 9].into_iter().map(|v| self.row(v)).collect();
            self.make(ledger).await
        }

        async fn failed(&self) -> usize {
            let mut dirty = self.row(2);
            dirty.success = false;
            self.make(vec![self.row(1), dirty]).await
        }

        async fn changed(&self) -> usize {
            let mut changed = self.row(2);
            changed.checksum = vec![0xFF];
            self.make(vec![self.row(1), changed]).await
        }

        async fn open(&self, at: &usize) -> Result<SimStore, StoreError> {
            self.open_at(*at).await
        }

        async fn ledger(&self, at: &usize) -> Vec<AppliedMigration> {
            self.ledger_at(*at)
        }
    }

    impl contract::OpenBackupFixture for Sim {
        async fn backups(&self, at: &usize) -> Vec<usize> {
            self.with(|dbs| dbs[*at].backups.clone())
        }
    }

    /// An opened, current store on a fresh [`Sim`].
    fn opened(bug: MBug) -> SimStore {
        let sim = sim(bug);
        let ledger: Vec<AppliedMigration> = build().iter().map(|m| sim.row(m.version)).collect();
        let data = MemoryStore::new();
        let at = sim.with(|dbs| {
            dbs.push(Db {
                filled: true,
                ledger,
                data: data.clone(),
                backups: Vec::new(),
                feed: None,
            });
            dbs.len() - 1
        });
        SimStore { sim, at, data }
    }

    /// Require `check` to pass the honest sim, then to catch each bug.
    macro_rules! catches {
        ($check:ident, $make:ident, $($bug:ident),+ $(,)?) => {
            if let Err(why) = run(contract::$check($make(MBug::Honest))) {
                panic!("{} fails an honest sim, so no catch counts: {why}", stringify!($check));
            }
            $(
                if let Err(why) = caught(contract::$check($make(MBug::$bug))) {
                    panic!("{} on a sim that {:?}: {why}", stringify!($check), MBug::$bug);
                }
            )+
        };
    }

    #[test]
    fn the_opened_store_checks_catch_a_short_ledger_and_a_run_that_reapplies() {
        catches!(
            an_opened_store_is_current_its_ledger_the_builds_set,
            opened,
            LedgerShort
        );
        catches!(
            a_run_on_a_current_store_applies_nothing,
            opened,
            RunReapplies
        );
        catches!(
            a_run_or_undo_to_the_latest_changes_nothing_and_an_unknown_target_is_refused,
            opened,
            TakesUnknownTarget,
            UndoAtLatestReverts,
        );
    }

    #[test]
    fn the_backup_checks_catch_an_alias_a_lost_ledger_and_an_overwrite() {
        catches!(
            a_backup_is_the_store_as_it_stood,
            sim,
            BackupAliases,
            BackupDropsLedger
        );
        catches!(a_backup_never_overwrites, sim, BackupOverwrites);
    }

    /// Why: a backup copies the store's change feed, so unless it is given
    /// one of its own it takes the store's cursors, and a follower of the
    /// store handed its restore is told a part of what changed, silently.
    #[test]
    fn the_backup_feed_check_catches_a_backup_keeping_its_stores_feed() {
        catches!(
            a_backup_understands_no_cursor_of_the_store_it_was_taken_from,
            sim,
            BackupKeepsFeed
        );
    }

    #[test]
    fn the_open_checks_catch_an_open_that_migrates_wrongly_or_takes_what_it_must_refuse() {
        catches!(
            opening_an_older_store_runs_what_is_pending_and_keeps_its_events,
            sim,
            OpenLeavesOnePending,
            OpenLosesEvents,
            OpenRewritesKeptRows,
        );
        catches!(
            opening_an_older_store_twice_at_once_applies_each_migration_once,
            sim,
            RacingOpensApplyTwice,
        );
        catches!(
            a_newer_store_is_refused_at_open_untouched,
            sim,
            OpenTakesNewer,
            OpenTouchesNewer,
        );
        catches!(
            a_store_a_migration_failed_in_is_refused_at_open_untouched,
            sim,
            OpenTakesDirty
        );
        catches!(
            a_store_with_a_changed_migration_is_refused_at_open_untouched,
            sim,
            OpenTakesChanged,
        );
    }

    #[test]
    fn the_target_checks_catch_a_wrong_undo_or_run() {
        catches!(
            undoing_to_a_target_reverts_what_is_above_it_highest_first,
            sim,
            UndoKeepsRows,
            UndoLowestFirst,
        );
        catches!(
            running_to_a_target_applies_only_what_is_at_or_below_it,
            sim,
            RunToOvershoots
        );
        catches!(
            undoing_past_an_irreversible_migration_is_refused_and_changes_nothing,
            sim,
            UndoTakesIrreversible,
            UndoRevertsBeforeRefusing,
        );
    }

    #[test]
    fn the_backup_before_change_checks_catch_a_missing_late_or_needless_backup() {
        catches!(
            opening_a_store_with_migrations_pending_backs_it_up_first,
            sim,
            NoBackupOnOpen,
            BackupAfterMigrating,
        );
        catches!(
            an_open_with_nothing_pending_or_refused_takes_no_backup,
            sim,
            BackupEveryOpen,
            RefusedOpenBacksUp,
        );
        catches!(
            an_undo_backs_the_store_up_first,
            sim,
            UndoNoBackup,
            RefusedUndoBacksUp
        );
    }
}

// ------------------------------------------- dead letters: each check catches

#[test]
fn a_dead_letter_lands_with_its_write_or_not_at_all_catches_a_split_write() {
    catches!(
        a_dead_letter_lands_with_its_write_or_not_at_all,
        broken,
        ConflictLandsLetters,
        LettersDropped,
        LetterLosesOccurredAt,
    );
}

#[test]
fn a_dead_letter_alone_is_a_write_catches_a_dropped_one() {
    catches!(a_dead_letter_alone_is_a_write, broken, LetterOnlyDropped);
}

#[test]
fn dead_letters_are_read_per_stream_in_key_order_catches_another_order_or_stream() {
    catches!(
        dead_letters_are_read_per_stream_in_key_order,
        broken,
        LettersAcrossStreams,
        LettersByComponent,
        LettersFallThrough,
    );
}

#[test]
fn a_dead_letter_is_read_by_its_key_catches_a_key_without_its_component() {
    catches!(
        a_dead_letter_is_read_by_its_key,
        broken,
        LetterKeyIgnoresComponent
    );
}

/// Why: the DLQ admin's checks (decision 14.162) each catch the store
/// that gets their part wrong: a listing that ignores its page, ids that
/// are places in a listing (a removed letter's id given again), a removal
/// by id that takes another's letter or lands with a refused write, a
/// replayed letter still counted or its replay dropped, and an import that
/// drops replays.
#[test]
fn the_letter_id_and_replay_checks_catch_their_bugs() {
    catches!(
        kept_letters_are_listed_store_wide_in_id_order_and_read_by_id,
        broken,
        KeptLettersIgnoreAfter,
    );
    catches!(
        a_letter_raised_again_keeps_its_id_and_a_removed_ones_is_never_given_again,
        broken,
        IdsArePositions,
    );
    catches!(
        a_write_removes_its_owners_letters_by_id_with_its_marks_or_not_at_all,
        broken,
        RemovalByIdIgnoresOwner,
        RemovalByIdUnconditional,
    );
    catches!(
        a_landed_replay_is_recorded_beside_its_letter_and_stops_it_counting,
        broken,
        CountsReplayed,
        ReplayDropped,
    );
    catches!(
        an_import_keeps_each_letters_id_and_replays_and_new_ids_are_above_them,
        broken,
        ImportDropsReplays,
    );
    catches!(
        a_park_lands_its_letter_in_its_owners_mark_with_its_write,
        broken,
        ParkDropped,
    );
    catches!(
        a_landed_replay_or_a_removal_takes_its_letter_out_of_its_mark,
        broken,
        ParkDropped,
        LandedReplayKeepsPark,
    );
    catches!(
        a_feed_park_lands_its_letter_in_its_owners_feed_mark_with_its_write,
        broken,
        FeedParkDropped,
    );
    catches!(
        a_landed_replay_or_a_removal_takes_its_letter_out_of_its_feed_mark,
        broken,
        FeedParkDropped,
        LandedReplayKeepsFeedPark,
    );
    catches!(
        a_claimed_entry_is_cleared_and_the_write_lands_only_while_it_is_pending,
        broken,
        ClaimUnchecked,
    );
    catches!(
        a_held_replay_is_decided_in_place_with_its_warnings_and_preview,
        broken,
        ReplayDropped,
    );
    catches!(
        an_unlanded_replay_is_recorded_only_while_no_replay_of_its_letter_landed,
        broken,
        LandsTwice,
    );
}

#[test]
fn a_dead_letter_written_again_catches_a_replacing_store() {
    catches!(
        a_dead_letter_written_again_leaves_the_one_kept,
        broken,
        LetterReplaces
    );
}

#[test]
fn dead_letters_are_removed_by_key_catches_a_wrong_count_or_no_removal() {
    catches!(
        dead_letters_are_removed_by_key,
        broken,
        RemovalCountsKeys,
        RemovalIsANoOp,
    );
}

#[test]
fn a_drain_takes_one_streams_dead_letters_catches_too_much_or_nothing() {
    catches!(
        a_drain_takes_one_streams_dead_letters,
        broken,
        DrainTakesTheAggregate,
        DrainKeeps,
    );
}

/// Why: a readiness read from a count that misattributes a sent command,
/// misses an edition's letters or keeps a removed letter reports a handler
/// degraded, undelivered or clear wrongly (decision 14.159).
#[test]
fn letter_counts_catch_a_misattributed_missed_or_removed_letter() {
    catches!(
        letter_counts_tally_every_kept_letter_by_receiver_and_sender,
        broken,
        CountsBySource,
        CountsMainOnly,
    );
    catches!(
        a_letter_removed_drained_or_raised_again_counts_as_kept,
        broken,
        CountsRemoved,
    );
}

#[test]
fn dead_lettered_catches_repeats_and_other_aggregates() {
    catches!(
        dead_lettered_lists_an_aggregates_streams_holding_letters,
        broken,
        DeadLetteredRepeats,
        DeadLetteredAnyAggregate,
        DrainKeeps,
    );
}

#[test]
fn a_malformed_letter_catches_a_write_landing_without_it() {
    catches!(
        a_dead_letter_on_a_malformed_stream_refuses_its_write,
        broken,
        MalformedLetterDropped,
    );
}

#[test]
fn a_foreign_letter_catches_a_write_landing_it() {
    catches!(
        a_write_holding_another_components_letter_is_refused,
        broken,
        ForeignRowsTaken,
    );
}

#[test]
fn a_purge_catches_letters_kept_or_taken_when_refused() {
    #[cfg(feature = "purge")]
    catches!(
        a_purge_removes_the_dead_letters_about_its_stream,
        broken,
        PurgeKeepsLetters,
        RefusedPurgeTakesLetters,
    );
}

#[test]
fn the_letters_change_token_check_catches_letters_unwatched() {
    catches!(
        dead_letters_written_drained_and_removed_change_the_change_token,
        broken,
        LettersUnwatched,
    );
}

// ------------------------------------------------- export: each check catches

#[test]
fn the_every_kind_check_catches_a_kind_lost_or_given_twice() {
    catches!(
        export_yields_every_row_kind_once,
        broken,
        ExportDropsOutbox,
        ExportSnapshotTwice,
        ExportPagesReversed,
    );
}

#[test]
fn the_export_order_check_catches_streams_by_root_and_pages_reversed() {
    catches!(
        export_orders_a_streams_pages_by_sequence_and_streams_as_list_streams,
        broken,
        ExportStreamsByRoot,
        ExportPagesReversed,
        ExportEditionReadsMain,
    );
}

#[test]
fn the_edition_export_check_catches_mains_pages_under_the_fork() {
    catches!(
        export_of_an_edition_stream_holds_only_its_own_rows,
        broken,
        ExportEditionReadsMain,
    );
}

#[test]
fn the_position_export_check_catches_positions_lost_or_at_zero() {
    catches!(
        export_includes_positions_of_a_handler_no_one_names,
        broken,
        ExportPositionsOfEventStreamsOnly,
        ExportKeepsZeroPositions,
    );
}

#[test]
fn the_letter_export_check_catches_letters_lost_or_by_component() {
    catches!(
        export_includes_dead_letters_about_a_stream_with_no_events,
        broken,
        ExportLettersOfEventStreamsOnly,
        ExportLettersByComponent,
    );
}

#[test]
fn the_one_moment_export_check_catches_two_moments() {
    catches!(
        export_is_one_moment_while_a_writer_writes,
        broken_pair,
        ExportTwoMoments,
    );
}

// ------------------------------------------------- import: each check catches

/// Why: a store keeping no runtime state that took an import holding a
/// suspension would lose what suspended a handler (decision 14.165)
/// while answering that the file landed.
#[test]
fn the_unkept_row_check_catches_a_store_dropping_a_suspension() {
    catches!(
        an_import_holding_a_suspension_into_a_store_keeping_none_is_refused,
        broken,
        ImportDropsUnkept,
    );
}

#[test]
fn the_empty_target_check_catches_an_import_over_rows() {
    catches!(
        an_import_into_a_store_holding_a_row_is_refused_and_lands_nothing,
        broken,
        ImportOverNonEmpty,
    );
}

#[test]
fn the_empty_target_checks_of_each_kind_catch_a_fence_on_events_only() {
    catches!(
        an_import_into_a_store_holding_only_a_snapshot_is_refused,
        broken,
        ImportFenceEventsOnly,
    );
    catches!(
        an_import_into_a_store_holding_only_a_position_is_refused,
        broken,
        ImportFenceEventsOnly,
    );
    catches!(
        an_import_into_a_store_holding_only_an_outbox_entry_is_refused,
        broken,
        ImportFenceEventsOnly,
    );
    catches!(
        an_import_into_a_store_holding_only_a_dead_letter_is_refused,
        broken,
        ImportFenceEventsOnly,
    );
}

#[test]
fn the_duplicate_and_past_head_checks_catch_a_store_taking_either() {
    catches!(
        an_import_refuses_a_second_row_of_one_key,
        broken,
        ImportKeepsLastDuplicate,
    );
    catches!(
        an_import_refuses_a_snapshot_past_its_streams_head,
        broken,
        ImportDropsSnapshotPastHead,
    );
}

#[test]
fn the_whole_or_nothing_check_catches_a_partial_landing_or_a_gap() {
    catches!(
        an_import_lands_whole_or_not_at_all,
        broken,
        ImportLandsPartly,
        ImportAcceptsAGap,
    );
}

#[test]
fn the_as_given_check_catches_restamped_meta() {
    catches!(
        an_import_keeps_each_pages_sequence_and_meta,
        broken,
        ImportRestampsMeta,
    );
}

#[test]
fn the_purged_stream_check_catches_an_import_refusing_every_hole() {
    catches!(
        an_import_takes_a_purged_stream_as_purges_leave_it,
        broken,
        ImportStrictlyDense,
    );
}

#[test]
fn the_tombstone_hole_check_catches_any_hole_above_it() {
    catches!(
        an_import_refuses_a_hole_above_the_latest_tombstone,
        broken,
        ImportAnyHoleAfterTombstone,
    );
}

#[test]
fn the_parent_first_check_catches_forks_judged_in_row_order() {
    catches!(
        an_import_lands_a_child_edition_before_its_parent_in_row_order,
        broken,
        ImportInRowOrder,
    );
}

#[test]
fn the_edition_rules_check_catches_an_unforked_stream_or_events_after_an_end() {
    catches!(
        an_import_refuses_an_unforked_edition_stream_or_an_event_after_its_end,
        broken,
        ImportUnforkedEdition,
        ImportAfterEnd,
    );
}

#[test]
fn the_imported_rows_checks_catch_rows_dropped() {
    catches!(
        an_imported_position_reads_back_and_a_handler_resumes_from_it,
        broken,
        ImportDropsPositions,
    );
    catches!(
        an_imported_snapshot_reads_back,
        broken,
        ImportDropsSnapshots
    );
    catches!(
        an_imported_dead_letter_reads_back_by_key,
        broken,
        ImportDropsLetters,
    );
    catches!(an_import_moves_the_change_token, broken, ImportUnwatched);
    catches!(
        export_of_an_import_is_its_rows,
        broken,
        ImportDropsSnapshots,
        ImportDropsPositions,
        ImportDropsLetters,
        ImportRestampsMeta,
    );
}

// -------------------------------------------------- the change feed's kit

/// A broken store as the change feed's checks drive it.
struct BrokenFeed {
    broken: Broken,
}

fn feed(bug: Bug) -> BrokenFeed {
    BrokenFeed {
        broken: broken(bug),
    }
}

impl angzarr_ports::contract::changes::ChangesFixture for BrokenFeed {
    type Store = Broken;

    async fn handle(&self) -> Broken {
        Broken {
            local: Arc::default(),
            ..self.broken.clone()
        }
    }

    async fn another(&self) -> Broken {
        broken(self.broken.bug)
    }

    async fn expire(&self) {
        use angzarr_ports::contract::{main_stream, page};
        let stream = main_stream("aging", 1);
        for sequence in 0..=65_536u64 {
            let pages = [page(sequence, 255)];
            self.broken
                .inner
                .write(Write::append(stream.aggregate, stream, sequence, &pages))
                .await
                .unwrap();
        }
    }

    async fn reopen(&self) -> Broken {
        let local = Local::default();
        local.reopened.store(true, Ordering::SeqCst);
        Broken {
            local: Arc::new(local),
            ..self.broken.clone()
        }
    }
}

/// A feed its fixture never ages (`ChangesFixture::expire` left as it is):
/// the retention check must fail on it, never pass unrun.
struct Unaged(BrokenFeed);

impl angzarr_ports::contract::changes::ChangesFixture for Unaged {
    type Store = Broken;

    async fn handle(&self) -> Broken {
        self.0.handle().await
    }

    async fn another(&self) -> Broken {
        self.0.another().await
    }

    async fn reopen(&self) -> Broken {
        self.0.reopen().await
    }
}

/// Why: a fixture that does not age its feed has the retention check
/// pass without running, and a feed that answers an old cursor with a
/// part is never caught.
#[test]
fn the_retention_check_never_passes_a_feed_it_did_not_age() {
    let outcome = run(
        angzarr_ports::contract::changes::a_cursor_older_than_the_feeds_memory_is_an_overflow_and_next_continues_correctly(
            Unaged(feed(Bug::Honest)),
        ),
    );
    assert!(outcome.is_err(), "the retention check passed, unrun");
}

/// A store with no persistence: a restart leaves a new, empty store.
struct Volatile(BrokenFeed);

impl angzarr_ports::contract::changes::ChangesFixture for Volatile {
    type Store = Broken;

    async fn handle(&self) -> Broken {
        self.0.handle().await
    }

    async fn another(&self) -> Broken {
        self.0.another().await
    }

    async fn expire(&self) {
        self.0.expire().await
    }

    async fn reopen(&self) -> Broken {
        broken(self.0.broken.bug)
    }
}

/// Why: a store with no persistence has a restart too, and what it leaves
/// (a new, empty store) must not take a cursor of the store before it: the
/// reopen check runs on it, and catches a feed that does.
#[test]
fn the_reopen_check_runs_on_a_store_with_no_persistence() {
    use angzarr_ports::contract::changes::the_feed_survives_a_reopen_or_overflows as check;
    honest_passed(
        "the_feed_survives_a_reopen_or_overflows",
        run(check(Volatile(feed(Bug::Honest)))),
    );
    bug_caught(
        "the_feed_survives_a_reopen_or_overflows",
        Bug::ChangesIgnoresIdentity,
        caught(check(Volatile(feed(Bug::ChangesIgnoresIdentity)))),
    );
}

macro_rules! catches_feed {
    ($check:ident, $($bug:ident),+ $(,)?) => {
        honest_passed(
            stringify!($check),
            run(angzarr_ports::contract::changes::$check(feed(Bug::Honest))),
        );
        $(
            bug_caught(
                stringify!($check),
                Bug::$bug,
                caught(angzarr_ports::contract::changes::$check(feed(Bug::$bug))),
            );
        )+
    };
}

#[test]
fn the_change_feed_checks_catch_a_feed_that_misses_invents_or_misreports() {
    use angzarr_ports::contract::changes as kit;
    catches_feed!(
        a_commit_to_one_stream_is_reported_as_that_stream_and_no_other,
        ChangesMissesWrite,
        ChangesReportsUnchanged,
        ChangesStaleHead
    );
    catches_feed!(
        many_commits_to_one_stream_are_reported_once_at_its_latest_head,
        ChangesReportsTwice,
        ChangesStaleHead
    );
    catches_feed!(
        streams_are_reported_in_the_order_first_touched,
        ChangesMisorders
    );
    catches_feed!(
        commits_to_several_streams_are_all_reported_none_dropped_none_invented,
        ChangesMissesWrite
    );
    catches_feed!(
        a_stream_that_did_not_change_is_not_reported,
        ChangesReportsUnchanged
    );
    #[cfg(feature = "purge")]
    catches_feed!(
        a_purge_is_reported_purged_at_its_tombstones_head,
        ChangesDropsPurge
    );
    #[cfg(feature = "purge")]
    catches_feed!(
        a_purge_then_rewrite_is_reported_purged_with_its_new_head,
        ChangesDropsRewrite
    );
    #[cfg(feature = "purge")]
    catches_feed!(
        a_write_after_a_purge_is_not_reported_purged_by_a_later_cursor,
        ChangesPurgedForever
    );
    catches_feed!(
        a_cursor_taken_now_reports_nothing_until_the_next_commit,
        ChangesReportsUnchanged
    );
    catches_feed!(
        the_next_cursor_neither_skips_nor_repeats_a_change_used_back_to_back,
        ChangesLosesBetweenReads
    );
    catches_feed!(two_writers_racing_lose_no_change, ChangesPerHandle);
    catches_feed!(
        a_cursor_older_than_the_feeds_memory_is_an_overflow_and_next_continues_correctly,
        ChangesEmptyForOld
    );
    catches_feed!(
        an_unknown_cursor_is_an_overflow_never_nothing_changed,
        ChangesEmptyForOld,
        ChangesRefusesUnknown,
        ChangesIgnoresIdentity,
    );
    catches_feed!(
        a_write_that_lands_no_event_reports_nothing,
        ChangesReportsPositionWrite
    );
    catches_feed!(a_refused_write_reports_nothing, ChangesReportsRefusedWrite);
    catches_feed!(
        the_cursor_now_is_consistent_with_changed_since,
        ChangesCursorBehind
    );
    catches_feed!(
        the_feed_survives_a_reopen_or_overflows,
        ChangesLosesStateAtReopen
    );
    catches_feed!(
        an_ended_edition_stream_is_reported_at_its_end,
        ChangesMissesEnd
    );
    let _ = kit::CHECKS;
}

/// The checks the arms of the macro `name` in `source` run: every
/// identifier listed after `$f;`.
fn section_checks(source: &str, name: &str) -> Vec<String> {
    let at = source
        .find(&format!("macro_rules! {name}"))
        .expect("the suite's macro");
    let mut checks = Vec::new();
    for list in source[at..].split("$f;").skip(1) {
        let list = &list[..list.find(");").expect("a list ends")];
        checks.extend(
            list.split(',')
                .map(str::trim)
                .filter(|c| {
                    !c.is_empty()
                        && c.chars()
                            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
                })
                .map(str::to_string),
        );
    }
    checks
}

/// The suite's `pub async fn`s that are no check: what checks share.
const SUITE_HELPERS: &[&str] = &[
    "append",
    "put",
    "fork",
    "put_snapshot",
    "put_outbox",
    "put_dead_letters",
];

/// Why: a check no broken store fails proves nothing, and nothing else
/// notices one added without a proof: every check a section runs is
/// caught here (`catches!`), and every `pub async fn` of the suite is a
/// check some section runs, or a helper.
#[test]
fn every_store_check_has_a_broken_store_that_fails_it() {
    let suite = include_str!("../../src/contract.rs");
    let here: String = include_str!("meta.rs").split_whitespace().collect();
    let checks = section_checks(suite, "store_contract");
    assert!(
        checks.len() > 100,
        "the sections are read: {}",
        checks.len()
    );
    let unproven: Vec<&String> = (checks.iter())
        .filter(|c| !here.contains(&format!("catches!({c},")))
        .collect();
    assert!(unproven.is_empty(), "no broken store fails {unproven:?}");
    let unrun: Vec<&str> = (suite.lines())
        .filter_map(|l| l.strip_prefix("pub async fn "))
        .map(|l| &l[..l.find(['<', '(']).expect("a signature")])
        .filter(|f| !checks.iter().any(|c| c == f) && !SUITE_HELPERS.contains(f))
        .collect();
    assert!(unrun.is_empty(), "checks no section runs: {unrun:?}");
}

/// The arms of `store_contract!` by name.
fn section_arms(suite: &str) -> Vec<String> {
    let at = suite
        .find("macro_rules! store_contract")
        .expect("the suite's macro");
    let mut arms = Vec::new();
    for arm in suite[at..].split("\n    (").skip(1) {
        if let Some((name, _)) = arm.split_once(", $(#[$t:meta])+, $f:expr) => {") {
            arms.push(name.to_string());
        }
    }
    arms
}

/// Why: a store author runs the sections the module's table names, so a
/// section missing from it is never run; the table holds every section.
#[test]
fn the_suites_table_names_every_section() {
    let suite = include_str!("../../src/contract.rs");
    let doc: String = (suite.lines())
        .filter_map(|l| l.strip_prefix("//!"))
        .collect::<Vec<_>>()
        .join("\n");
    let arms = section_arms(suite);
    assert!(arms.len() > 30, "the arms are read: {}", arms.len());
    let missing: Vec<&String> = (arms.iter())
        .filter(|name| !doc.contains(&format!("| `{name}` ")))
        .collect();
    assert!(
        missing.is_empty(),
        "sections the module does not name: {missing:?}"
    );
}

#[test]
fn every_change_feed_check_has_a_broken_feed_that_fails_it() {
    let kit = include_str!("../../src/changes_contract.rs");
    let listed = angzarr_ports::contract::changes::CHECKS;
    let unlisted: Vec<String> = (section_checks(kit, "changes_contract").into_iter())
        .filter(|c| !listed.contains(&c.as_str()))
        .collect();
    // `CHECKS` names the purge arm's checks in the purge build only.
    if cfg!(feature = "purge") {
        assert!(
            unlisted.is_empty(),
            "checks `CHECKS` does not name: {unlisted:?}"
        );
    }
    let source = include_str!("meta.rs");
    for check in listed {
        assert!(
            source.contains(&format!("catches_feed!({check},"))
                || source.contains(&format!("catches_feed!(\n        {check},")),
            "{check} has no broken feed"
        );
    }
}

/// Why: a correlation read in an edition forked from an edition is
/// checked to find a correlated event in the parent's rows, which a store
/// looking in main's rows and the edition's own alone misses.
#[test]
fn the_correlation_ancestor_check_catches_a_store_that_looks_in_main_and_its_own_rows() {
    catches!(
        read_by_correlation_walks_an_editions_ancestors,
        broken,
        CorrelationMissesAncestors,
        CorrelationIgnoresEdition,
    );
    passes!(broken; read_by_correlation_walks_an_editions_ancestors);
}
