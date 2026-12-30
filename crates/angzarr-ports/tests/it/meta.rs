//! Every check of the suite, run against a store broken on purpose: each
//! check must fail a store with the bug it exists to catch, so no check is
//! green by accident.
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

use angzarr_proto::time::{SignedDuration, Timestamp, WireTime};
use std::future::Future;
use std::ops::{ControlFlow, Range};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_ports::angzarr_proto::ids::external_fact_id;
use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::fact_cause;
use angzarr_ports::angzarr_proto::v1::{Cover, EventMeta, EventPage, Sequence, Snapshot};
use angzarr_ports::contract;
use angzarr_ports::memory::{MemoryRead, MemoryStore};
use angzarr_ports::trace::TraceContext;
use angzarr_ports::Delete;
use angzarr_ports::{
    Append, Begun, ChangeToken, CommitNotify, CommitSignal, CommitWait, DeadLetterStore,
    EventStore, Export, ExportRow, FailedEvent, Follower, Head, Hearer, Import, ImportRow,
    Imported, Letter, LetterId, ListStreams, Mark, Pending, PositionKey, PositionStore, Processed,
    ReadStore, ReadUnit, ReadUntilTime, Slice, SnapshotStore, Standing, Start, Started, StoreError,
    StreamRef, Touched, Uuid, Watch, Write, Written,
};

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
    /// A missing stream reads as one whose last event was recorded.
    AbsentWasRecorded,
    /// It lands an event on a stream whatever its name holds.
    TakesAnyName,
    /// A read past the end does not know when the last event was recorded.
    ForgetsTheLast,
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
    /// A start begins beside another that holds.
    StartHoldsNobodyBack,
    /// One that another start replaced goes on.
    StartGoesOnReplaced,
    /// A start is begun wherever its reactor stands.
    StartAnywhere,
    /// A position moves and leaves a start that holds.
    MoveLeavesAStart,
    /// A start moves its reactor's position.
    StartIsAPosition,
    /// A start holds until its copy ends it, whatever the time.
    StartOutlivesItsTime,
    /// Whoever waits for a start is not told for how long.
    StartSaysNoTime,
    /// A failure frees the start beside it.
    FailureFreesTheStart,
    /// A compensation is noted wherever its handler stands.
    NotesAnywhere,
    /// A position moves and leaves a compensation noted.
    MoveLeavesANote,
    /// A note moves its handler's position.
    NoteIsAPosition,
    /// A failure takes the note beside it.
    FailureTakesTheNote,
    /// Where a handler stands, and its note, are of two moments.
    StandingIsReadApart,
    /// A snapshot write lands an event on its stream too.
    SnapshotIsAnEvent,
    /// A write lands without the snapshot it carries.
    WriteDropsSnapshot,
    /// A refused write lands its snapshot anyway.
    RefusedWriteLandsSnapshot,
    // ---- the write
    /// A refused write still lands its positions.
    ConflictLandsPositions,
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
    // ---- delete
    #[cfg(feature = "delete")]
    /// A delete keeps the snapshot.
    DeleteKeepsSnapshot,
    #[cfg(feature = "delete")]
    /// A delete's tombstone does not say what the delete was caused by.
    DeleteKeepsNoMeta,
    #[cfg(feature = "delete")]
    /// A delete takes the stream's positions.
    DeleteTakesPositions,
    #[cfg(feature = "delete")]
    /// A delete removes nothing, and says it did.
    DeleteIsANoOp,
    #[cfg(feature = "delete")]
    /// A delete ignores the head it expects: a stale one still deletes.
    DeleteIgnoresTheHead,
    #[cfg(feature = "delete")]
    /// A delete refused for a stale head removes the positions anyway.
    RefusedDeleteTakesPositions,
    #[cfg(feature = "delete")]
    /// A delete refused for a stale head removes the snapshot anyway.
    RefusedDeleteTakesSnapshot,
    #[cfg(feature = "delete")]
    /// A delete of an edition stream is guarded by main's head.
    DeleteGuardsByMain,
    #[cfg(not(feature = "delete"))]
    /// A delete where it is not enabled answers as if it deleted.
    UnenabledDeleteAnswers,
    #[cfg(not(feature = "delete"))]
    /// A delete where it is not enabled appends a tombstone, then refuses.
    UnenabledDeleteAppends,
    #[cfg(not(feature = "delete"))]
    /// A delete where it is not enabled replaces the snapshot, then refuses.
    UnenabledDeleteTakesSnapshot,
    // ---- editions
    /// An edition's stream with no event reads as main's of its root.
    AbsentReadsMain,
    /// A mark on a stream of an edition the store
    /// holds no stream of is refused.
    RecordsNeedTheirEdition,
    /// An import refuses such a position too.
    ImportRecordsNeedTheirEdition,
    // ---- read units
    /// Its read units read the live store.
    ReadUnitIsLive,
    /// Its read units read an edition's stream with no event as main's.
    ReadUnitAbsentReadsMain,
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
    /// It does not hand over the events a commit wrote.
    HandsOverNoEvents,
    /// It hands over the events a commit wrote without their metadata.
    HandsOverBareEvents,
    /// It hands over the events a commit wrote without the trace beside them.
    HandsOverNoTrace,
    /// It hands a stream over at the head it had before the commit.
    HandsOverStaleHead,
    /// It hands a refused write over too.
    HandsOverRefusals,
    /// It hands over the streams a write moved positions on too.
    HandsOverPositions,
    /// It hands over the stream of a failure too.
    HandsOverFailures,
    // ---- core's reads
    /// `read_until_time` excludes events recorded at `until`.
    UntilTimeExclusive,
    /// `list_streams` orders by root first.
    ListStreamsByRoot,
    /// `list_streams` lists every aggregate's streams, whatever aggregate it is
    /// given.
    ListStreamsIgnoresAggregate,
    /// `list_streams` answers a stream's last sequence as its head, not the
    /// sequence its next event takes.
    ListStreamsHeadIsLast,
    /// `list_streams` lists a deleted stream among the rest.
    #[cfg(feature = "delete")]
    ListStreamsKeepsDeleted,
    /// `processed` answers every handler's positions.
    ProcessedAnyHandler,
    /// `processed` answers a position put back to 0.
    ProcessedKeepsZero,
    /// `processed` answers the streams in reverse.
    ProcessedReversed,
    // ---- dead letters
    /// A refused write still lands its failure.
    ConflictLandsFailure,
    /// A write lands without the failure it carries.
    FailureDropped,
    /// A failure lands wherever its handler stands: no condition.
    FailureUnconditional,
    #[cfg(feature = "delete")]
    /// A failure on an event that was deleted lands.
    DeletedFailureLands,
    /// Each failure is a letter of its own.
    FailureAgainIsAnother,
    /// A letter's event failing again replaces what the letter said.
    FailureAgainReplaces,
    /// A mark that moves nothing takes its handler's letter.
    StillMarkTakesTheLetter,
    /// A mark that moves takes every handler's letter on its stream.
    MoveTakesEveryHandlersLetter,
    /// A mark that moves leaves its handler's letter.
    MoveLeavesTheLetter,
    /// A mark that moves takes the letters behind its handler too.
    MoveTakesLettersBehind,
    /// The letter that held a handler goes as it leaves its event behind.
    HeldLetterIsAnother,
    /// A failure behind its handler's position is one at it.
    BehindIsHeld,
    /// A letter thrown out stays.
    DiscardIsANoOp,
    /// A letter thrown out takes every other on its stream.
    DiscardTakesTheStreams,
    /// An imported letter holds its handler up, whatever it did.
    ImportForgetsBehind,
    /// The listing gives every handler's letters, whichever is named.
    ListingIgnoresHandler,
    /// The listing gives every stream's letters, whichever is named.
    ListingIgnoresStream,
    /// The listing of an edition's stream gives main's.
    ListingIgnoresEdition,
    /// The listing ignores the id it is to list after.
    ListingIgnoresAfter,
    /// The listing gives more letters than asked for.
    ListingIgnoresLimit,
    /// A letter whose failure is permanent is among those that can pass.
    PermanentPasses,
    /// Whether a letter's first failure could pass decides, whatever its later
    /// ones are.
    FirstFailurePasses,
    /// The letters that can pass are given by when they first failed.
    PassingByFirst,
    /// The letters that can pass are given by id.
    PassingById,
    /// Of two that failed at one moment, only one is given.
    PassingOncePerInstant,
    /// An imported letter can pass no more.
    ImportForgetsPasses,
    #[cfg(feature = "delete")]
    /// A delete keeps the stream's letters.
    DeleteKeepsLetters,
    #[cfg(feature = "delete")]
    /// A delete refused for a stale head removes the letters anyway.
    RefusedDeleteTakesLetters,
    #[cfg(feature = "delete")]
    /// A delete that finds the stream deleted already removes the letters.
    RepeatedDeleteTakesLetters,
    /// Its change token counts events only, not dead letters' changes.
    LettersUnwatched,
    /// A letter's id is its place in the listing, so a removed letter's id
    /// is given to the next.
    IdsArePositions,
    // ---- the order a write is judged in
    /// It judges a write's marks before all else, each over the position
    /// it holds.
    PositionsJudgedFirst,
    /// It judges a write's failure before all else, over the position it
    /// holds.
    FailureJudgedFirst,
    // ---- export
    /// The export gives a stream's snapshot twice.
    ExportSnapshotTwice,
    /// The export orders the streams by root first.
    ExportStreamsByRoot,
    /// The export gives a stream's pages newest first.
    ExportPagesReversed,
    /// The export gives main's pages under an edition's stream too.
    ExportEditionReadsMain,
    /// The export gives positions only on streams holding events (as a
    /// lister of `covers` would).
    ExportPositionsOfEventStreamsOnly,
    /// The export gives a position put back to 0.
    ExportKeepsZeroPositions,
    /// The export gives dead letters only on streams holding events.
    ExportLettersOfEventStreamsOnly,
    /// The export gives a stream's letters by id, not by handler.
    ExportLettersById,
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
    /// An import refuses any hole, a delete's below its tombstone too.
    ImportStrictlyDense,
    /// An import numbers the pages after a stream's latest tombstone
    /// itself, so a hole above it is accepted.
    ImportAnyHoleAfterTombstone,
    /// An import drops the positions.
    ImportDropsPositions,
    /// An import drops the snapshots.
    ImportDropsSnapshots,
    /// An import drops the dead letters.
    ImportDropsLetters,
    /// An import gives each letter an id of its own.
    ImportRenumbersLetters,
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
}

/// What every handle on one broken store shares.
#[derive(Default)]
struct Shared {
    /// Streams an empty append created.
    created: Mutex<Vec<Owned>>,
    /// Every position ever put: (handler, stream).
    positions: Mutex<Vec<(String, Owned)>>,
    /// Every stream ever deleted.
    #[cfg(feature = "delete")]
    deleted_ever: Mutex<Vec<Cover>>,
    /// What each failure landed, as a letter of its own.
    failures: Mutex<Vec<Letter>>,
    /// Letters listed though the store underneath let them go.
    left: Mutex<Vec<Letter>>,
    /// Whose letter on which stream is not listed though it is kept; every
    /// handler's without a name.
    taken: Mutex<Vec<(Option<String>, Cover)>>,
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

    /// A write's failure, as the bug bends it.
    async fn bent_failure<'a>(
        &self,
        write: &Write<'a>,
    ) -> Result<Option<FailedEvent<'a>>, StoreError> {
        let Some(mut failed) = write.failure else {
            return Ok(None);
        };
        match self.bug {
            Bug::FailureDropped => return Ok(None),
            Bug::FailureUnconditional => {
                let key = PositionKey {
                    handler: write.owner,
                    stream: failed.stream,
                };
                failed.position = self.inner.position(key).await?;
            }
            Bug::BehindIsHeld => failed.behind = false,
            _ => {}
        }
        Ok(Some(failed))
    }

    /// Every letter kept, as the bug bends the store's keeping of them.
    async fn listed(&self) -> Result<Vec<Letter>, StoreError> {
        let mut kept = self.inner.letters(None, None, None, usize::MAX).await?;
        let failures = self.shared.failures.lock().unwrap();
        match self.bug {
            Bug::FailureAgainIsAnother => kept = failures.clone(),
            Bug::FailureAgainReplaces => {
                for letter in &mut kept {
                    let last = (failures.iter().rev())
                        .find(|f| (&f.handler, &f.stream) == (&letter.handler, &letter.stream));
                    let last = last.expect("a letter is of a failure").clone();
                    *letter = Letter {
                        id: letter.id,
                        ..last
                    };
                }
            }
            Bug::IdsArePositions => {
                for (id, letter) in (1..).zip(&mut kept) {
                    letter.id = LetterId(id);
                }
            }
            _ => {}
        }
        for left in self.shared.left.lock().unwrap().iter() {
            if !kept.iter().any(|letter| letter.id == left.id) {
                kept.push(left.clone());
            }
        }
        let taken = self.shared.taken.lock().unwrap();
        kept.retain(|letter| {
            !taken.iter().any(|(handler, stream)| {
                *stream == letter.stream && handler.as_ref().is_none_or(|h| *h == letter.handler)
            })
        });
        kept.sort_by_key(|letter| letter.id);
        Ok(kept)
    }

    /// What the bug has the marks of `bent` leave or take of the letters
    /// kept before it landed.
    fn letters_marked(&self, bent: &Bent<'_>, before: &[Letter]) {
        for mark in &bent.positions {
            let stream = mark.stream.to_cover();
            let mut taken = self.shared.taken.lock().unwrap();
            match (self.bug, mark.moves()) {
                (Bug::StillMarkTakesTheLetter, false) => {
                    taken.push((Some(bent.owner.to_string()), stream));
                }
                (Bug::MoveTakesEveryHandlersLetter, true) => taken.push((None, stream)),
                (Bug::MoveLeavesTheLetter, true) => {
                    let own = |l: &&Letter| l.stream == stream && l.handler == bent.owner;
                    let left = before.iter().filter(own).cloned();
                    self.shared.left.lock().unwrap().extend(left);
                }
                _ => {}
            }
        }
    }

    /// [`Bug::MoveLeavesAStart`]: one that holds, where each mark of `bent` moved to.
    async fn starts_left(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        let moved = bent.positions.iter().filter(|mark| mark.moves());
        for mark in moved.filter(|_| self.is(Bug::MoveLeavesAStart)) {
            let left = Start {
                key: PositionKey {
                    handler: bent.owner,
                    stream: mark.stream,
                },
                position: mark.next,
                started: None,
                now: contract::at(1),
                holds: angzarr_ports::SignedDuration::from_hours(1),
            };
            self.inner.start(left).await?;
        }
        Ok(())
    }

    /// [`Bug::MoveLeavesANote`]: one where each mark of `bent` moved to.
    async fn notes_left(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        let moved = bent.positions.iter().filter(|mark| mark.moves());
        for mark in moved.filter(|_| self.is(Bug::MoveLeavesANote)) {
            let at = PositionKey {
                handler: bent.owner,
                stream: mark.stream,
            };
            self.inner.note_compensation(at, mark.next).await?;
        }
        Ok(())
    }

    /// The letters that the bug has a landing write of `bent` take first.
    async fn letters_gone(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        for letter in self.inner.letters(None, None, None, usize::MAX).await? {
            let gone = match self.bug {
                Bug::MoveTakesLettersBehind => letter.behind && !bent.positions.is_empty(),
                Bug::HeldLetterIsAnother => !letter.behind && bent.failure.is_some(),
                _ => false,
            };
            if gone {
                self.inner.discard(letter.id, true).await?;
            }
        }
        Ok(())
    }

    /// A failure landed, remembered as a letter of its own.
    fn failure_landed(&self, bent: &Bent<'_>) {
        let Some(failed) = bent.failure else { return };
        let mut failures = self.shared.failures.lock().unwrap();
        let id = LetterId(failures.len() as u64 + 1);
        failures.push(Letter {
            id,
            handler: bent.owner.to_string(),
            handler_kind: failed.handler_kind,
            stream: failed.stream.to_cover(),
            event: failed.event.clone(),
            failures: failed.tries.get(),
            first: failed.first.clone(),
            latest: failed.latest.clone(),
            counts: failed.counts.is_some(),
            passes: failed.passes,
            behind: failed.behind,
        });
    }
}

/// A write as a [`Broken`] store's bug bends it, owning its parts.
struct Bent<'a> {
    /// Whose write it is.
    owner: &'a str,
    hearers: &'a [Hearer<'a>],
    taken: &'a [(StreamRef<'a>, Range<u64>)],
    /// The stream and the length expected of it, if the write names one.
    stream: Option<(StreamRef<'a>, u64)>,
    pages: Vec<EventPage>,
    positions: Vec<Mark<'a>>,
    failure: Option<FailedEvent<'a>>,
    snapshot: Option<&'a Snapshot>,
    trace: Option<&'a Arc<TraceContext>>,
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
                hearers: self.hearers,
            }),
            marks: &self.positions,
            failure: self.failure,
            taken: self.taken,
            pending: Pending::Outbox,
            trace: self.trace,
        }
    }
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
                        ..Written::default()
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

    /// The position key `key` is kept under, as the bug bends it.
    fn position_key<'a>(&self, key: PositionKey<'a>) -> PositionKey<'a> {
        match self.bug {
            Bug::PositionIgnoresHandler => PositionKey { handler: "", ..key },
            _ => key,
        }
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
                Bug::PositionNeverLowers => mark.next.max(self.inner.position(key).await?),
                _ => mark.next,
            };
            let expected = match self.bug {
                Bug::MarkUnconditional => self.inner.position(key).await?,
                _ => mark.expected,
            };
            positions.push(Mark {
                expected,
                next,
                ..*mark
            });
        }
        Ok(positions)
    }

    /// The honest store's refusal of `bent`, as the bug bends it: the
    /// refusal, or a retry that landed.
    async fn on_refusal(
        &self,
        refused: StoreError,
        bent: &mut Bent<'_>,
    ) -> Result<Written, StoreError> {
        self.kept_despite(bent).await?;
        match refused {
            StoreError::Conflict { actual, .. } if self.is(Bug::LastWriterWins) => {
                renumber(&mut bent.pages, actual);
                bent.stream = bent.stream.map(|(stream, _)| (stream, actual));
                self.inner.write(bent.write()).await
            }
            StoreError::Conflict { .. } => {
                if let Some(landed) = self.landed_despite(bent) {
                    self.inner.write(landed).await?;
                }
                Err(refused)
            }
            refused => Err(refused),
        }
    }

    /// The snapshot of a refused write, landed anyway, as the bug says.
    async fn kept_despite(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        if let (Bug::RefusedWriteLandsSnapshot, Some((stream, _)), Some(snapshot)) =
            (self.bug, bent.stream, bent.snapshot)
        {
            contract::put_snapshot(&self.inner, stream, snapshot).await?;
        }
        Ok(())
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
    /// for its snapshot.
    async fn rows_after(&self, bent: &Bent<'_>) -> Result<(), StoreError> {
        if let (Bug::SnapshotIsAnEvent, Some((stream, _)), Some(_)) =
            (self.bug, bent.stream, bent.snapshot)
        {
            let head = self.inner.head(stream).await?.next_sequence;
            contract::append(&self.inner, stream, head, &[contract::page(head, 0)]).await?;
        }
        Ok(())
    }

    /// The part of `write` the bug judges before all the rest, judged.
    async fn judged_early(&self, write: &Write<'_>) -> Result<(), StoreError> {
        match self.bug {
            Bug::RecordsNeedTheirEdition => self.editions_judged(write).await,
            Bug::PositionsJudgedFirst => self.positions_judged(write).await,
            Bug::FailureJudgedFirst => self.failure_judged(write).await,
            _ => Ok(()),
        }
    }

    async fn editions_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let marked = write.marks.iter().map(|mark| mark.stream);
        let held = self.inner.list_streams(None).await?;
        for stream in marked.filter(|stream| stream.edition.is_some()) {
            if !held
                .iter()
                .any(|(s, _)| s.edition.as_deref() == stream.edition)
            {
                return Err(StoreError::malformed_stream(stream));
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
            let actual = self.inner.position(at).await?;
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

    async fn failure_judged(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let Some(FailedEvent {
            stream, position, ..
        }) = write.failure
        else {
            return Ok(());
        };
        let handler = write.owner;
        let actual = self.inner.position(PositionKey { handler, stream }).await?;
        match actual == position {
            true => Ok(()),
            false => Err(StoreError::position_moved(
                handler, stream, position, actual,
            )),
        }
    }

    /// What of a write refused for a conflict the bug lands anyway.
    fn landed_despite<'a>(&self, bent: &'a Bent<'_>) -> Option<Write<'a>> {
        match self.bug {
            Bug::ConflictLandsPositions => Some(Write::marks(bent.owner, &bent.positions)),
            Bug::ConflictLandsFailure => Some(Write {
                failure: bent.failure,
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
                | Bug::HandsOverNoEvents
                | Bug::HandsOverBareEvents
                | Bug::HandsOverStaleHead
                | Bug::HandsOverRefusals
                | Bug::HandsOverPositions
                | Bug::HandsOverFailures
        )
    }

    /// `stream` handed to this handle's own followers at `head`.
    fn hands_over(&self, stream: StreamRef<'_>, head: u64) {
        self.local
            .signal
            .wrote(&[Touched::at(stream.to_cover(), head)]);
    }

    /// The events `pages` of `stream` handed over as the bug has them.
    fn hands_over_events(&self, stream: StreamRef<'_>, mut pages: Vec<EventPage>) {
        pages.iter_mut().for_each(|page| page.meta = None);
        let mut touched = Touched::wrote(stream.to_cover(), &pages);
        if self.is(Bug::HandsOverNoEvents) {
            touched.pages.clear();
        }
        self.local.signal.wrote(&[touched]);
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
            (Bug::HandsOverNoEvents | Bug::HandsOverBareEvents, Some((stream, _))) => {
                self.hands_over_events(stream, bent.pages.to_vec());
            }
            (Bug::HandsOverFailures, _) => {
                if let Some(failed) = bent.failure {
                    self.hands_over(failed.stream, failed.position);
                }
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
    }
}

impl EventStore for Broken {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let nul = write.events.is_some_and(|events| {
            let names = [Some(events.stream.aggregate), events.stream.edition];
            names.into_iter().flatten().any(|name| name.contains('\0'))
        });
        if nul && self.is(Bug::TakesAnyName) {
            return Ok(Written {
                next_sequence: Some(1),
                ..Written::default()
            });
        }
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
        let owner = self.owner(write.owner);
        let positions = self
            .bent_positions(write.owner, write.marks, stream.is_some())
            .await?;
        #[cfg(feature = "delete")]
        let tombstone = angzarr_ports::tombstone::page(0, Default::default());
        let mut bent = Bent {
            owner,
            hearers: write.events.map_or(&[], |events| events.hearers),
            taken: write.taken,
            stream,
            pages,
            positions,
            failure: self.bent_failure(&write).await?,
            snapshot: self.bent_snapshot(&write).await?,
            trace: write.trace.filter(|_| !self.is(Bug::HandsOverNoTrace)),
        };
        #[cfg(feature = "delete")]
        if let (Bug::DeletedFailureLands, Some(failed)) = (self.bug, &mut bent.failure) {
            failed.event = &tombstone;
        }
        let letters = self.listed().await?;
        self.letters_gone(&bent).await?;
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
            Err(refused) => self.on_refusal(refused, &mut bent).await?,
        };
        self.landed(&bent).await;
        self.starts_left(&bent).await?;
        self.notes_left(&bent).await?;
        self.failure_landed(&bent);
        self.letters_marked(&bent, &letters);
        self.rows_after(&bent).await?;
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
        let absent = slice.last_recorded_at.is_none();
        if self.is(Bug::AbsentWasRecorded) && absent {
            slice.last_recorded_at = Some(Timestamp::UNIX_EPOCH);
        }
        if self.is(Bug::ForgetsTheLast) && slice.pages.is_empty() {
            slice.last_recorded_at = None;
        }
        if self.is(Bug::AbsentReadsMain) && absent {
            return self.inner.read(main_of(stream), from, to).await;
        }
        Ok(slice)
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        let mut head = self.inner.head(self.keyed(stream)).await?;
        if self.is(Bug::HeadFirstInstant) {
            let all = self.read(stream, 0, None).await?;
            head.last_recorded_at = all
                .pages
                .first()
                .and_then(|p| p.meta.as_ref())
                .and_then(|m| m.recorded_at)
                .and_then(|at| at.time());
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

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.open_streams(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.inner.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        self.inner.backlog(hearers).await
    }
}

impl SnapshotStore for Broken {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

impl angzarr_ports::Store for Broken {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self.inner.runtime_store()
    }
}

impl PositionStore for Broken {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.inner.position(self.position_key(key)).await
    }

    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        let mut bent = Start {
            key: self.position_key(start.key),
            ..start
        };
        if self.is(Bug::StartAnywhere) {
            bent.position = self.inner.position(bent.key).await?;
        }
        if self.is(Bug::StartOutlivesItsTime) {
            bent.now = contract::at(1);
        }
        let answer = self.inner.start(bent).await?;
        let started = answer.here();
        let another = Some(Started(i64::MAX));
        let bent = match (self.bug, started, start.started) {
            (Bug::StartHoldsNobodyBack, None, None) => another,
            (Bug::StartGoesOnReplaced, None, went_on) => went_on,
            (Bug::FailureFreesTheStart, None, None) if !self.listed().await?.is_empty() => another,
            (Bug::StartIsAPosition, Some(_), _) => {
                let next = start.position + 1;
                contract::put(&self.inner, bent.key, next).await?;
                started
            }
            _ => started,
        };
        Ok(match (self.bug, bent, answer) {
            (_, Some(started), _) => Begun::Here(started),
            (Bug::StartSaysNoTime, ..) => Begun::Elsewhere(SignedDuration::ZERO),
            (_, None, answer) => answer,
        })
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        mut position: u64,
    ) -> Result<(), StoreError> {
        let key = self.position_key(key);
        if self.is(Bug::NotesAnywhere) {
            position = self.inner.position(key).await?;
        }
        self.inner.note_compensation(key, position).await?;
        match self.is(Bug::NoteIsAPosition) {
            true => contract::put(&self.inner, key, position + 1).await,
            false => Ok(()),
        }
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        let taken = self.is(Bug::FailureTakesTheNote) && !self.listed().await?.is_empty();
        let mut standing = self.inner.standing(self.position_key(key)).await?;
        standing.compensates &= !taken;
        if self.is(Bug::StandingIsReadApart) {
            // Read apart, the note first.
            tokio::task::yield_now().await;
            standing.position = self.inner.position(self.position_key(key)).await?;
        }
        Ok(standing)
    }
}

impl Broken {
    #[cfg(feature = "delete")]
    /// The head a delete of `stream` expecting `expected` is guarded by, as
    /// the bug bends it.
    async fn delete_guard(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        match self.bug {
            Bug::DeleteIgnoresTheHead => Ok(self.inner.head(stream).await?.next_sequence),
            Bug::DeleteGuardsByMain if stream.edition.is_some() => {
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
    #[cfg(feature = "delete")]
    async fn positions_on(&self, stream: StreamRef<'_>) -> Result<Vec<(String, u64)>, StoreError> {
        let puts = self.shared.positions.lock().unwrap().clone();
        let mut found = Vec::new();
        for (handler, s) in puts.iter().filter(|(_, s)| s.get() == stream) {
            let key = PositionKey {
                handler,
                stream: s.get(),
            };
            found.push((handler.clone(), self.inner.position(key).await?));
        }
        Ok(found)
    }

    /// Put each handler's position on `stream` back where `positions` say.
    #[cfg(feature = "delete")]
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
            let expected = self.inner.position(key).await?;
            let marks = [Mark {
                stream,
                expected,
                next,
            }];
            self.inner.write(Write::marks(&handler, &marks)).await?;
        }
        Ok(())
    }

    #[cfg(feature = "delete")]
    /// What a delete of `stream` refused at head `actual` takes anyway, as
    /// the bug bends it.
    async fn taken_despite_refusal(
        &self,
        stream: StreamRef<'_>,
        actual: u64,
    ) -> Result<(), StoreError> {
        match self.bug {
            Bug::RefusedDeleteTakesLetters => {
                let taken = (None, stream.to_cover());
                self.shared.taken.lock().unwrap().push(taken);
            }
            Bug::RefusedDeleteTakesPositions => {
                let zeroed = self.positions_on(stream).await?;
                let zeroed = zeroed.into_iter().map(|(handler, _)| (handler, 0));
                self.put_positions(stream, zeroed.collect()).await?;
            }
            Bug::RefusedDeleteTakesSnapshot => {
                // Delete at the head found, then put back all but the
                // snapshot: the events and the positions.
                let pages = self.inner.read(stream, 0, None).await?.pages;
                let kept = self.positions_on(stream).await?;
                self.inner
                    .delete(stream, actual, &EventMeta::default(), &[])
                    .await?;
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

#[cfg(feature = "delete")]
impl Delete for Broken {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        if self.is(Bug::DeleteIsANoOp) {
            return Ok(self.inner.head(stream).await?.next_sequence);
        }
        if self.is(Bug::HandsOverNoTrace) {
            drop(angzarr_ports::trace::taken());
        }
        let expected = self.delete_guard(stream, expected).await?;
        let nothing = EventMeta::default();
        let meta = match self.is(Bug::DeleteKeepsNoMeta) {
            true => &nothing,
            false => meta,
        };
        let snapshot = self.inner.read_snapshot(stream).await?;
        let letters = self.listed().await?;
        let taken = match self.bug {
            Bug::DeleteTakesPositions => self.positions_on(stream).await?,
            _ => Vec::new(),
        };
        let deleted = match self.inner.delete(stream, expected, meta, hearers).await {
            Err(refused @ StoreError::Conflict { actual, .. }) => {
                self.taken_despite_refusal(stream, actual).await?;
                return Err(refused);
            }
            deleted => deleted?,
        };
        self.shared
            .deleted_ever
            .lock()
            .unwrap()
            .push(stream.to_cover());
        if let (Bug::DeleteKeepsSnapshot, Some(s)) = (self.bug, snapshot) {
            contract::put_snapshot(&self.inner, stream, &s).await?;
        }
        if self.is(Bug::RepeatedDeleteTakesLetters) && deleted == 0 {
            let taken = (None, stream.to_cover());
            self.shared.taken.lock().unwrap().push(taken);
        }
        if self.is(Bug::DeleteKeepsLetters) {
            self.shared.left.lock().unwrap().extend(letters);
        }
        let zeroed = taken.into_iter().map(|(handler, _)| (handler, 0));
        self.put_positions(stream, zeroed.collect()).await?;
        Ok(deleted)
    }
}

/// Where delete is not enabled the store underneath refuses and keeps
/// everything; each bug lies about it or changes what it was to keep.
#[cfg(not(feature = "delete"))]
impl Delete for Broken {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        match self.bug {
            Bug::UnenabledDeleteAnswers => return Ok(0),
            Bug::UnenabledDeleteAppends => {
                let tombstone = [angzarr_ports::tombstone::page(expected, Default::default())];
                let write = Write::append(stream.aggregate, stream, expected, &tombstone);
                self.inner.write(write).await?;
            }
            Bug::UnenabledDeleteTakesSnapshot => {
                let deleted = contract::snapshot(0, "deleted");
                contract::put_snapshot(&self.inner, stream, &deleted).await?;
            }
            _ => {}
        }
        self.inner.delete(stream, expected, meta, hearers).await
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
            Ok(slice)
                if slice.last_recorded_at.is_none()
                    && self.store.is(Bug::ReadUnitAbsentReadsMain) =>
            {
                self.inner.read(main_of(stream), from, to).await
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
            Bug::LettersUnwatched | Bug::ImportUnwatched => Ok(ChangeToken::new([
                self.local.commits.load(Ordering::SeqCst),
                0,
            ])),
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
        until: Timestamp,
    ) -> Result<Slice, StoreError> {
        let mut until = until;
        if self.is(Bug::UntilTimeExclusive) {
            until -= SignedDuration::from_nanos(1);
        }
        self.inner.read_until_time(stream, until).await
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
        #[cfg(feature = "delete")]
        if self.is(Bug::ListStreamsKeepsDeleted) {
            all.clear();
            for cover in self.inner.covers(aggregate.unwrap_or("account")).await? {
                let head = self.inner.head(StreamRef::try_from(&cover)?).await?;
                all.push((cover, head.next_sequence));
            }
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
            let next = self.inner.position(key).await?;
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

impl DeadLetterStore for Broken {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let handler = handler.filter(|_| !self.is(Bug::ListingIgnoresHandler));
        let stream = stream.filter(|_| !self.is(Bug::ListingIgnoresStream));
        let stream = stream.map(|stream| match self.bug {
            Bug::ListingIgnoresEdition => main_of(stream).to_cover(),
            _ => stream.to_cover(),
        });
        let after = after.filter(|_| !self.is(Bug::ListingIgnoresAfter));
        let limit = limit.saturating_add(usize::from(self.is(Bug::ListingIgnoresLimit)));
        let listed = self.listed().await?.into_iter();
        Ok(listed
            .filter(|letter| handler.is_none_or(|handler| letter.handler == handler))
            .filter(|letter| {
                stream
                    .as_ref()
                    .is_none_or(|stream| letter.stream == *stream)
            })
            .filter(|letter| after.is_none_or(|after| letter.id > after))
            .take(limit)
            .collect())
    }

    async fn next_passing(
        &self,
        after: Option<(Timestamp, LetterId)>,
    ) -> Result<Option<(Timestamp, LetterId)>, StoreError> {
        let failed = |letter: &Letter| match self.bug {
            Bug::PassingByFirst => letter.first.at,
            _ => letter.latest.at,
        };
        let past = |next: &(Timestamp, LetterId)| match (self.bug, after) {
            (_, None) => true,
            (Bug::PassingById, Some(after)) => next.1 > after.1,
            (Bug::PassingOncePerInstant, Some(after)) => next.0 > after.0,
            (_, Some(after)) => *next > after,
        };
        let listed = self.listed().await?;
        let failures = self.shared.failures.lock().unwrap();
        let passes = |letter: &&Letter| match self.bug {
            Bug::PermanentPasses => true,
            Bug::FirstFailurePasses => failures
                .iter()
                .find(|first| (&first.handler, &first.stream) == (&letter.handler, &letter.stream))
                .is_some_and(|first| first.passes),
            _ => letter.passes,
        };
        let passing = listed.iter().filter(passes);
        let passing = passing.map(|letter| (failed(letter), letter.id));
        Ok(match self.is(Bug::PassingById) {
            true => passing.filter(past).min_by_key(|next| next.1),
            false => passing.filter(past).min(),
        })
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        let kept = self.inner.letters(None, None, None, usize::MAX).await?;
        match (self.bug, kept.iter().find(|letter| letter.id == id)) {
            (Bug::DiscardIsANoOp, found) => return Ok(found.is_some()),
            (Bug::DiscardTakesTheStreams, Some(found)) => {
                for other in kept.iter().filter(|one| one.stream == found.stream) {
                    self.inner.discard(other.id, true).await?;
                }
                return Ok(true);
            }
            _ => {}
        }
        self.inner.discard(id, forgets).await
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
        input => Uuid::try_from(input.input_id()?).ok(),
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

/// The stream an exported row is on (`None`: a suspension).
fn row_stream(row: &ExportRow) -> Option<&Cover> {
    match row {
        ExportRow::Page { stream, .. }
        | ExportRow::Snapshot { stream, .. }
        | ExportRow::Position { stream, .. }
        | ExportRow::Outbox { stream, .. }
        | ExportRow::Feed { stream, .. }
        | ExportRow::Fact { stream, .. } => Some(stream),
        ExportRow::DeadLetter { letter, .. } => Some(&letter.stream),
        ExportRow::SeenFact(_) | ExportRow::Suspension(_) => None,
    }
}

/// `rows` grouped by stream, in their order.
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
                let main = Cover {
                    edition: None,
                    ..stream.clone()
                };
                let mains: Vec<ExportRow> = all
                    .iter()
                    .filter_map(|r| match r {
                        ExportRow::Page {
                            stream: s,
                            sequence,
                            stored,
                        } if *s == main => Some(ExportRow::Page {
                            stream: stream.clone(),
                            sequence: *sequence,
                            stored: stored.clone(),
                        }),
                        _ => None,
                    })
                    .collect();
                group.splice(0..0, mains);
            }
            Bug::ExportPositionsOfEventStreamsOnly if !has_pages => {
                group.retain(|r| !matches!(r, ExportRow::Position { .. }));
            }
            Bug::ExportLettersOfEventStreamsOnly if !has_pages => {
                group.retain(|r| !matches!(r, ExportRow::DeadLetter { .. }));
            }
            Bug::ExportLettersById => group.sort_by_key(|row| match row {
                ExportRow::DeadLetter { letter, .. } => letter.id.0,
                _ => 0,
            }),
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
            if owned.get().to_cover() == *stream && self.inner.position(key).await? == 0 {
                group.insert(
                    at,
                    ExportRow::Position {
                        stream: stream.clone(),
                        handler: handler.clone(),
                        next: 0,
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

/// That each position of `rows` is on a stream of main,
/// or of an edition a page of `rows` is in: what
/// ImportRecordsNeedTheirEdition refuses.
fn records_in_editions_held(rows: &[ImportRow]) -> Result<(), StoreError> {
    let held = |name| (rows.iter().filter_map(page_row)).any(|(s, _)| s.edition == name);
    for row in rows {
        if let ImportRow::Position { stream, .. } = row {
            if stream.edition.is_some() && !held(stream.edition.clone()) {
                return Err(StoreError::malformed_stream(stream.clone()));
            }
        }
    }
    Ok(())
}

impl Broken {
    /// The rows as the import bug bends them, or the bug's own refusal.
    fn bent_import(&self, rows: &[ImportRow]) -> Result<Vec<ImportRow>, StoreError> {
        let mut rows = rows.to_vec();
        match self.bug {
            Bug::ImportRenumbersLetters => {
                let letters = rows.iter_mut().filter_map(|row| match row {
                    ImportRow::DeadLetter(letter) => Some(letter),
                    _ => None,
                });
                for (id, letter) in (1..).zip(letters) {
                    letter.id = LetterId(id);
                }
            }
            Bug::ImportForgetsPasses => {
                for row in &mut rows {
                    if let ImportRow::DeadLetter(letter) = row {
                        letter.passes = false;
                    }
                }
            }
            Bug::ImportForgetsBehind => {
                for row in &mut rows {
                    if let ImportRow::DeadLetter(letter) = row {
                        letter.behind = false;
                    }
                }
            }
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
            Bug::ImportRecordsNeedTheirEdition => records_in_editions_held(&rows)?,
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
            Bug::ImportDropsSnapshots => rows.retain(|r| !matches!(r, ImportRow::Snapshot { .. })),
            Bug::ImportDropsLetters => rows.retain(|r| !matches!(r, ImportRow::DeadLetter(_))),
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
        ImportRow::DeadLetter(l) => Some(format!("d{:?}{}", l.stream, l.handler)),
        ImportRow::Outbox {
            stream,
            hearer,
            sequence,
        } => Some(format!("o{stream:?}{hearer} {sequence}")),
        ImportRow::Suspension(s) => Some(format!("u{s:?}")),
        ImportRow::Page { .. }
        | ImportRow::Feed { .. }
        | ImportRow::Fact { .. }
        | ImportRow::SeenFact(_) => None,
    };
    let keys: Vec<Option<String>> = rows.iter().map(key).collect();
    (rows.into_iter().enumerate())
        .filter(|(i, _)| keys[*i].is_none() || !keys[i + 1..].contains(&keys[*i]))
        .map(|(_, row)| row)
        .collect()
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
fn bug_caught(check: &str, bug: impl std::fmt::Debug, outcome: Result<(), String>) {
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

mod buffer;
mod outbox;
mod rows;

// ------------------------------------------------- base: each check catches

/// Why: a store that takes what another refuses is one that an application cannot
/// leave.
#[test]
fn the_name_check_catches_a_store_that_takes_a_nul() {
    catches!(
        a_stream_with_a_nul_in_its_name_is_refused,
        broken,
        TakesAnyName
    );
}

/// Why: the order of judging is proven only if a store with any one part
/// judged ahead of its place is caught, by the section that holds that part.
#[test]
fn the_order_checks_catch_each_part_judged_ahead_of_its_place() {
    catches!(
        a_write_wrong_in_two_ways_is_refused_alike_by_every_store,
        broken,
        PositionsJudgedFirst,
    );
    catches!(
        a_write_wrong_in_its_failure_and_another_way_is_refused_alike_by_every_store,
        broken,
        FailureJudgedFirst,
        PositionsJudgedFirst,
    );
}

/// Why: a write may move one stream twice, and a store judging each mark over
/// what it holds has that wrong.
#[test]
fn the_check_of_a_stream_marked_twice_catches_a_store_judging_each_alone() {
    catches!(
        a_second_mark_on_a_stream_is_judged_over_the_first,
        broken,
        PositionsJudgedFirst,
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
    catches!(a_read_of_no_such_stream_is_empty, broken, AbsentWasRecorded);
    catches!(
        a_read_past_the_end_is_empty_but_for_the_last_events_time,
        broken,
        ForgetsTheLast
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
        IgnoresTheEdition,
        AbsentReadsMain,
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

/// Why: a start that two copies have, or that outlives its event, has a reactor act
/// twice at once, or not at all.
#[test]
fn the_start_checks_catch_one_that_is_nobodys_or_outlives_its_event() {
    catches!(
        a_reactors_start_is_one_copys_until_it_is_over,
        broken,
        StartHoldsNobodyBack,
        StartGoesOnReplaced,
        StartSaysNoTime,
    );
    catches!(
        a_start_ends_as_its_reactors_position_moves,
        broken,
        StartAnywhere,
        MoveLeavesAStart,
    );
    catches!(
        a_start_is_over_by_its_callers_time,
        broken,
        StartOutlivesItsTime,
        StartSaysNoTime,
    );
    catches!(
        a_start_is_no_position,
        broken,
        StartIsAPosition,
        PositionIgnoresHandler
    );
    catches!(
        processed_leaves_out_a_stream_only_begun_at,
        broken,
        StartIsAPosition
    );
    catches!(export_leaves_out_a_reactors_start, broken, StartIsAPosition);
    catches!(
        a_failed_event_leaves_its_reactors_start,
        broken,
        FailureFreesTheStart
    );
    catches!(
        two_copies_beginning_at_one_event_begin_one,
        broken_pair,
        StartHoldsNobodyBack
    );
}

/// Why: a note that is lost has a compensated command sent again, and one that outlives
/// its event has every later one looked up.
#[test]
fn the_note_checks_catch_one_that_is_lost_or_outlives_its_event() {
    catches!(
        a_compensation_is_noted_until_the_position_moves,
        broken,
        MoveLeavesANote,
        NoteIsAPosition,
    );
    catches!(
        a_compensation_is_noted_only_where_its_handler_stands,
        broken,
        NotesAnywhere,
        PositionIgnoresHandler,
    );
    catches!(
        processed_leaves_out_a_stream_only_noted_on,
        broken,
        NoteIsAPosition
    );
    catches!(
        export_leaves_out_a_compensations_note,
        broken,
        NoteIsAPosition
    );
    catches!(
        a_failed_event_leaves_its_compensations_note,
        broken,
        FailureTakesTheNote
    );
    catches!(
        a_note_and_a_position_that_moves_come_one_after_the_other,
        broken_pair,
        NotesAnywhere,
        MoveLeavesANote,
    );
    catches!(
        a_handler_stands_with_its_note_or_has_moved_on,
        broken_pair,
        StandingIsReadApart,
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
fn the_delete_checks_catch_what_a_delete_leaves() {
    #[cfg(feature = "delete")]
    catches!(
        a_delete_deletes_a_streams_events_snapshot_and_command_ids,
        broken,
        DeleteKeepsSnapshot,
        DeleteKeepsNoMeta,
        DeleteIsANoOp,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_delete_keeps_the_streams_positions,
        broken,
        DeleteTakesPositions
    );
    #[cfg(feature = "delete")]
    catches!(
        a_delete_deletes_a_snapshot_with_no_events,
        broken,
        DeleteKeepsSnapshot
    );
    #[cfg(feature = "delete")]
    catches!(
        a_deleted_stream_continues_after_its_tombstone,
        broken,
        DeleteIsANoOp
    );
    #[cfg(feature = "delete")]
    catches!(
        a_second_delete_keeps_the_first_tombstone,
        broken,
        DeleteIsANoOp
    );
}

/// Why: without the `delete` feature the port is visible and must refuse
/// and keep everything (the owner's rule): a store that answers
/// as if it deleted, or that changes the stream or its snapshot before
/// refusing, fails the check.
#[cfg(not(feature = "delete"))]
#[test]
fn the_not_enabled_check_catches_a_delete_that_answers_or_changes_history() {
    catches!(
        a_delete_is_not_enabled_and_removes_nothing,
        broken,
        UnenabledDeleteAnswers,
        UnenabledDeleteAppends,
        UnenabledDeleteTakesSnapshot,
    );
}

#[test]
fn the_delete_head_checks_catch_an_unguarded_delete() {
    #[cfg(feature = "delete")]
    catches!(
        a_delete_at_the_streams_head_removes_it,
        broken,
        DeleteIsANoOp,
        DeleteKeepsSnapshot,
        DeleteTakesPositions,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_delete_at_a_stale_head_is_a_conflict_and_removes_nothing,
        broken,
        DeleteIgnoresTheHead,
        RefusedDeleteTakesPositions,
        RefusedDeleteTakesSnapshot,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_delete_of_an_absent_stream_is_at_zero,
        broken,
        DeleteIgnoresTheHead,
        DeleteIsANoOp,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_delete_never_takes_the_positions_on_its_stream,
        broken,
        RefusedDeleteTakesPositions,
        DeleteTakesPositions,
        DeleteIgnoresTheHead,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_delete_is_of_one_editions_stream,
        broken,
        DeleteGuardsByMain,
        DeleteIgnoresTheHead,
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
    #[cfg(feature = "delete")]
    catches!(
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began,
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
    #[cfg(feature = "delete")]
    catches!(
        a_read_unit_keeps_a_stream_deleted_after_it_began,
        broken_pair,
        ReadUnitIsLive
    );
}

/// Why: a store that ties a handler's records to its own editions stops
/// every handler of another store's.
#[test]
fn the_record_checks_catch_a_store_that_ties_them_to_its_editions() {
    catches!(
        a_position_needs_no_edition_the_store_holds,
        broken,
        RecordsNeedTheirEdition,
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
        ImportDropsPositions,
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
        HandsOverNoEvents,
        HandsOverStaleHead,
    );
    catches!(
        a_slow_follower_costs_one_entry_for_each_stream_behind,
        broken,
        HandsOverNothing,
        HandsOverNoStart,
        HandsOverNoEvents,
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
    #[cfg(feature = "delete")]
    catches!(a_delete_is_handed_over, broken, HandsOverNothing);
    #[cfg(feature = "delete")]
    catches!(
        a_deletes_tombstone_is_handed_as_it_is_stored,
        broken,
        HandsOverNothing
    );
    #[cfg(feature = "delete")]
    catches!(
        a_deletes_trace_comes_beside_its_tombstone,
        broken,
        HandsOverNoTrace
    );
    catches!(
        what_a_follower_is_handed_is_what_is_stored,
        broken,
        HandsOverBareEvents
    );
    catches!(
        a_commits_trace_comes_beside_its_events_and_is_not_stored,
        broken,
        HandsOverNoTrace
    );
    catches!(a_failure_is_handed_to_nobody, broken, HandsOverFailures);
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
    #[cfg(feature = "delete")]
    catches!(
        list_streams_leaves_out_a_deleted_stream,
        broken,
        ListStreamsKeepsDeleted
    );
    catches!(
        processed_is_a_handlers_record_in_stream_order,
        broken,
        ProcessedAnyHandler,
        ProcessedKeepsZero,
        ProcessedReversed,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_handlers_record_outlives_a_delete_until_forgotten,
        broken,
        DeleteTakesPositions,
        ProcessedKeepsZero,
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
        a_read_of_no_such_stream_is_empty,
        a_read_past_the_end_is_empty_but_for_the_last_events_time,
        head_is_the_next_sequence_and_the_last_recorded_at,
        a_stream_is_aggregate_edition_and_root,
        covers_orders_main_first_then_by_edition_and_root,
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
        a_position_needs_no_edition_the_store_holds,
        a_read_unit_reads_a_stream_by_its_whole_key,
        a_change_token_changes_when_its_own_store_commits,
        read_until_time_is_the_prefix_recorded_by_then,
        list_streams_is_every_aggregates_covers_in_order,
        list_streams_for_an_aggregate_is_that_aggregates_covers,
        list_streams_answers_each_streams_head,
        processed_is_a_handlers_record_in_stream_order,
        export_yields_every_row_kind_once,
        export_orders_a_streams_pages_by_sequence_and_streams_as_list_streams,
        export_of_an_edition_stream_holds_only_its_own_rows,
        export_includes_positions_of_a_handler_no_one_names,
        export_includes_dead_letters_on_a_stream_with_no_events,
    );
    #[cfg(feature = "delete")]
    passes!(broken;
        a_delete_deletes_a_streams_events_snapshot_and_command_ids,
        a_delete_keeps_the_streams_positions,
        a_delete_deletes_a_snapshot_with_no_events,
        a_deleted_stream_continues_after_its_tombstone,
        a_delete_at_the_streams_head_removes_it,
        a_delete_at_a_stale_head_is_a_conflict_and_removes_nothing,
        a_delete_of_an_absent_stream_is_at_zero,
        a_delete_never_takes_the_positions_on_its_stream,
        a_delete_is_of_one_editions_stream,
        a_second_delete_keeps_the_first_tombstone,
        list_streams_leaves_out_a_deleted_stream,
        a_handlers_record_outlives_a_delete_until_forgotten,
        a_delete_takes_the_letters_on_its_stream,
        a_delete_of_a_deleted_stream_keeps_the_letter_about_the_delete,
        a_failure_on_an_event_deleted_meanwhile_is_refused,
    );
    passes!(broken_pair;
        export_is_one_moment_while_a_writer_writes,
        two_writers_racing_on_one_stream_land_one,
        a_read_unit_sees_the_store_as_it_began,
        a_read_unit_heads_and_snapshots_as_it_began,
        a_change_token_changes_when_another_handle_commits,
    );
    #[cfg(feature = "delete")]
    passes!(broken_pair;
        a_read_unit_keeps_a_stream_deleted_after_it_began,
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began,
    );
}

/// The dead-letter checks pass the honest wrapper too: what the bugs above
/// break, not the wrapper.
#[test]
fn an_honest_broken_store_passes_every_dead_letter_check() {
    passes!(broken;
        a_failed_event_is_kept_where_its_handler_stays,
        a_failure_again_counts_on_the_letter_and_says_why_it_failed_latest,
        a_position_moved_takes_its_letter_and_no_other,
        a_failure_where_its_handler_no_longer_stands_is_refused,
        a_failure_is_judged_where_its_writes_own_mark_leaves_its_handler,
        letters_are_listed_by_id_of_a_handler_and_of_a_stream,
        a_failure_is_handed_to_nobody,
        a_letter_kept_counted_and_gone_change_the_change_token,
        an_import_keeps_each_letters_id_and_new_ids_are_above_them,
        the_letters_that_can_pass_are_given_from_the_longest_failed,
        an_imported_letter_can_pass_as_it_did,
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
        a_read_unit_reads_a_stream_by_its_whole_key,
        broken,
        ReadUnitAbsentReadsMain,
    );
    #[cfg(feature = "delete")]
    catches!(
        a_read_unit_keeps_a_stream_deleted_after_it_began_through_one_handle,
        broken,
        ReadUnitIsLive
    );
    #[cfg(feature = "delete")]
    catches!(
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began_through_one_handle,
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
        two_copies_beginning_at_one_event_begin_one,
        a_note_and_a_position_that_moves_come_one_after_the_other,
        a_handler_stands_with_its_note_or_has_moved_on,
        a_change_token_changes_when_another_handle_commits,
        a_commit_through_another_handle_wakes_a_wait,
        a_read_unit_sees_the_store_as_it_began,
        a_read_unit_heads_and_snapshots_as_it_began,
        export_is_one_moment_while_a_writer_writes,
        two_copies_handing_in_at_one_place_land_one,
        two_copies_handing_in_of_no_feed_land_both,
        two_copies_handing_in_one_fact_take_it_in_once,
    );
    #[cfg(feature = "delete")]
    isolated!(
        a_read_unit_keeps_a_stream_deleted_after_it_began,
        a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began,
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

    use angzarr_ports::angzarr_proto::v1::{Cover, EventPage, Snapshot};
    use angzarr_ports::contract::{self, migration_content};
    use angzarr_ports::memory::{BackupSlot, MemoryStore};
    use angzarr_ports::migrate::{latest, plan_run, plan_undo, validate};
    use angzarr_ports::{
        AppliedMigration, Backup, EventStore, Migration, Migrations, PositionKey, PositionStore,
        SignedDuration, Slice, SnapshotStore, StoreError, StreamRef, Timestamp, Uuid, Write,
        Written,
    };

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
                installed_on: Timestamp::constant(self.clock.fetch_add(1, Ordering::Relaxed), 0),
                execution_time: SignedDuration::from_millis(1),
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
            self.with(|dbs| {
                dbs[target] = Db {
                    filled: true,
                    ledger,
                    data,
                    backups: Vec::new(),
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
                    self.with(|dbs| {
                        dbs[at].ledger[0].installed_on += SignedDuration::from_nanos(1)
                    });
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
                        row.installed_on += SignedDuration::from_nanos(1);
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

        async fn open_streams(
            &self,
            hearer: &str,
            after: Option<StreamRef<'_>>,
            limit: usize,
        ) -> Result<Vec<(Cover, u64)>, StoreError> {
            self.data.open_streams(hearer, after, limit).await
        }

        async fn waiting(
            &self,
            stream: StreamRef<'_>,
            hearer: &str,
            from: u64,
            limit: usize,
        ) -> Result<Vec<u64>, StoreError> {
            self.data.waiting(stream, hearer, from, limit).await
        }

        async fn backlog(
            &self,
            hearers: &[&str],
        ) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
            self.data.backlog(hearers).await
        }
    }

    impl SnapshotStore for SimStore {
        async fn read_snapshot(
            &self,
            stream: StreamRef<'_>,
        ) -> Result<Option<Snapshot>, StoreError> {
            self.data.read_snapshot(stream).await
        }
    }

    impl angzarr_ports::Store for SimStore {
        fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
            self.data.runtime_store()
        }
    }

    impl PositionStore for SimStore {
        async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
            self.data.position(key).await
        }

        async fn start(
            &self,
            start: angzarr_ports::Start<'_>,
        ) -> Result<angzarr_ports::Begun, StoreError> {
            self.data.start(start).await
        }

        async fn note_compensation(
            &self,
            key: PositionKey<'_>,
            position: u64,
        ) -> Result<(), StoreError> {
            self.data.note_compensation(key, position).await
        }

        async fn standing(
            &self,
            key: PositionKey<'_>,
        ) -> Result<angzarr_ports::Standing, StoreError> {
            self.data.standing(key).await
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

/// Why: a dead letter is there exactly as long as its event is unhandled: a
/// store that loses one, keeps one too long or tells one's tries wrongly
/// hides an unhandled event or invents one.
#[test]
fn the_dead_letter_checks_catch_a_letter_lost_kept_too_long_or_miscounted() {
    catches!(
        a_failed_event_is_kept_where_its_handler_stays,
        broken,
        FailureDropped,
    );
    catches!(
        a_failure_again_counts_on_the_letter_and_says_why_it_failed_latest,
        broken,
        FailureAgainIsAnother,
        FailureAgainReplaces,
    );
    catches!(
        a_position_moved_takes_its_letter_and_no_other,
        broken,
        StillMarkTakesTheLetter,
        MoveTakesEveryHandlersLetter,
        MoveLeavesTheLetter,
    );
    catches!(
        a_failure_where_its_handler_no_longer_stands_is_refused,
        broken,
        FailureUnconditional,
        FailureDropped,
    );
    catches!(
        a_write_refused_leaves_none_of_its_failure,
        broken,
        ConflictLandsFailure,
    );
    catches!(
        a_failure_is_judged_where_its_writes_own_mark_leaves_its_handler,
        broken,
        FailureJudgedFirst,
        FailureDropped,
        MoveTakesEveryHandlersLetter,
    );
    catches!(
        letters_are_listed_by_id_of_a_handler_and_of_a_stream,
        broken,
        ListingIgnoresHandler,
        ListingIgnoresStream,
        ListingIgnoresEdition,
        ListingIgnoresAfter,
        ListingIgnoresLimit,
        IdsArePositions,
    );
    catches!(
        the_letters_that_can_pass_are_given_from_the_longest_failed,
        broken,
        PermanentPasses,
        FirstFailurePasses,
        PassingByFirst,
        PassingById,
        PassingOncePerInstant,
        MoveLeavesTheLetter,
    );
    catches!(
        an_imported_letter_can_pass_as_it_did,
        broken,
        ImportForgetsPasses,
        PermanentPasses,
    );
    catches!(
        an_import_keeps_each_letters_id_and_new_ids_are_above_them,
        broken,
        ImportRenumbersLetters,
        ImportDropsLetters,
    );
}

/// Why (BUS-STUCK-008): a dead letter behind its handler is all that tells of what its
/// event had no taker for, and holds nothing up: a store that takes it with the position,
/// or has it hold the handler, hides that or stops a stream for nothing.
#[test]
fn the_checks_of_letters_behind_catch_one_lost_or_holding_its_handler() {
    catches!(
        letters_behind_a_handler_stay_wherever_it_moves,
        broken,
        MoveTakesLettersBehind,
        MoveLeavesTheLetter,
        BehindIsHeld,
    );
    catches!(
        a_letter_that_held_its_handler_is_the_one_behind_it,
        broken,
        HeldLetterIsAnother,
    );
    catches!(
        a_failure_behind_counts_on_its_own_letter,
        broken,
        HeldLetterIsAnother,
        BehindIsHeld,
        FailureDropped,
    );
    catches!(
        a_failure_behind_brings_no_letter_back,
        broken,
        DiscardIsANoOp,
        FailureDropped,
    );
    catches!(
        a_failure_behind_that_its_handler_has_not_passed_is_refused,
        broken,
        BehindIsHeld,
        FailureDropped,
    );
    catches!(
        a_letter_is_thrown_out_by_its_id_and_nothing_with_it,
        broken,
        DiscardIsANoOp,
        DiscardTakesTheStreams,
        IdsArePositions,
    );
    catches!(
        imported_letters_behind_a_handler_are_behind_it,
        broken,
        ImportForgetsBehind,
        ImportDropsLetters,
        MoveTakesLettersBehind,
    );
}

/// Why (C-1811): bytes a delete removed live on in a letter it left, or in one
/// written after it.
#[test]
#[cfg(feature = "delete")]
fn the_deleted_letter_checks_catch_deleted_bytes_kept_or_brought_back() {
    catches!(
        a_delete_takes_the_letters_on_its_stream,
        broken,
        DeleteKeepsLetters,
        RefusedDeleteTakesLetters,
    );
    catches!(
        a_delete_takes_the_letters_behind_a_handler_too,
        broken,
        DeleteKeepsLetters,
        DeletedFailureLands,
    );
    catches!(
        a_failure_on_an_event_deleted_meanwhile_is_refused,
        broken,
        DeletedFailureLands,
        FailureDropped,
    );
    catches!(
        a_delete_of_a_deleted_stream_keeps_the_letter_about_the_delete,
        broken,
        RepeatedDeleteTakesLetters,
    );
}

#[test]
fn the_letters_change_token_check_catches_letters_unwatched() {
    catches!(
        a_letter_kept_counted_and_gone_change_the_change_token,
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
fn the_edition_export_check_catches_mains_pages_under_an_editions() {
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
fn the_letter_export_check_catches_letters_lost_or_in_another_order() {
    catches!(
        export_includes_dead_letters_on_a_stream_with_no_events,
        broken,
        ExportLettersOfEventStreamsOnly,
        ExportLettersById,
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
fn the_deleted_stream_check_catches_an_import_refusing_every_hole() {
    catches!(
        an_import_takes_a_deleted_stream_as_deletes_leave_it,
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
    "put_snapshot",
    "put_failure",
    "every_letter",
];

/// Why: a check no broken store fails proves nothing, and nothing else
/// notices one added without a proof: every check a section runs is
/// caught here (`catches!`), and every `pub async fn` of the suite is a
/// check some section runs, or a helper.
#[test]
fn every_store_check_has_a_broken_store_that_fails_it() {
    let suite = include_str!("../../src/contract.rs");
    let here = [
        include_str!("meta.rs"),
        include_str!("meta/buffer.rs"),
        include_str!("meta/outbox.rs"),
        include_str!("meta/rows.rs"),
    ]
    .concat();
    let here: String = here.split_whitespace().collect();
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
