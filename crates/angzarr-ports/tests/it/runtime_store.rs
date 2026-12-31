//! The runtime store's suite proven able to fail, and its offer passed
//! through the handles a host wraps a store in.
//!
//! The suite is proven on `Kept`, this file's own: `MemoryStore`'s rows, and
//! its own suspensions and count beside them, getting exactly one thing
//! wrong, its [`Bug`]. A check "catches" a bug
//! when it panics on that store with anything but `todo!()`'s "not yet
//! implemented"; with no bug (`Honest`) `Kept` passes every check, so a
//! check that fails it fails it for its bug.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory", feature = "faulty")))]
compile_error!("the runtime store's tests need `contract`, `memory` and `faulty`: run `just test`");

use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroU32;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use angzarr_ports::angzarr_proto::v1::{Cover, EventMeta, EventPage};
use angzarr_ports::contract::runtime_store as suite;
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    CommitNotify, CommitSignal, CommitWait, DeadLetterStore, Delete, EventStore, Export, ExportRow,
    FailedEvent, Follower, Import, ImportRow, Imported, Letter, LetterId, RuntimeStore, Slice,
    Store, StoreError, StreamRef, Suspended, Suspension, Timestamp, Touched, Uuid, Write, Written,
};

/// What a [`Kept`] store gets wrong: one bug each.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    /// None: every check passes it.
    Honest,
    /// A suspension put again is refused.
    SuspendAgainRefused,
    /// A suspension put again is kept twice, so one resume leaves one.
    KeptTwice,
    /// A stream's suspension holds its root in every edition.
    EditionIgnored,
    /// A stream's suspension holds every root of its aggregate.
    RootIgnored,
    /// A suspension holds the same root of every aggregate.
    AggregateIgnored,
    /// A suspension holds every handler, whichever it names.
    ComponentIgnored,
    /// A suspension of the whole aggregate holds no stream.
    AggregateHoldsNothing,
    /// A resume lifts every suspension of its stream, whichever handler
    /// it names.
    ResumeLiftsTheScope,
    /// A resume of a suspension not in place answers success.
    ResumeOfNoneAnswers,
    /// A resume of one not in place is refused naming none.
    NotFoundNamesNone,
    /// A component's listing holds every component's.
    ListsOthers,
    /// A component's listing is in the order the suspensions were put.
    ListUnordered,
    /// It keeps suspensions and offers another store's.
    OffersAnothers,
    /// An export leaves the suspensions out.
    ExportOmits,
    /// An export gives the suspensions before the streams.
    ExportFirst,
    /// An import drops the suspensions, answering them landed.
    ImportDrops,
    /// An import's empty-target fence does not look at suspensions.
    ImportFenceIgnores,
    /// A suspension put again is in place since then.
    SinceMoves,
    /// An aggregate's suspension of no aggregate holds no stream: a whole
    /// handler's holds nothing.
    HandlerHoldsNothing,
    /// A suspension lifted hands its aggregate's streams to every follower.
    ResumeHandsOver,
    /// No failure suspends.
    NeverSuspends,
    /// It suspends one stream before the limit.
    SuspendsEarly,
    /// It suspends one stream after the limit.
    SuspendsLate,
    /// Each failure at or past the limit says it suspended.
    SaysAgain,
    /// It is suspended since the epoch, not since its failure.
    SinceTheEpoch,
    /// A failure said not to count does.
    CountsEveryFailure,
    /// Every handler's letters count for each.
    CountsOthers,
    /// It counts the failures written, whatever became of their letters.
    CountsFailures,
    /// A failure that does not count takes its handler's letters out of the
    /// count.
    LatestDecides,
    /// A refused failure counts, and suspends.
    CountsRefused,
    /// A resume of a whole handler leaves its letters counting.
    ResumeKeepsCounts,
    /// A resume of anything clears the counts of its component's letters.
    AnyResumeClears,
    /// A resume of a whole handler lifts every suspension of it.
    WholeResumeLiftsAll,
    /// An imported letter counts no more.
    ImportForgetsCounts,
    /// A delete lifts every suspension.
    DeleteLifts,
}

/// `MemoryStore`'s rows and a set of suspensions beside them: clones
/// share both.
#[derive(Clone)]
struct Kept {
    events: MemoryStore,
    suspensions: Arc<Mutex<Vec<Suspended>>>,
    /// Each failure written that counts, by its handler: what
    /// [`Bug::CountsFailures`] counts.
    failures: Arc<Mutex<Vec<String>>>,
    signal: CommitSignal,
    /// The store whose suspensions [`Bug::OffersAnothers`] offers.
    another: Option<Arc<Kept>>,
    bug: Bug,
}

fn kept(bug: Bug) -> Kept {
    Kept {
        events: MemoryStore::new(),
        suspensions: Arc::new(Mutex::new(Vec::new())),
        failures: Arc::new(Mutex::new(Vec::new())),
        signal: CommitSignal::new(),
        another: (bug == Bug::OffersAnothers).then(|| Arc::new(kept(Bug::Honest))),
        bug,
    }
}

/// Two handles on one store.
fn kept_pair(bug: Bug) -> (Kept, Kept) {
    let one = kept(bug);
    (one.clone(), one)
}

/// Two handles that share nothing.
fn isolated_pair(bug: Bug) -> (Kept, Kept) {
    (kept(bug), kept(bug))
}

impl Kept {
    fn is(&self, bug: Bug) -> bool {
        self.bug == bug
    }

    fn held(&self) -> Vec<Suspended> {
        self.suspensions.lock().unwrap().clone()
    }

    /// Whether `suspension` holds `component` on `stream`, as this store
    /// (bug and all) judges it.
    fn covers(&self, suspension: &Suspension, component: &str, stream: StreamRef<'_>) -> bool {
        let handler = suspension.component == component || self.is(Bug::ComponentIgnored);
        if suspension.is_of_handler() {
            return handler && !self.is(Bug::HandlerHoldsNothing);
        }
        let aggregate = suspension.aggregate == stream.aggregate || self.is(Bug::AggregateIgnored);
        let root = match suspension.stream() {
            None => !self.is(Bug::AggregateHoldsNothing),
            Some(held) => {
                (held.root == stream.root || self.is(Bug::RootIgnored))
                    && (held.edition == stream.edition || self.is(Bug::EditionIgnored))
            }
        };
        handler && aggregate && root
    }

    fn lift(&self, suspension: &Suspension) -> Result<(), StoreError> {
        let mut held = self.suspensions.lock().unwrap();
        let at = held.iter().position(|s| s.suspension == *suspension);
        if self.is(Bug::ResumeLiftsTheScope) {
            held.retain(|s| s.suspension.scope() != suspension.scope());
            return Ok(());
        }
        if self.is(Bug::WholeResumeLiftsAll) && suspension.is_of_handler() {
            held.retain(|s| s.suspension.component != suspension.component);
            return Ok(());
        }
        match at {
            Some(at) => {
                held.remove(at);
                Ok(())
            }
            None if self.is(Bug::ResumeOfNoneAnswers) => Ok(()),
            None if self.is(Bug::NotFoundNamesNone) => {
                Err(Suspension::of_aggregate("", "").not_found())
            }
            None => Err(suspension.not_found()),
        }
    }

    /// `component`'s letters count no more: `MemoryStore`'s own doing, at the
    /// resume of a suspension put in place for it.
    async fn clear_counts(&self, component: &str) -> Result<(), StoreError> {
        let suspension = Suspension::of_handler(component);
        let since = Timestamp::default();
        let suspended = Suspended { suspension, since };
        self.events.suspend(&suspended).await?;
        (self.events.resume_suspension(&suspended.suspension)).await
    }

    /// How many streams stop `handler`, as this store (bug and all) counts.
    async fn stopped(&self, handler: &str) -> Result<usize, StoreError> {
        if self.is(Bug::CountsFailures) {
            let failures = self.failures.lock().unwrap();
            return Ok(failures.iter().filter(|of| *of == handler).count());
        }
        let letters = self.events.letters(None, None, None, usize::MAX).await?;
        let mine = |letter: &&Letter| letter.handler == handler || self.is(Bug::CountsOthers);
        Ok((letters.iter().filter(mine))
            .filter(|letter| letter.counts)
            .count())
    }

    /// Whether `failure`, `owner`'s, suspended it, as this store (bug and all)
    /// judges it.
    async fn suspended_by(
        &self,
        owner: &str,
        failure: &FailedEvent<'_>,
    ) -> Result<bool, StoreError> {
        let Some(limit) = failure.counts else {
            return Ok(false);
        };
        self.failures.lock().unwrap().push(owner.to_string());
        let limit = limit.get() as usize;
        let limit = match self.bug {
            Bug::NeverSuspends => usize::MAX,
            Bug::SuspendsEarly => limit - 1,
            Bug::SuspendsLate => limit + 1,
            _ => limit,
        };
        if self.stopped(owner).await? < limit {
            return Ok(false);
        }
        let suspension = Suspension::of_handler(owner);
        let mut held = self.suspensions.lock().unwrap();
        if held.iter().any(|s| s.suspension == suspension) {
            return Ok(self.is(Bug::SaysAgain));
        }
        let since = match self.bug {
            Bug::SinceTheEpoch => Timestamp::UNIX_EPOCH,
            _ => failure.failure.at,
        };
        held.push(Suspended { suspension, since });
        Ok(true)
    }
}

/// A limit no test reaches: `MemoryStore` keeps what counts and suspends
/// nobody.
const NEVER: Option<NonZeroU32> = Some(NonZeroU32::MAX);

impl RuntimeStore for Kept {
    async fn suspend(&self, suspended: &Suspended) -> Result<(), StoreError> {
        let mut held = self.suspensions.lock().unwrap();
        let there = (held.iter_mut()).find(|s| s.suspension == suspended.suspension);
        if let Some(there) = there {
            if self.is(Bug::SuspendAgainRefused) {
                return Err(StoreError::ImportTargetNotEmpty);
            }
            if self.is(Bug::SinceMoves) {
                there.since = suspended.since;
            }
            if !self.is(Bug::KeptTwice) {
                return Ok(());
            }
        }
        held.push(suspended.clone());
        Ok(())
    }

    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.lift(suspension)?;
        let whole = suspension.is_of_handler() && !self.is(Bug::ResumeKeepsCounts);
        if whole || self.is(Bug::AnyResumeClears) {
            self.clear_counts(&suspension.component).await?;
        }
        if self.is(Bug::ResumeHandsOver) {
            let streams = self.events.covers(&suspension.aggregate).await?;
            let handed: Vec<_> = (streams.into_iter())
                .map(|stream| Touched::at(stream, 1))
                .collect();
            self.signal.wrote(&handed);
        }
        Ok(())
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspended>, StoreError> {
        let mut listed: Vec<Suspended> = (self.held().into_iter())
            .filter(|s| s.suspension.component == component || self.is(Bug::ListsOthers))
            .collect();
        if !self.is(Bug::ListUnordered) {
            listed.sort_by(|a, b| a.suspension.cmp(&b.suspension));
        }
        Ok(listed)
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        Ok((self.held().iter()).any(|s| self.covers(&s.suspension, component, stream)))
    }
}

impl DeadLetterStore for Kept {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        self.events.letters(handler, stream, after, limit).await
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let given = self
            .events
            .letters_given_again(handler, stream, after, limit);
        given.await
    }

    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        self.events.give_again(id, at).await
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.events.discard(id, forgets).await
    }
}

impl Delete for Kept {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let deleted = self.events.delete(stream, expected, meta, hearers).await?;
        if self.is(Bug::DeleteLifts) {
            self.suspensions.lock().unwrap().clear();
        }
        Ok(deleted)
    }
}

impl CommitNotify for Kept {
    fn next_commit(&self) -> CommitWait {
        self.events.next_commit()
    }

    /// Of the suspensions alone.
    fn follow(&self) -> Follower {
        self.signal.follow()
    }
}

impl EventStore for Kept {
    async fn write(&self, mut write: Write<'_>) -> Result<Written, StoreError> {
        let Some(failure) = write.failure else {
            return self.events.write(write).await;
        };
        let counts = failure.counts.is_some() || self.is(Bug::CountsEveryFailure);
        write.failure = Some(FailedEvent {
            counts: NEVER.filter(|_| counts),
            ..failure
        });
        let written = self.events.write(write).await;
        if written.is_err() && self.is(Bug::CountsRefused) {
            let alone = Write {
                failure: write.failure,
                ..Write::by(write.owner)
            };
            self.events.write(alone).await?;
            self.suspended_by(write.owner, &failure).await?;
        }
        let written = written?;
        if !counts && self.is(Bug::LatestDecides) {
            self.clear_counts(write.owner).await?;
        }
        let suspended = written.dead_letter && self.suspended_by(write.owner, &failure).await?;
        Ok(Written {
            suspended,
            ..written
        })
    }
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.events.read(stream, from, to).await
    }
    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.events.find_command(stream, command_id).await
    }
    async fn probe(&self) -> Result<(), StoreError> {
        self.events.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.events.covers(aggregate).await
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.events.open_streams(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.events.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        self.events.backlog(hearers).await
    }
}

impl angzarr_ports::Store for Kept {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self.another.as_deref().unwrap_or(self)
    }
}

impl angzarr_ports::SnapshotStore for Kept {
    async fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Option<angzarr_ports::angzarr_proto::v1::Snapshot>, StoreError> {
        self.events.read_snapshot(stream).await
    }
}

impl angzarr_ports::PositionStore for Kept {
    async fn position(&self, key: angzarr_ports::PositionKey<'_>) -> Result<u64, StoreError> {
        self.events.position(key).await
    }

    async fn start(
        &self,
        start: angzarr_ports::Start<'_>,
    ) -> Result<angzarr_ports::Begun, StoreError> {
        self.events.start(start).await
    }

    async fn note_compensation(
        &self,
        key: angzarr_ports::PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.events.note_compensation(key, position).await
    }

    async fn standing(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::Standing, StoreError> {
        self.events.standing(key).await
    }
}

impl Export for Kept {
    fn backend(&self) -> &str {
        "kept"
    }

    /// The streams' rows, then the suspensions in their order.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        let streams = self.events.export().await?;
        let mut held = self.held();
        held.sort_by(|a, b| a.suspension.cmp(&b.suspension));
        let suspensions: Vec<ExportRow> = if self.is(Bug::ExportOmits) {
            Vec::new()
        } else {
            held.into_iter().map(ExportRow::Suspension).collect()
        };
        Ok(match self.is(Bug::ExportFirst) {
            true => [suspensions, streams].concat(),
            false => [streams, suspensions].concat(),
        })
    }
}

impl Import for Kept {
    /// The suspensions put aside, the rest landed by the store
    /// underneath, then the suspensions put in place.
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let fenced = !self.held().is_empty() && !self.is(Bug::ImportFenceIgnores);
        if fenced {
            return Err(StoreError::ImportTargetNotEmpty);
        }
        let (suspensions, rest): (Vec<ImportRow>, Vec<ImportRow>) =
            (rows.iter().cloned()).partition(|row| matches!(row, ImportRow::Suspension(_)));
        let mut rest = rest;
        for row in &mut rest {
            if let ImportRow::DeadLetter(letter) = row {
                letter.counts &= !self.is(Bug::ImportForgetsCounts);
            }
        }
        let mut imported = self.events.import(&rest).await?;
        if self.is(Bug::ImportDrops) {
            imported.suspensions = suspensions.len() as u64;
            return Ok(imported);
        }
        for row in suspensions {
            if let ImportRow::Suspension(suspension) = row {
                self.suspensions.lock().unwrap().push(suspension);
                imported.suspensions += 1;
            }
        }
        Ok(imported)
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

/// Require `check` to pass the honest store, then to catch each bug, on a
/// fresh store or pair from `make`.
macro_rules! catches_runtime {
    ($check:ident, $make:ident, $($bug:ident),+ $(,)?) => {
        // A catch proves something only if the same store with no bug
        // passes the check.
        if let Err(why) = run(suite::$check($make(Bug::Honest))) {
            panic!("{} fails an honest store: {why}", stringify!($check));
        }
        $(
            if let Err(why) = caught(suite::$check($make(Bug::$bug))) {
                panic!("{} on a store that {:?}: {why}", stringify!($check), Bug::$bug);
            }
        )+
    };
}

// ---------------------------------------------------------- each catches

/// Why: "a suspension already in place is answered success, unchanged":
/// one refused again fails the operator's retry, and one kept twice
/// survives its resume.
#[test]
fn the_put_twice_check_catches_a_refusal_or_a_second_row() {
    catches_runtime!(
        a_suspension_put_twice_is_in_place_once,
        kept,
        SuspendAgainRefused,
        KeptTwice,
        SinceMoves,
    );
}

/// Why: a stream's suspension that spills onto another edition, root, aggregate or handler, hands a suspended handler its
/// events or holds one the operator never named.
#[test]
fn the_stream_scope_check_catches_a_scope_too_narrow_or_too_wide() {
    catches_runtime!(
        a_stream_suspension_holds_its_stream_in_its_edition_alone,
        kept,
        EditionIgnored,
        RootIgnored,
        AggregateIgnored,
        ComponentIgnored,
    );
}

#[test]
fn the_aggregate_scope_check_catches_an_aggregate_holding_nothing_or_another() {
    catches_runtime!(
        an_aggregate_suspension_holds_every_stream_of_it,
        kept,
        AggregateHoldsNothing,
        AggregateIgnored,
        ComponentIgnored,
    );
}

/// Why: ResumeSuspension lifts exactly the one it names; a store lifting
/// the scope's others releases streams the operator still holds.
#[test]
fn the_exact_resume_check_catches_a_resume_of_the_whole_scope() {
    catches_runtime!(
        a_resume_lifts_exactly_the_suspension_it_names,
        kept,
        ResumeLiftsTheScope,
    );
    catches_runtime!(
        a_handlers_resume_leaves_every_narrower_suspension,
        kept,
        WholeResumeLiftsAll,
    );
}

#[test]
fn the_not_found_check_catches_a_silent_or_unnamed_refusal() {
    catches_runtime!(
        a_resume_of_a_suspension_not_in_place_is_refused_naming_it,
        kept,
        ResumeOfNoneAnswers,
        NotFoundNamesNone,
        ResumeLiftsTheScope,
    );
}

#[test]
fn the_listing_check_catches_another_components_or_no_order() {
    catches_runtime!(
        a_components_suspensions_are_its_own_in_order,
        kept,
        ListsOthers,
        ListUnordered,
    );
}

/// Why: a runtime asks what its store offers; were that not what the store
/// suspends in, no suspension would hold.
#[test]
fn the_offer_check_catches_a_store_that_offers_anothers() {
    catches_runtime!(
        a_store_keeping_runtime_state_offers_it,
        kept,
        OffersAnothers
    );
}

/// Why: a suspension is durable where the store is: one handle's that
/// another (another process) does not see is no suspension.
#[test]
fn the_shared_handles_check_catches_handles_that_share_nothing() {
    if let Err(why) = run(suite::a_suspension_through_one_handle_holds_on_another(
        kept_pair(Bug::Honest),
    )) {
        panic!("an honest pair fails: {why}");
    }
    if let Err(why) = caught(suite::a_suspension_through_one_handle_holds_on_another(
        isolated_pair(Bug::Honest),
    )) {
        panic!("an isolated pair: {why}");
    }
}

/// Why: decision 14.165: an export carries the suspensions; one that
/// drops them moves a store without what suspended its handlers.
#[test]
fn the_export_check_catches_suspensions_dropped_or_misplaced() {
    catches_runtime!(
        an_export_carries_every_suspension_after_the_streams_in_order,
        kept,
        ExportOmits,
        ExportFirst,
    );
}

#[test]
fn the_import_checks_catch_suspensions_dropped_or_unfenced() {
    catches_runtime!(an_imported_suspension_is_in_place, kept, ImportDrops);
    catches_runtime!(
        an_import_into_a_store_holding_only_a_suspension_is_refused,
        kept,
        ImportFenceIgnores,
    );
}

/// Why (C-1716): a store that holds a whole handler on no stream, or every
/// other handler with it, suspends the wrong one.
#[test]
fn the_whole_handler_check_catches_a_scope_of_nothing_or_of_every_handler() {
    catches_runtime!(
        a_handlers_suspension_holds_every_stream_of_every_aggregate,
        kept,
        HandlerHoldsNothing,
        ComponentIgnored,
        ResumeOfNoneAnswers,
    );
}

#[test]
fn the_follow_check_catches_a_resume_handing_streams_over() {
    catches_runtime!(a_resume_is_handed_to_nobody, kept, ResumeHandsOver);
}

/// Why (C-1716): each is a way to stop a handler that should go on, to let one
/// go on that should stop, or to alert twice.
#[test]
fn the_limit_check_catches_a_suspension_early_late_or_said_again() {
    catches_runtime!(
        the_failure_that_reaches_the_limit_suspends_its_whole_handler,
        kept,
        NeverSuspends,
        SuspendsEarly,
        SuspendsLate,
        SaysAgain,
        SinceTheEpoch,
        CountsEveryFailure,
        CountsOthers,
    );
}

#[test]
fn the_counting_checks_catch_failures_counted_and_not_the_streams_stopped() {
    catches_runtime!(a_stream_that_fails_again_counts_once, kept, CountsFailures);
    catches_runtime!(
        a_letter_counts_while_it_rests,
        kept,
        CountsEveryFailure,
        CountsFailures,
        LatestDecides,
    );
    catches_runtime!(a_refused_failure_suspends_nobody, kept, CountsRefused);
}

#[test]
fn the_resume_count_check_catches_counts_kept_or_cleared_by_any_resume() {
    catches_runtime!(
        after_a_handlers_resume_only_newly_stopped_streams_count,
        kept,
        ResumeKeepsCounts,
        AnyResumeClears,
    );
}

#[test]
fn the_two_handles_check_catches_a_suspension_said_by_both_or_by_neither() {
    catches_runtime!(
        two_handles_at_the_last_stream_suspend_once,
        kept_pair,
        SaysAgain,
        NeverSuspends,
    );
}

#[test]
fn the_counted_import_check_catches_letters_that_count_no_more() {
    catches_runtime!(
        an_imported_letter_counts_as_it_did,
        kept,
        ImportForgetsCounts,
    );
}

#[cfg(feature = "delete")]
#[test]
fn the_counted_delete_check_catches_a_deleted_stream_counted_or_a_delete_that_lifts() {
    catches_runtime!(
        a_deleted_stream_counts_no_more_and_lifts_nothing,
        kept,
        CountsFailures,
        DeleteLifts,
    );
}

/// Why: a check no broken store fails proves nothing: every check the
/// arms run is named in `CHECKS` and caught here.
#[test]
fn every_runtime_store_check_has_a_broken_store_that_fails_it() {
    let kit = include_str!("../../src/runtime_store_contract.rs");
    let at = kit
        .find("macro_rules! runtime_store_contract")
        .expect("the suite's macro");
    let mut armed = Vec::new();
    for list in kit[at..].split("$f;").skip(1) {
        let list = &list[..list.find(");").expect("a list ends")];
        armed.extend(
            (list.split(','))
                .map(str::trim)
                .filter(|c| {
                    !c.is_empty() && c.chars().all(|ch| ch.is_ascii_lowercase() || ch == '_')
                })
                .map(str::to_string),
        );
    }
    let listed: BTreeSet<&str> = suite::CHECKS.iter().copied().collect();
    let armed_set: BTreeSet<&str> = armed.iter().map(String::as_str).collect();
    assert_eq!(armed_set, listed, "CHECKS names every check the arms run");
    let here: String = include_str!("runtime_store.rs")
        .split_whitespace()
        .collect();
    for check in suite::CHECKS {
        let proven = here.contains(&format!("catches_runtime!({check},"))
            || here.contains(&format!("suite::{check}("));
        assert!(proven, "{check} has no broken store");
    }
}

// ------------------------------------------------- the honest store passes

mod an_honest_store_passes_the_suite {
    use super::*;
    angzarr_ports::runtime_store_contract!(#[tokio::test], kept(Bug::Honest));
    mod shared {
        use super::*;
        angzarr_ports::runtime_store_contract!(
            shared_handles,
            #[tokio::test],
            kept_pair(Bug::Honest)
        );
    }
    mod export {
        use super::*;
        angzarr_ports::runtime_store_contract!(export, #[tokio::test], kept(Bug::Honest));
    }
    mod import {
        use super::*;
        angzarr_ports::runtime_store_contract!(import, #[tokio::test], kept(Bug::Honest));
    }
    mod follow {
        use super::*;
        angzarr_ports::runtime_store_contract!(follow, #[tokio::test], kept(Bug::Honest));
    }
    mod counted {
        use super::*;
        angzarr_ports::runtime_store_contract!(counted, #[tokio::test], kept(Bug::Honest));
    }
    mod counted_import {
        use super::*;
        angzarr_ports::runtime_store_contract!(counted_import, #[tokio::test], kept(Bug::Honest));
    }
    #[cfg(feature = "delete")]
    mod counted_delete {
        use super::*;
        angzarr_ports::runtime_store_contract!(counted_delete, #[tokio::test], kept(Bug::Honest));
    }
}

// ------------------------------------------------------- passed through

/// `summary` suspended on every stream of `order`.
fn whole_order() -> Suspended {
    Suspended {
        suspension: Suspension::of_aggregate("order", "summary"),
        since: Timestamp::default(),
    }
}

/// Why: a host holds its store behind an `Arc`; a handle that hid the
/// store's runtime state would have every suspension lost to a runtime
/// holding the store as a plain store.
#[tokio::test]
async fn a_shared_store_offers_the_runtime_state_its_store_keeps() {
    let store = Arc::new(kept(Bug::Honest));
    let offered = Store::runtime_store(&store);
    let suspended = whole_order();
    offered.suspend(&suspended).await.unwrap();
    assert_eq!(
        RuntimeStore::suspensions(&store, "summary").await,
        Ok(vec![suspended])
    );
}

/// Why: a caller's tests wrap a store in `FaultyStore` to fault its
/// writes; one that offered other runtime state than the store's underneath
/// would test a runtime whose suspensions hold nothing.
#[tokio::test]
async fn the_faulty_store_passes_through_the_runtime_state_underneath() {
    let over_kept = FaultyStore::new(kept(Bug::Honest));
    let offered = over_kept.runtime_store();
    offered.suspend(&whole_order()).await.unwrap();
    assert_eq!(
        over_kept.inner().held(),
        [whole_order()],
        "the store underneath's own"
    );
}
