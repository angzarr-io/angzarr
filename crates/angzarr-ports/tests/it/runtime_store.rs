//! The runtime store's suite proven able to fail, and its offer passed
//! through the handles a host wraps a store in.
//!
//! No shipped store here keeps the runtime's operational state (the owner:
//! no memory version of it now), so the suite is proven on `Kept`, this
//! file's own: `MemoryStore`'s rows and a set of suspensions beside them,
//! getting exactly one thing wrong, its [`Bug`]. A check "catches" a bug
//! when it panics on that store with anything but `todo!()`'s "not yet
//! implemented"; with no bug (`Honest`) `Kept` passes every check, so a
//! check that fails it fails it for its bug.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory", feature = "faulty")))]
compile_error!("the runtime store's tests need `contract`, `memory` and `faulty`: run `just test`");

use std::collections::BTreeSet;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use angzarr_ports::angzarr_proto::v1::{Cover, EventPage};
use angzarr_ports::contract::runtime_store as suite;
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    CommitNotify, CommitSignal, CommitWait, EventStore, Export, ExportRow, Follower, Import,
    ImportRow, Imported, RuntimeStore, Slice, StoreError, StreamRef, Suspension, Touched, Uuid,
    Write, Written,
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
    /// A suspension for every handler holds no handler.
    EveryHoldsNone,
    /// A resume lifts every suspension of its stream, whichever handler
    /// it names.
    ResumeLiftsTheScope,
    /// A resume of a suspension not in place answers success.
    ResumeOfNoneAnswers,
    /// A resume of one not in place is refused naming none.
    NotFoundNamesNone,
    /// A component's listing holds every component's.
    ListsOthers,
    /// A component's listing leaves out every handler's.
    ListOmitsEvery,
    /// A component's listing is in the order the suspensions were put.
    ListUnordered,
    /// It keeps suspensions and offers none.
    OffersNone,
    /// An export leaves the suspensions out.
    ExportOmits,
    /// An export gives the suspensions before the streams.
    ExportFirst,
    /// An import drops the suspensions, answering them landed.
    ImportDrops,
    /// An import's empty-target fence does not look at suspensions.
    ImportFenceIgnores,
    /// A suspension lifted is handed to no follower.
    ResumeHandsOverNothing,
    /// A suspension lifted hands over main's stream alone.
    ResumeHandsOverMainAlone,
    /// A suspension lifted hands over its root in every edition.
    ResumeHandsOverEveryEdition,
}

/// `MemoryStore`'s rows and a set of suspensions beside them: clones
/// share both.
#[derive(Clone)]
struct Kept {
    events: MemoryStore,
    suspensions: Arc<Mutex<Vec<Suspension>>>,
    signal: CommitSignal,
    bug: Bug,
}

fn kept(bug: Bug) -> Kept {
    Kept {
        events: MemoryStore::new(),
        suspensions: Arc::new(Mutex::new(Vec::new())),
        signal: CommitSignal::new(),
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

    fn held(&self) -> Vec<Suspension> {
        self.suspensions.lock().unwrap().clone()
    }

    /// Whether `suspension` holds `component` on `stream`, as this store
    /// (bug and all) judges it.
    fn covers(&self, suspension: &Suspension, component: &str, stream: StreamRef<'_>) -> bool {
        let handler = match &suspension.component {
            None => !self.is(Bug::EveryHoldsNone),
            Some(c) => c == component || self.is(Bug::ComponentIgnored),
        };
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
        let at = held.iter().position(|s| s == suspension);
        if self.is(Bug::ResumeLiftsTheScope) {
            held.retain(|s| s.scope() != suspension.scope());
            return Ok(());
        }
        match at {
            Some(at) => {
                held.remove(at);
                Ok(())
            }
            None if self.is(Bug::ResumeOfNoneAnswers) => Ok(()),
            None if self.is(Bug::NotFoundNamesNone) => {
                Err(Suspension::of_aggregate("").not_found())
            }
            None => Err(suspension.not_found()),
        }
    }

    /// The streams this store (bug and all) hands over as `suspension` is
    /// lifted, at their heads.
    async fn released(&self, suspension: &Suspension) -> Result<Vec<Touched>, StoreError> {
        let mut streams = Vec::new();
        let Some(held) = suspension.stream() else {
            return Ok(streams);
        };
        for cover in self.events.covers(&suspension.aggregate).await? {
            let stream = StreamRef::try_from(&cover)?;
            let edition = if self.is(Bug::ResumeHandsOverMainAlone) {
                stream.edition.is_none()
            } else {
                stream.edition == held.edition || self.is(Bug::ResumeHandsOverEveryEdition)
            };
            if stream.root != held.root || !edition {
                continue;
            }
            let head = self.events.head(stream).await?.next_sequence;
            streams.push(Touched {
                stream: cover,
                head,
            });
        }
        Ok(streams)
    }
}

impl RuntimeStore for Kept {
    async fn suspend(&self, suspension: &Suspension) -> Result<(), StoreError> {
        let mut held = self.suspensions.lock().unwrap();
        if held.contains(suspension) {
            if self.is(Bug::SuspendAgainRefused) {
                return Err(StoreError::ImportTargetNotEmpty);
            }
            if !self.is(Bug::KeptTwice) {
                return Ok(());
            }
        }
        held.push(suspension.clone());
        Ok(())
    }

    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.lift(suspension)?;
        let released = self.released(suspension).await?;
        if !self.is(Bug::ResumeHandsOverNothing) && !released.is_empty() {
            self.signal.wrote(&released);
        }
        Ok(())
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspension>, StoreError> {
        let mut listed: Vec<Suspension> = (self.held().into_iter())
            .filter(|s| match &s.component {
                None => !self.is(Bug::ListOmitsEvery),
                Some(c) => c == component || self.is(Bug::ListsOthers),
            })
            .collect();
        if !self.is(Bug::ListUnordered) {
            listed.sort();
        }
        Ok(listed)
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        Ok((self.held().iter()).any(|s| self.covers(s, component, stream)))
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
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.events.write(write).await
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
    fn runtime_store(&self) -> Option<&dyn angzarr_ports::DynRuntimeStore> {
        if self.is(Bug::OffersNone) {
            return None;
        }
        Some(self)
    }
}

impl angzarr_ports::SnapshotStore for Kept {
    async fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Option<angzarr_ports::angzarr_proto::v1::Snapshot>, StoreError> {
        self.events.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.events.read_reactor_state(key).await
    }
}

impl angzarr_ports::PositionStore for Kept {
    async fn position(
        &self,
        key: angzarr_ports::PositionKey<'_>,
    ) -> Result<angzarr_ports::Position, StoreError> {
        self.events.position(key).await
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, angzarr_ports::Position, Vec<angzarr_ports::LetterId>)>, StoreError>
    {
        self.events.waiting(handler).await
    }
}

impl Export for Kept {
    fn backend(&self) -> &str {
        "kept"
    }

    /// The streams' rows, then the suspensions in their order, then the
    /// outbox.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        let rows = self.events.export().await?;
        let (outbox, streams): (Vec<ExportRow>, Vec<ExportRow>) =
            (rows.into_iter()).partition(|row| matches!(row, ExportRow::Outbox(_)));
        let mut held = self.held();
        held.sort();
        let suspensions: Vec<ExportRow> = if self.is(Bug::ExportOmits) {
            Vec::new()
        } else {
            held.into_iter().map(ExportRow::Suspension).collect()
        };
        Ok(if self.is(Bug::ExportFirst) {
            suspensions
                .into_iter()
                .chain(streams)
                .chain(outbox)
                .collect()
        } else {
            streams
                .into_iter()
                .chain(suspensions)
                .chain(outbox)
                .collect()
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

#[test]
fn the_every_handler_check_catches_one_holding_none() {
    catches_runtime!(
        a_suspension_for_every_handler_holds_each_handler,
        kept,
        EveryHoldsNone,
        RootIgnored,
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
fn the_listing_check_catches_another_components_a_missing_every_or_no_order() {
    catches_runtime!(
        a_components_suspensions_are_its_own_and_every_handlers_in_order,
        kept,
        ListsOthers,
        ListOmitsEvery,
        ListUnordered,
    );
}

/// Why: a runtime holds its store as a plain store; one that keeps
/// suspensions and offers none is a runtime that suspends nothing.
#[test]
fn the_offer_check_catches_a_store_that_offers_none() {
    catches_runtime!(a_store_keeping_runtime_state_offers_it, kept, OffersNone);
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

#[test]
fn the_follow_check_catches_a_resume_handing_over_another_stream_or_none() {
    catches_runtime!(
        a_lifted_suspension_hands_over_its_stream_alone,
        kept,
        ResumeHandsOverNothing,
        ResumeHandsOverMainAlone,
        ResumeHandsOverEveryEdition,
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
}

// ------------------------------------------------------- passed through

/// Why: a host holds its store behind an `Arc`; a handle that hid the
/// store's runtime state would have every suspension lost to a runtime
/// holding the store as a plain store.
#[tokio::test]
async fn a_shared_store_offers_the_runtime_state_its_store_keeps() {
    let store = Arc::new(kept(Bug::Honest));
    let offered = EventStore::runtime_store(&store).expect("offered through the Arc");
    let suspension = Suspension::of_aggregate("order");
    offered.suspend(&suspension).await.unwrap();
    assert_eq!(
        RuntimeStore::suspensions(&store, "summary").await,
        Ok(vec![suspension])
    );
}

/// Why: a caller's tests wrap a store in `FaultyStore` to fault its
/// writes; a wrapper that hid the runtime state underneath would test a
/// runtime with nothing suspendable, and one that made it up over a store
/// keeping none would hide that store's gap.
#[tokio::test]
async fn the_faulty_store_passes_through_the_runtime_state_underneath() {
    let over_kept = FaultyStore::new(kept(Bug::Honest));
    let offered = over_kept.runtime_store().expect("the store underneath's");
    offered
        .suspend(&Suspension::of_aggregate("order"))
        .await
        .unwrap();
    assert_eq!(
        over_kept.inner().held(),
        [Suspension::of_aggregate("order")],
        "the store underneath's own"
    );
    assert!(FaultyStore::new(MemoryStore::new())
        .runtime_store()
        .is_none());
    assert!(EventStore::runtime_store(&MemoryStore::new()).is_none());
}
