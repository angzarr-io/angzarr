//! A self-positioned projector's store positions are off on every path
//! (decision 14.172): the runtime never reads, lists or writes a position
//! under its name, whatever moves it. Each test runs one path over a
//! [`FaultyStore`] that records every call on the projector's positions
//! ([`FaultyStore::forbid_positions`]) and fails on any: a second copy of
//! its position in the store is a second source of truth that disagrees
//! with its own after any crash between the two commits.

use crate::Settings;
use std::sync::Arc;

use angzarr_bus::Bus as _;
use angzarr_ports::faulty::{FaultyStore, PositionTouch};

use super::*;
use crate::toys::{every_behind, Scope};
use crate::{OnHandlerFailure, RuntimeMemory};

/// A store whose positions for [`VIEW`] are forbidden.
fn guarded() -> FaultyStore<MemoryStore> {
    let store = FaultyStore::new(MemoryStore::new());
    store.forbid_positions(VIEW);
    store
}

/// Fails the test, naming every call made on [`VIEW`]'s store positions.
fn untouched(store: &FaultyStore<MemoryStore>, path: &str) {
    let touches: Vec<PositionTouch> = store.position_touches();
    assert!(
        touches.is_empty(),
        "{path}: the store's position for a self-positioned projector was touched: {touches:#?}"
    );
}

/// Account 1's first `n` commands handled over `store` with no projector
/// registered: history the projector has yet to see.
fn written(store: &FaultyStore<MemoryStore>, n: u128) {
    let without = Arc::new(registry());
    for k in 1..=n {
        handled(store, &without, nth(k), k as i64);
    }
}

/// Why: a SIMPLE call names its projector and hands it the call's events
/// itself; where it reads the projector's position from must be the
/// projector, never the store, or a store position of 0 hands it its
/// history again.
#[test]
fn a_sync_calls_named_hand_keeps_off_the_store_position() {
    let store = guarded();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(ours.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    for n in 1..=2 {
        let synced = kernel
            .handle_sync(&store, nth(n), &[VIEW.to_string()], &at(n as i64))
            .ready();
        synced.expect("projected");
    }
    let driven = crate::Driven::new(kernel);
    let synced = driven
        .handle_sync(&store, nth(3), &[VIEW.to_string()], &at(3))
        .ready();
    synced.expect("projected");
    assert_eq!(viewed.view(&cover("account", 1)), [0, 1, 2]);
    untouched(&store, "sync");
}

/// Why: a bus driven after each call reads the projector's mark from its
/// subscription's tracker; a tracker lost on the way reads the store.
#[test]
fn a_driven_bus_keeps_off_the_store_position() {
    let store = guarded();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    for n in 1..=3 {
        handled(&store, &ours, nth(n), n as i64);
    }
    assert_eq!(viewed.view(&cover("account", 1)), [0, 1, 2]);
    untouched(&store, "driven");
}

/// Why: a drive with a served bus's semantics (retries, the failure
/// setting) runs the same tracker through another lane.
#[tokio::test]
async fn a_drive_with_served_semantics_keeps_off_the_store_position() {
    let store = guarded();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(ours.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    let driven = crate::Driven::serving(kernel);
    for n in 1..=3 {
        let answered = driven
            .handle::<Account, _>(&store, nth(n), &at(n as i64))
            .await;
        assert!(answered.is_ok(), "{answered:?}");
    }
    assert_eq!(viewed.view(&cover("account", 1)), [0, 1, 2]);
    untouched(&store, "served drive");
}

/// Why: a served bus reads every mark of a subscription at its start and a
/// stream's as it fills it; both must be the projector's own.
#[tokio::test]
async fn a_served_bus_keeps_off_the_store_position() {
    let store = guarded();
    written(&store, 3);
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0]);
    let registry = Arc::new(registry());
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(no_retries()));
    let every = std::time::Duration::from_secs(3600);
    let following = angzarr_bus::Following::FullScan;
    let host = Host::new(&store, &kernel, &Never, every, following);
    let mut bus = Bus::new(host.pushed_by(&store));
    let projector = crate::toys::held(viewed.clone());
    let credit = angzarr_bus::Credit::new(std::num::NonZeroUsize::new(1).unwrap());
    let scope = angzarr_bus::Scope::aggregate("account");
    let subscription = angzarr_bus::Subscription::projector(scope, credit, projector);
    bus.subscribe(subscription).unwrap();
    bus.standing().ask(VIEW, stream.clone(), 3);
    let (handle, stop) = angzarr_bus::stop();
    let report = move |report: &angzarr_bus::Report<'_>| {
        if let angzarr_bus::Report::Handled { sequence: 2, .. } = report {
            handle.fire();
        }
    };
    let served = bus.serve(stop, report);
    let served = tokio::time::timeout(std::time::Duration::from_secs(60), served);
    served.await.expect("served in time").expect("served");
    assert_eq!(viewed.view(&stream), [0, 1, 2]);
    untouched(&store, "served bus");
}

/// Why: an operator's catch-up finds where the projector is behind, hands
/// it from there, and answers where it ended; a rebuild clears it first.
/// Each of those reads is its own ask.
#[test]
fn a_triggered_catch_up_keeps_off_the_store_position() {
    let store = guarded();
    written(&store, 3);
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0]);
    let ours = Arc::new(viewing(&viewed));
    let kernel = Kernel::new(Settings::new(ours.clone()));
    let behind = kernel.behind_streams(&store, VIEW, None).ready();
    assert_eq!(behind.unwrap().len(), 1, "behind on account 1");
    let scope = every_behind();
    (kernel.catch_up(&store, VIEW, scope, &at(30)).ready()).unwrap();
    assert_eq!(viewed.view(&stream), [0, 1, 2]);
    let scope = Scope::Stream(stream.clone());
    (kernel
        .catch_up_from_start(&store, VIEW, scope, &at(31))
        .ready())
    .unwrap();
    assert_eq!(viewed.view(&stream), [0, 1, 2], "rebuilt");
    untouched(&store, "catch-up");
}

/// The projector parked on account 1 under PARK (its business code
/// broken, a served drive), then mended: what a restart's lift and the
/// dead-letter admin find.
struct ParkedView {
    viewed: Viewed,
    registry: Arc<Registry>,
    memory: Arc<RuntimeMemory>,
    log: Arc<MemoryDeadLetters>,
}

impl ParkedView {
    fn new(store: &FaultyStore<MemoryStore>) -> ParkedView {
        let viewed = Viewed::default();
        let parked = ParkedView {
            registry: Arc::new(viewing(&viewed)),
            viewed,
            memory: Arc::default(),
            log: Arc::new(MemoryDeadLetters::new()),
        };
        handled(store, &parked.registry, nth(1), 1);
        parked.viewed.db().broken = true;
        let driven = parked.kernel();
        for n in 2..=3 {
            let _answered = (driven.handle::<Account, _>(store, nth(n), &at(n as i64))).ready();
        }
        parked.viewed.db().broken = false;
        parked
    }

    /// A kernel as the application serving the projector runs it.
    fn kernel(&self) -> crate::Driven<'_> {
        crate::Driven::serving(self.bare())
    }

    fn bare(&self) -> Kernel {
        Kernel::new(
            Settings::new(self.registry.clone())
                .log_with(self.log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(OnHandlerFailure::Park),
        )
        .remember_in(Arc::clone(&self.memory))
    }

    /// The one letter the store keeps.
    fn letter(&self, store: &FaultyStore<MemoryStore>) -> angzarr_ports::KeptLetter {
        let kept = (crate::DeadLetterStore::kept_letters(store, None, usize::MAX))
            .ready()
            .unwrap();
        let [letter] = kept.as_slice() else {
            panic!("one letter: {kept:?}");
        };
        letter.clone()
    }
}

/// Why: a start catches a parked handler its marks do not halt up on what
/// it is behind on; for this projector, behind by its own answer.
#[test]
fn a_restart_lift_keeps_off_the_store_position() {
    let store = guarded();
    let parked = ParkedView::new(&store);
    let fresh = Kernel::new(
        Settings::new(parked.registry.clone())
            .log_with(parked.log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Park),
    );
    let _parked_by = parked.letter(&store);
    let lifted = fresh.lift_at_restart(&store, &at(40)).ready();
    untouched(&store, "restart lift");
    let ours: Vec<_> = (lifted.iter())
        .filter(|lifted| lifted.handler == VIEW)
        .map(|lifted| lifted.caught.is_ok())
        .collect();
    assert_eq!(ours, [true], "lifted and caught up: {lifted:?}");
}

/// Why: a replay of a letter holding the projector finds whether it holds
/// it by where the projector is, hands it from there, and judges it
/// applied by where it then is: every one the projector's answer.
#[test]
fn a_dead_letter_replay_keeps_off_the_store_position() {
    let store = guarded();
    let parked = ParkedView::new(&store);
    let letter = parked.letter(&store);
    let replayed = (parked.bare().replay_dead_letter(&store, letter.id, &at(50))).ready();
    untouched(&store, "dlq replay");
    let replayed = replayed.expect("replayed");
    let replay = replayed.replay.expect("the replay recorded");
    assert_eq!(
        replay.outcome(),
        angzarr_proto_transport_distributed::v1::ReplayOutcome::Applied
    );
    assert_eq!(parked.viewed.view(&cover("account", 1)), [0, 1, 2]);
}

/// Why: a delete of a letter holding the projector finds whether it holds
/// it by where the projector is; the runtime has no position of its to
/// move.
#[test]
fn a_dead_letter_delete_keeps_off_the_store_position() {
    let store = guarded();
    let parked = ParkedView::new(&store);
    let letter = parked.letter(&store);
    let deleted = (parked.bare().delete_dead_letter(&store, letter.id, &at(50))).ready();
    untouched(&store, "dlq delete");
    assert_eq!(deleted.expect("deleted"), crate::toys::removed());
}

/// Why: a purge's tombstone is handed to the projector as any event, from
/// its own answer; nothing marks it past the tombstone in the store.
#[cfg(feature = "purge")]
#[test]
fn a_purges_tombstone_keeps_off_the_store_position() {
    let store = guarded();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    for n in 1..=3 {
        handled(&store, &ours, nth(n), n as i64);
    }
    let stream = cover("account", 1);
    let kernel = crate::Driven::new(Kernel::new(Settings::new(ours.clone())));
    let sampled = at(10);
    let purged = kernel.purge(&store, crate::toys::sref(&stream), 3, &sampled);
    assert_eq!(purged.ready().unwrap(), 3);
    assert!(viewed.view(&stream).is_empty(), "its rows dropped");
    untouched(&store, "purge");
}

/// Why: a start drives the restart read, every subscription's marks read
/// to find what it owes; the projector's are its own.
#[tokio::test]
async fn a_start_keeps_off_the_store_position() {
    let store = guarded();
    written(&store, 3);
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0]);
    let ours = Arc::new(viewing(&viewed));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(ours.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    let driven = crate::Driven::new(kernel);
    let started = driven.drive(&store, None, None).await;
    assert!(started.is_ok(), "{started:?}");
    untouched(&store, "start");
}
