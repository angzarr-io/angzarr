//! A copy of a handler that its host stops while the target of its message is away.
//!
//! Why: in the cluster such a copy took the whole time that the platform gives a pod to
//! stop, waiting for a target that may be away for hours. The broker has the event, and
//! brings it to whoever is there; the copy has nothing to stay for.

use std::sync::Arc;
use std::time::Duration;

use super::direct_tests::Does;
use super::feeds_tests::{there, Broker, POLICY};
use super::first_time_tests::{
    letters, recorded, rule, stands, trying, until, Door, Files, Kept, Kind, BANK, STOCK,
};
use crate::testing::{FaultyStore, MemoryStore};
use crate::toys::cover;

/// The time that its host gives it.
const WITHIN: Duration = Duration::from_secs(20);

/// A copy whose target is away is told to stop, and is done long before its time. The next
/// one, its target there again, handles the event once.
async fn leaves<S: Kept>(kind: Kind, store: S) {
    let broker = Broker::default();
    let there = there(&broker);
    let door = Door::of(&there);
    let store = Arc::new(FaultyStore::new(store));
    let _bank = there.started().await;
    let copy = trying(0, &door, &broker, rule(kind, false, None).0);
    let stock = cover("stock", STOCK);
    let away = std::iter::repeat_n(Does::Away, 999);
    copy.desk.answers(&stock, away);
    let live = copy.started_over(&store).await;
    there.records("bank", BANK, 10).await;
    until("tried", async || !copy.desk.reached(&stock).is_empty()).await;

    let began = tokio::time::Instant::now();
    live.stops_within(WITHIN).await;
    let took = began.elapsed();
    assert!(took < WITHIN / 4, "{kind:?}: {took:?}");
    live.crash().await;
    assert_eq!(stands(&store).await, 0, "{kind:?}");
    assert!(!broker.owes_nothing(POLICY), "{kind:?}: the broker has it");

    // What it answered as it went the broker heard; what is left is another's.
    broker.breaks();
    let next = trying(0, &door, &broker, rule(kind, false, None).0);
    let live = next.started_over(&store).await;
    until("handled", async || stands(&store).await == 1).await;
    live.quiet().await;
    assert_eq!(recorded(&store, STOCK).await, 1, "{kind:?}");
    assert_eq!(letters(&store).await, [], "{kind:?}");
}

/// Why: see the module.
#[tokio::test(start_paused = true)]
async fn a_copy_whose_target_is_away_stops_at_once() {
    for kind in [Kind::Policy, Kind::Reactor] {
        leaves(kind, MemoryStore::new()).await;
    }
}

/// Why: as in memory; a reactor's start is given back there by a write of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_whose_target_is_away_stops_at_once_over_sqlite() {
    let files = Files::new();
    for kind in [Kind::Policy, Kind::Reactor] {
        leaves(kind, files.another().await).await;
    }
}

/// Why: as over SQLite; this is the store that several copies share.
#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_whose_target_is_away_stops_at_once_over_postgres() {
    for kind in [Kind::Policy, Kind::Reactor] {
        leaves(kind, crate::server_tests::store().await).await;
    }
}
