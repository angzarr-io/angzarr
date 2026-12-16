//! The store ports' shared handles, beyond the conformance suite: an
//! `Arc` of a store is that store, every call forwarded to it.

use std::sync::Arc;

use crate::memory::MemoryStore;
use crate::EventStore;

/// Why: a host holds its store behind an `Arc`, and a kernel relays a
/// process manager's outputs through the store's outbox, refusing to run
/// one over a store that keeps none (decision 14.118). A handle that hid
/// its store's outbox would have every process manager refused over a
/// store that keeps one.
#[test]
fn a_shared_store_offers_the_outbox_its_store_keeps() {
    let store = Arc::new(MemoryStore::new());
    assert!(EventStore::outbox(&store).is_some());
}

/// Why: a replay's outcome is stored and exported by its name, and only a
/// replay that landed (APPLIED or DUPLICATE) releases its letter's hold
/// and stops it counting (decisions 14.162 and 14.165). A name read back
/// as another outcome would record a failed replay as applied; a FAILED
/// or PENDING replay taken as landed would release a stream still owed.
#[test]
fn each_replay_outcome_is_read_back_by_its_name_and_only_applied_or_duplicate_landed() {
    use crate::ReplayOutcome;
    for outcome in ReplayOutcome::ALL {
        assert_eq!(ReplayOutcome::named(outcome.name()), Some(outcome));
        assert!(outcome.name().starts_with("REPLAY_OUTCOME_"));
    }
    assert_eq!(ReplayOutcome::named("REPLAY_OUTCOME_UNSPECIFIED"), None);
    let landed: Vec<_> = (ReplayOutcome::ALL.into_iter())
        .filter(|o| o.landed())
        .collect();
    assert_eq!(landed, [ReplayOutcome::Applied, ReplayOutcome::Duplicate]);
}
