use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{Cause, EventStore, StoreError, StreamRef, Uuid, Write};
use angzarr_proto::v1::RuntimeCondition;

use super::Observed;
use crate::DiagnosticToWire;

fn cause() -> Cause {
    Cause::new("x-disk", [])
}

fn observed() -> (Observed<FaultyStore<MemoryStore>>, RuntimeConditions) {
    let conditions = RuntimeConditions::new();
    let store = Observed::new(FaultyStore::new(MemoryStore::new()), conditions.clone());
    (store, conditions)
}

/// An empty append to a stream at 0: a write that lands nothing but
/// commits.
async fn append(store: &Observed<FaultyStore<MemoryStore>>) -> Result<(), StoreError> {
    let stream = StreamRef::main("order", Uuid::from_bytes([1; 16]));
    store
        .write(Write::append("order", stream, 0, &[]))
        .await
        .map(drop)
}

/// Decision 14.164 (`health.md` §4): the failed write is the probe. A write
/// the store's medium refuses sets UNWRITABLE, with that failure; the next
/// write that commits clears it, and the runtime is ready again with no
/// heartbeat row written.
#[tokio::test]
async fn a_write_the_medium_refuses_sets_unwritable_until_a_write_commits() {
    let (store, conditions) = observed();
    let full = StoreError::unwritable(cause());
    store.inner().fail([Fault::Error(full.clone())]);
    assert_eq!(append(&store).await, Err(full.clone()));
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::Unwritable as i32]
    );
    assert_eq!(
        conditions.readiness().failures[0].cause,
        Some(full.to_wire())
    );
    assert!(conditions.statuses().liveness, "a restart frees no disk");

    append(&store).await.expect("the medium has room again");
    assert!(conditions.readiness().conditions.is_empty());
}

/// `health.md` §4: lock contention never sets UNWRITABLE: it passes, and
/// counting it would flap readiness under load.
#[tokio::test]
async fn contention_sets_nothing() {
    let (store, conditions) = observed();
    store.inner().fail([Fault::Unavailable]);
    assert!(append(&store).await.is_err());
    assert!(conditions.readiness().conditions.is_empty());
}

/// `health.md` §4: a refusal the store is sure of (a conflict) clears
/// UNWRITABLE: another writer committed meanwhile.
#[tokio::test]
async fn a_refusal_the_store_is_sure_of_clears_unwritable() {
    let (store, conditions) = observed();
    store.inner().fail([
        Fault::Error(StoreError::unwritable(cause())),
        Fault::Conflict,
    ]);
    assert!(append(&store).await.is_err());
    assert!(conditions.holds(RuntimeCondition::Unwritable));
    assert!(matches!(
        append(&store).await,
        Err(StoreError::Conflict { .. })
    ));
    assert!(!conditions.holds(RuntimeCondition::Unwritable));
}

/// `health.md` §3 and §5: a read the medium refuses is STORE_UNREADABLE,
/// never UNWRITABLE, cleared by the next read answered; a store lost on
/// any call is STORE_LOST, which takes liveness down; damage is
/// STORE_DAMAGED, readiness only. Neither of the last two is cleared by a
/// later success: only a restart mends them.
#[test]
fn a_read_sets_unreadable_and_a_lost_or_damaged_store_stays_so() {
    let (store, conditions) = observed();
    let refused: Result<(), StoreError> = Err(StoreError::unwritable(cause()));
    assert!(store.answered(refused).is_err());
    assert_eq!(
        conditions.readiness().conditions,
        vec![RuntimeCondition::StoreUnreadable as i32]
    );
    assert!(store.answered(Ok(())).is_ok());
    assert!(conditions.readiness().conditions.is_empty());

    let lost: Result<(), StoreError> = Err(StoreError::Lost { cause: cause() });
    assert!(store.answered(lost).is_err());
    let damaged: Result<(), StoreError> = Err(StoreError::Damaged { cause: cause() });
    assert!(store.wrote(damaged).is_err());
    assert!(store.wrote(Ok(())).is_ok());
    assert!(store.answered(Ok(())).is_ok());
    assert_eq!(
        conditions.readiness().conditions,
        vec![
            RuntimeCondition::StoreDamaged as i32,
            RuntimeCondition::StoreLost as i32
        ]
    );
    assert!(!conditions.statuses().liveness);
}

/// Why: decision 14.164 (`health.md` section 4): the watch judges
/// STORE_LOCKED from the outcomes of this process's writes, so a watched
/// store tells it each: contention (the transient class) continues a run,
/// a commit ends it and clears STORE_LOCKED. Without the telling, a store
/// locked by another process would never drain the runtime.
#[tokio::test]
async fn a_watched_store_tells_its_watch_of_contention_and_commits() {
    let conditions = RuntimeConditions::new();
    let watch = std::sync::Arc::new(crate::WriteWatch::new(conditions.clone()));
    let store = Observed::new(FaultyStore::new(MemoryStore::new()), conditions.clone())
        .watched(std::sync::Arc::clone(&watch));
    store.inner().fail([Fault::Unavailable, Fault::Unavailable]);
    assert!(append(&store).await.is_err());
    watch.tick();
    assert!(append(&store).await.is_err());
    watch.tick();
    assert!(conditions.holds(RuntimeCondition::StoreLocked));
    assert!(
        !conditions.holds(RuntimeCondition::Unwritable),
        "contention is never unwritable"
    );
    append(&store).await.expect("the other process let go");
    assert!(!conditions.holds(RuntimeCondition::StoreLocked));
}
