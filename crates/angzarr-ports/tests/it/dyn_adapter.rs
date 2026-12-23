//! The dyn twins a caller holds (RULED(15)): `DynReadUntilTime` and
//! `DynOutbox`, each boxing the backend's own answer.
//!
//! Run over `MemoryStore`.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("run `just test` (every feature)");

use std::sync::Arc;

use angzarr_ports::contract::{at, command, correlated, entry, main_stream};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{DynOutbox, DynReadUntilTime, EventStore, Mark, Write};

/// Why: angzarr-reads holds the time-travel read as
/// `Arc<dyn DynReadUntilTime>`; the boxed call must answer the store's own
/// prefix, not another.
#[tokio::test]
async fn reads_until_a_time_are_served_through_dyn() {
    let store = MemoryStore::new();
    let s = main_stream("account", 1);
    let pages = [correlated(0, 1, 7), correlated(1, 2, 8)];
    EventStore::write(&store, Write::append(s.aggregate, s, 0, &pages))
        .await
        .unwrap();
    let until: Arc<dyn DynReadUntilTime> = Arc::new(store);
    assert_eq!(
        until.read_until_time(s, &at(0)).await.unwrap().pages,
        [correlated(0, 1, 7)]
    );
}

/// Why: a relay drains the outbox through `Arc<dyn DynOutbox>`, the type
/// `EventStore::outbox` answers; what a step's write put there must be
/// pending through it, and cleared by it.
#[tokio::test]
async fn the_outbox_is_written_and_drained_through_dyn() {
    let store = MemoryStore::new();
    let relay: Arc<dyn DynOutbox> = Arc::new(store.clone());
    let positions = [Mark {
        stream: main_stream("order", 1),
        expected: 0,
        next: 1,
        waiting: None,
    }];
    let entries = [entry(1, "policy", 1)];
    EventStore::write(
        &store,
        Write {
            marks: &positions,
            outbox: &entries,
            ..Write::by("policy")
        },
    )
    .await
    .unwrap();
    assert_eq!(relay.pending(10).await, Ok(vec![entry(1, "policy", 1)]));
    assert_eq!(relay.clear("policy", &[command(1)]).await, Ok(1));
}
