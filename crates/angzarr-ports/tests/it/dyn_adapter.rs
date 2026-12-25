//! The dyn twin a caller holds (RULED(15)): `DynReadUntilTime`, boxing the
//! backend's own answer.
//!
//! Run over `MemoryStore`.

#![cfg(not(target_arch = "wasm32"))]

#[cfg(not(all(feature = "contract", feature = "memory")))]
compile_error!("run `just test` (every feature)");

use std::sync::Arc;

use angzarr_ports::contract::{at, correlated, main_stream};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{DynReadUntilTime, EventStore, Write};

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
