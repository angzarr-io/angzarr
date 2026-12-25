//! The `purge` feature: PURGING happens only with it; the port is in every
//! build, and without the feature every store here refuses it
//! (`StoreError::PurgeNotEnabled`, the suite's `purge_not_enabled`
//! section). READING a tombstone is in every build, so a default build
//! folds a store an older or a purge build wrote.

#![cfg(not(target_arch = "wasm32"))]

use angzarr_ports::contract::{append, main_stream, page};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{tombstone, EventStore};

/// Why: the owner's rule (2026-12-12) is that a history-destroying
/// operation is visible in every build, refusing where it is not enabled:
/// a caller written against the port compiles in either flavour, and a
/// store that dropped its implementation from one flavour fails here.
#[test]
fn every_build_offers_the_purge_port() {
    fn purges<T: angzarr_ports::Purge>() {}
    purges::<MemoryStore>();
    purges::<std::sync::Arc<MemoryStore>>();
    purges::<angzarr_ports::faulty::FaultyStore<MemoryStore>>();
}

#[tokio::test]
async fn a_build_of_any_flavour_reads_a_stream_that_holds_a_tombstone() {
    let store = MemoryStore::new();
    let s = main_stream("account", 1);
    append(
        &store,
        s,
        0,
        &[
            page(0, 1),
            page(1, 2),
            tombstone::page(2, Default::default()),
            page(3, 3),
        ],
    )
    .await
    .unwrap();
    let read = EventStore::read(&store, s, 0, None).await.unwrap();
    assert!(
        tombstone::is(&read.pages[2]),
        "the tombstone reads as an event"
    );
    assert_eq!(read.pages.len(), 4);
}
