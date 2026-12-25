//! The store ports' shared handles, beyond the conformance suite: an
//! `Arc` of a store is that store, every call forwarded to it.

use std::sync::Arc;

use crate::memory::MemoryStore;
use crate::EventStore;

/// Why: a host holds its store behind an `Arc`, and a kernel relays an
/// event handler's messages through the store's outbox: a handle that hid
/// it would leave them unsent.
#[test]
fn a_shared_store_offers_the_outbox_its_store_keeps() {
    let store = Arc::new(MemoryStore::new());
    assert!(EventStore::outbox(&store).is_some());
}
