//! What is kept decoded, and the store: a purge.

use std::sync::Arc;

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{Opaque, Purge as _};

use super::*;
use crate::event_hub::fixture::{append_to, key, now};

/// Why: what is kept decoded must never stand in for the store: an event a
/// purge deleted is a miss however recently it was decoded, and a second
/// handler of the same events is given the tombstone alone.
#[test]
fn an_event_deleted_after_it_was_decoded_is_not_handed_from_memory() {
    let store = Arc::new(MemoryStore::new());
    let key = key(1);
    append_to(&store, key.cover(), 2);
    let events = Events::new(Arc::clone(&store), Arc::new(Opaque));
    let handed = || match now(events.book(&key, 0, PAGE, 2)).expect("read") {
        Read::Book(book, _) => book.pages.iter().map(Page::plain_sequence).collect(),
        Read::Missing(_) | Read::End | Read::Unasked => Vec::new(),
    };
    assert_eq!(handed(), [0, 1], "decoded");

    now(store.purge(key.at(), 2, &Default::default())).expect("purged");

    assert_eq!(handed(), [2], "the tombstone, read from the store");
}
