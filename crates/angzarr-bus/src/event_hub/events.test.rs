//! What a reading of the store brings.

use std::sync::Arc;

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::Purge as _;

use super::*;
use crate::event_hub::fixture::{append_to, key, now};

/// Why: what was read before must never stand in for the store: an event that a
/// purge deleted is gone however recently it was read, and a second handler of
/// the same events is given the tombstone alone.
#[test]
fn an_event_deleted_after_it_was_read_is_not_handed_from_memory() {
    let store = Arc::new(MemoryStore::new());
    let key = key(1);
    append_to(&store, key.cover(), 2);
    let events = Events::new(Arc::clone(&store));
    let handed = || match now(events.book(&key, 0, PAGE, 2)).expect("read") {
        Read::Book(book, _) => book.pages.iter().map(EventPage::plain_sequence).collect(),
        Read::Missing(_) | Read::End => Vec::new(),
    };
    assert_eq!(handed(), [0, 1], "read");

    now(store.purge(key.at(), 2, &Default::default())).expect("purged");

    assert_eq!(handed(), [2], "the tombstone, read from the store");
}

/// Why (C-2111): an event read from the store is handed again to each attempt of
/// its handler. Decoded for each, a retry would cost what the first try did.
#[test]
fn what_one_reading_brings_is_decoded_once_for_all_who_are_given_it() {
    let store = Arc::new(MemoryStore::new());
    let key = key(1);
    append_to(&store, key.cover(), 1);
    let events = Events::new(store);
    let Read::Book(book, _) = now(events.book(&key, 0, PAGE, 1)).expect("read") else {
        panic!("an event");
    };
    let decoded = std::cell::Cell::new(0);
    for page in [&book.pages[0], &book.pages[0].clone()] {
        let event = match &page.body {
            Some(angzarr_proto::v1::event_page::Body::Event(event)) => event,
            _ => panic!("an event"),
        };
        let read = payload::read(event, |bytes| {
            decoded.set(decoded.get() + 1);
            Ok::<_, std::convert::Infallible>(bytes.len())
        });
        assert_eq!(read.map(|length| *length), Ok(event.value.len()));
    }
    assert_eq!(decoded.get(), 1);
}
