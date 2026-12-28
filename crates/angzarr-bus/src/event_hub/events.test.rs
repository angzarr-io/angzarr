//! What a reading of the store brings.

use std::sync::Arc;

use angzarr_ports::faulty::FaultyStore;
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
    let handed = || match now(events.book(&key, 0, PAGE, |_| 2)).expect("read") {
        Read::Book(book, _) => book.pages.iter().map(EventPage::plain_sequence).collect(),
        Read::End => Vec::new(),
    };
    assert_eq!(handed(), [0, 1], "read");

    now(store.purge(key.at(), 2, &Default::default(), &[])).expect("purged");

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
    let Read::Book(book, _) = now(events.book(&key, 0, PAGE, |_| 1)).expect("read") else {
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

/// Why (STORE-FAIL-002): an operator is to put the lost event back, and a sequence
/// alone is of any stream. The edition is named too: its stream is another one.
#[test]
fn a_missing_event_is_named_with_its_stream() {
    let store = Arc::new(FaultyStore::new(MemoryStore::new()));
    store.hollow(true);
    let events = Events::new(Arc::clone(&store));
    let main = key(1).cover().clone();
    let what_if = angzarr_proto::v1::Cover {
        edition: Some("what-if".to_string()),
        ..main.clone()
    };
    let named = format!("{}/{}", main.aggregate, key(1).at().root);
    for (cover, text) in [(main, named.clone()), (what_if, format!("{named}@what-if"))] {
        let stream = StreamKey::try_from(&cover).expect("a stream");
        append_to(store.inner(), &cover, 5);
        let Err(StoreError::Damaged { cause }) = now(events.book(&stream, 4, PAGE, |_| 5)) else {
            panic!("event 4 is missing");
        };
        let args = [
            (reason_args::SEQUENCE, Arg::Uint(4)),
            (reason_args::STREAM, Arg::Str(text)),
        ];
        assert_eq!(cause, Cause::new(MISSING, args));
    }
}
