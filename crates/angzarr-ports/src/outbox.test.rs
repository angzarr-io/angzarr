//! What a step does to the outbox where no check of the suite looks: each store runs the
//! rest of these rules under it (`outbox_contract.rs`).

use angzarr_proto::uuid::Uuid;

use super::*;
use crate::store::{Append, Mark};

fn hearer(name: &str) -> Hearer<'_> {
    Hearer {
        name,
        aggregate: "account",
        from: Some(Timestamp::UNIX_EPOCH),
    }
}

/// Events at `from` and after it, with no moment of their own.
fn pages(from: u64, count: u64) -> Vec<EventPage> {
    let page = |at| EventPage {
        sequence: Some(angzarr_proto::v1::Sequence::at(at)),
        ..EventPage::default()
    };
    (from..from + count).map(page).collect()
}

/// Why: a handler that writes to the very stream it reads, and passes over what it wrote,
/// has had that. An entry for it would stay for good: the position has gone by.
#[test]
fn an_event_that_its_own_writer_is_past_waits_for_the_others_alone() {
    let stream = StreamRef::main("account", Uuid::from_bytes([1; 16]));
    let (pages, hearers) = (pages(3, 4), [hearer("b"), hearer("a")]);
    let marks = [Mark {
        stream,
        expected: 3,
        next: 5,
    }];
    let write = Write {
        marks: &marks,
        events: Some(Append {
            hearers: &hearers,
            ..Write::append("a", stream, 3, &pages).events.unwrap()
        }),
        ..Write::by("a")
    };
    let entries = |hearer, events| Entries {
        stream,
        hearer,
        events,
    };
    let step = step(&write);
    assert_eq!(step.gone, [entries("a", 0..5)]);
    assert_eq!(step.made, [entries("a", 5..7), entries("b", 3..7)]);
    assert_eq!(step.asked, ["a", "b"]);
}

/// Why (C-0881, STORE-DELETE-001): a handler that fails on a delete may stand far before
/// it, the events between being gone. Were the entry at its position taken, the delete's
/// own would stay, and every start would have the handler fail on it again.
#[test]
fn a_dead_letter_of_a_delete_takes_the_entry_of_the_delete() {
    let stream = StreamRef::main("account", Uuid::from_bytes([1; 16]));
    let why = crate::LetterFailure {
        at: Timestamp::UNIX_EPOCH,
        why: crate::Why::Reason(Default::default()),
    };
    let tombstone = crate::tombstone::page(8, Default::default());
    let failure = crate::FailedEvent {
        stream,
        position: 5,
        handler_kind: angzarr_proto::v1::ComponentKind::Projector,
        event: &tombstone,
        tries: std::num::NonZeroU32::MIN,
        first: &why,
        latest: &why,
        counts: None,
        passes: false,
    };
    let write = Write {
        failure: Some(failure),
        ..Write::by("a")
    };
    let gone = Entries {
        stream,
        hearer: "a",
        events: 8..9,
    };
    assert_eq!(step(&write).gone, [gone]);
}
