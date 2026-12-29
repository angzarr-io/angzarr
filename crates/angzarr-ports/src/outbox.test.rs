//! What a step does to the outbox where no check of the suite looks: each store runs the
//! rest of these rules under it (`outbox_contract.rs`).

use angzarr_proto::uuid::Uuid;

use super::*;
use crate::Timestamp;

/// Why (C-0881, STORE-DELETE-001): a handler that fails on a delete may stand far before
/// it, the events between being gone. Were the entry at its position taken, the delete's
/// own would stay, and every start would have the handler fail on it again.
#[test]
fn a_dead_letter_of_a_delete_takes_the_entry_of_the_delete() {
    let stream = StreamRef::main("account", Uuid::from_bytes([1; 16]));
    let why = crate::LetterFailure {
        at: Timestamp::UNIX_EPOCH,
        why: crate::Why::Reasons(Default::default()),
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
        behind: false,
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

/// Ruling 737. Why: what a save tells a handler is what it answers. An event that the page
/// does not name is held back, for others wait before it; and an older one that the page
/// names was not saved now, so it is read.
#[test]
fn a_hearer_is_told_of_the_events_just_saved_that_its_page_names() {
    let saved: Vec<EventPage> = (5..8)
        .map(|n| crate::tombstone::page(n, Default::default()))
        .collect();
    let saved = Touched::wrote(Default::default(), &saved);
    let told = |events| {
        let hearer = "a".to_string();
        let told = Waiting { hearer, events }.told(&saved);
        let pages = told.pages.iter().map(|page| page.plain_sequence());
        (told.from, told.head, pages.collect::<Vec<_>>())
    };
    assert_eq!(told(vec![5, 6, 7]), (5, 8, vec![5, 6, 7]));
    assert_eq!(told(vec![3, 4, 5]), (3, 8, vec![5]));
}
