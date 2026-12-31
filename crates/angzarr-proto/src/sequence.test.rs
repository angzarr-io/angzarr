use prost::Message as _;

use crate::v1;

/// An event's position costs nothing beyond its sequence on the wire, so a
/// store's rows stay small.
#[test]
fn an_event_is_its_sequence_alone_on_the_wire() {
    let at = v1::Sequence::at(7);
    assert_eq!(at.sequence, 7);
    assert_eq!(
        at.encode_to_vec(),
        v1::Sequence { sequence: 7 }.encode_to_vec()
    );
    assert_eq!(at.encode_to_vec(), vec![0x08, 7]);
}

/// A store keys a page by its sequence; a page with no sequence is at 0,
/// as an unset `uint64` is.
#[test]
fn a_page_answers_the_plain_sequence_of_its_stored_event() {
    let page = v1::EventPage {
        sequence: Some(v1::Sequence::at(4)),
        ..Default::default()
    };
    assert_eq!(page.plain_sequence(), 4);
    assert_eq!(v1::EventPage::default().plain_sequence(), 0);
}

/// Why: an event told of without its content must still say which one it is, and
/// nothing that a receiver could take for the event itself. The name of its format is that of
/// what the receiver goes on to read: unsaid, it would say protobuf, and be wrong.
#[test]
fn an_announced_page_keeps_its_sequence_and_its_formats_name_and_nothing_else() {
    let page = v1::EventPage {
        sequence: Some(v1::Sequence::at(4)),
        meta: Some(v1::EventMeta::default()),
        body: Some(v1::event_page::Body::Event(crate::Any::default())),
        serialization: Some(v1::Serialization {
            format: "json".to_string(),
        }),
    };
    let alone = v1::EventPage {
        meta: None,
        body: None,
        ..page.clone()
    };
    assert_eq!(page.announced(), alone);
}

/// What waits in memory has a limit of bytes (C-2297). The names in an event's
/// metadata are as long as their writer made them, and an event that is still the
/// object it was made from is as large as any other: left out of its size, either
/// would go past the limit with nothing saying so.
#[test]
fn a_pages_size_counts_its_metadata_and_its_event_whole() {
    let size = |names: usize, event: crate::Any| {
        let meta = v1::EventMeta {
            program_version: "v".repeat(names),
            ..Default::default()
        };
        let page = v1::EventPage {
            meta: Some(meta),
            body: Some(v1::event_page::Body::Event(event)),
            ..Default::default()
        };
        page.size()
    };
    let bytes = |length: usize| crate::Any {
        value: vec![7; length].into(),
        ..Default::default()
    };
    let object = |length: usize| {
        crate::payload::made(String::new(), length, |length| vec![7; *length].into())
    };
    assert!(size(9000, bytes(0)) >= size(0, bytes(0)) + 9000);
    assert_eq!(size(0, bytes(9000)), size(0, bytes(0)) + 9000);
    assert_eq!(size(0, object(9000)), size(0, bytes(9000)));
}

/// Nothing sends a stream's next sequence: whoever is given events counts, from the
/// last of them, and one of 0 where there is none. A snapshot's place is counted in
/// plain sequences too, 0 for an unset one.
#[test]
fn a_book_counts_where_its_stream_goes_on_and_a_snapshot_has_its_plain_place() {
    let at = |sequence| Some(v1::Sequence::at(sequence));
    let book = v1::EventBook {
        pages: vec![v1::EventPage {
            sequence: at(8),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert_eq!(book.head(), 9);
    assert_eq!(v1::EventBook::default().head(), 0);
    let snapshot = v1::Snapshot {
        sequence: at(3),
        ..Default::default()
    };
    assert_eq!(snapshot.plain_sequence(), 3);
    assert_eq!(v1::Snapshot::default().plain_sequence(), 0);
}
