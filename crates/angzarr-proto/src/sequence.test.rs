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
        v1::Sequence {
            sequence: 7,
            ..Default::default()
        }
        .encode_to_vec()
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

/// A book's head and a snapshot's place are counted in plain sequences
/// (as positions and expected sequences are): an unset one is
/// 0, as an unset `uint64` was, so a fresh stream's head is 0.
#[test]
fn a_book_answers_its_plain_head_and_a_snapshot_its_plain_place() {
    let at = |sequence| Some(v1::Sequence::at(sequence));
    let book = v1::EventBook {
        next_sequence: at(9),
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
