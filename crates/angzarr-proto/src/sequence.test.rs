use prost::Message as _;

use crate::v1;

/// An unsplit event costs nothing beyond its sequence on the wire: its part
/// is 0 and it has no count, so a store's rows stay as small as before the
/// split existed.
#[test]
fn an_unsplit_event_is_its_sequence_alone_on_the_wire() {
    let at = v1::Sequence::at(7);
    assert_eq!((at.sequence, at.sub, at.sub_count), (7, 0, None));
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

/// A store keys a page by the stored event it is (or is a part of): a part
/// of a split answers its event's sequence, so a position counting plain
/// sequences passes n once, not once per part; a page with no sequence is
/// at 0, as an unset `uint64` was.
#[test]
fn a_page_answers_the_plain_sequence_of_its_stored_event() {
    let part = |sub| v1::EventPage {
        sequence: Some(v1::Sequence {
            sequence: 4,
            sub,
            sub_count: None,
        }),
        ..Default::default()
    };
    assert_eq!(part(0).plain_sequence(), 4);
    assert_eq!(part(2).plain_sequence(), 4);
    assert_eq!(v1::EventPage::default().plain_sequence(), 0);
}

/// A book's head and a snapshot's place are counted in plain sequences
/// (positions and expected sequences never name a part): an unset one is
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
