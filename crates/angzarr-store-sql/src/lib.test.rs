//! What every SQL store shares, held without a database: how a stream's key is
//! stored and read back, and a stored value that is none a store writes,
//! answered as damage.

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::{StoreError, StreamRef, Uuid};

use crate::error::{bad_column, RowError};
use crate::rows;
use crate::statements::stream_key;

const ROOT: [u8; 16] = [7; 16];

/// Main is stored as `''` and read back as no edition; an edition as its
/// name, both ways: the key holds no NULL on any database, so one statement
/// matches main on each.
#[test]
fn main_is_stored_as_the_empty_edition_and_read_back_as_none() {
    let root = Uuid::from_bytes(ROOT);
    for stream in [
        StreamRef::main("a", root),
        StreamRef::in_edition("a", "what-if", root),
    ] {
        let (aggregate, edition, bytes) = stream_key(stream);
        assert_eq!(edition, stream.edition.unwrap_or(""));
        let read = rows::cover(&aggregate, edition, &bytes);
        assert_eq!(read, Ok(stream.to_cover()));
    }
}

/// A stream's stored key is its aggregate, its edition (`''` for main) and
/// its root's bytes, in that order: the order the key's index sorts by.
#[test]
fn a_streams_key_is_aggregate_edition_and_root_bytes() {
    let root = Uuid::from_bytes(ROOT);
    let key = |edition: &str| ("a".to_string(), edition.to_string(), ROOT.to_vec());
    assert_eq!(stream_key(StreamRef::main("a", root)), key(""));
    assert_eq!(stream_key(StreamRef::in_edition("a", "e", root)), key("e"));
}

/// A stored root that is not sixteen bytes is the store's damage, not a
/// root made up.
#[test]
fn a_root_not_sixteen_bytes_is_the_stores_damage() {
    let read = rows::stream_root(&[1, 2, 3]);
    assert_eq!(read, Err(RowError::BadRoot { length: 3 }.damage()));
    let read = rows::suspension("a".into(), String::new(), &[1], "c".into());
    assert_eq!(read, Err(RowError::BadRoot { length: 1 }.damage()));
}

/// A dead letter whose stored value is none that a store writes is unreadable
/// and names the column: an operator is told which value to repair, and no
/// failure is made up in its place.
#[test]
fn a_dead_letter_with_a_bad_value_is_unreadable_naming_its_column() {
    let failed = || (Vec::new(), "reasons".to_string(), Vec::new());
    let row = rows::LetterRow {
        id: 1,
        handler: "summary".to_string(),
        handler_kind: 99,
        event: Vec::new(),
        failures: 1,
        first: failed(),
        latest: failed(),
        counts: false,
        passing_at: None,
        behind: rows::HELD,
    };
    assert_eq!(
        row.letter(Cover::default()),
        Err(StoreError::dead_letter_unreadable(
            Cover::default(),
            bad_column("handler_kind")
        ))
    );
}

/// Bytes that do not decode are unreadable, naming the event.
#[test]
fn a_page_that_does_not_decode_is_unreadable() {
    let current = i64::from(angzarr_ports::WireVersion::CURRENT.0);
    let read = rows::page(&Cover::default(), 4, current, &[0xff]);
    let Err(StoreError::Unreadable {
        sequence, reason, ..
    }) = read
    else {
        panic!("unreadable: {read:?}");
    };
    assert_eq!(
        (sequence, reason.code),
        (4, "angzarr-store-sql-undecodable")
    );
}
