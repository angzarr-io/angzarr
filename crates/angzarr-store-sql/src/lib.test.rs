//! What every SQL backend shares, held without a database: how a stream's
//! key is stored and read back, and the decoders' faults, each answered as
//! the backend's own error.

use angzarr_ports::angzarr_proto::v1::Cover;
use angzarr_ports::{Arg, Cause, DeadLetterAt, Mark, ReplayOutcome, StoreError, StreamRef, Uuid};
use sea_query::{InsertStatement, PostgresQueryBuilder, Query, SelectStatement};

use crate::statements::{stream_key, StoredKey};
use crate::{rows, Dialect};

/// A backend whose faults are named for these tests, so each decoder is
/// seen to answer the backend's error and not one of its own.
struct Probe;

impl Dialect for Probe {
    type Builder = PostgresQueryBuilder;

    fn unbuildable(_: sea_query::error::Error) -> StoreError {
        StoreError::ImportTargetNotEmpty
    }

    fn bad_root(length: usize) -> StoreError {
        StoreError::Damaged {
            cause: Cause::new("probe-bad-root", [("length", Arg::Uint(length as u64))]),
        }
    }

    fn undecodable(detail: String) -> Cause {
        Cause::new("probe-undecodable", [("ext_err_txt", Arg::Str(detail))])
    }

    fn bad_dead_letter_place(kind: u64, length: usize) -> Cause {
        Cause::new(
            "probe-bad-place",
            [
                ("kind", Arg::Uint(kind)),
                ("length", Arg::Uint(length as u64)),
            ],
        )
    }

    fn bad_replay_outcome(outcome: String) -> Cause {
        Cause::new("probe-bad-outcome", [("outcome", Arg::Str(outcome))])
    }

    fn put_position(_: &str, _: Mark<'_>) -> Result<InsertStatement, StoreError> {
        Ok(Query::insert())
    }

    fn streams_after(_: Option<&str>, _: Option<&StoredKey>, _: u64) -> SelectStatement {
        Query::select()
    }
}

const ROOT: [u8; 16] = [7; 16];

/// Main is stored as `''` and read back as no edition; an edition as its
/// name, both ways: the key holds no NULL on any backend, so one statement
/// matches main on each.
#[test]
fn main_is_stored_as_the_empty_edition_and_read_back_as_none() {
    let main = Cover {
        aggregate: "a".to_string(),
        root: Some(Uuid::from_bytes(ROOT).into()),
        edition: None,
    };
    assert_eq!(Probe::edition(&main), "");
    assert_eq!(Probe::cover_edition(String::new()), None);
    let what_if = Cover {
        edition: Some("what-if".to_string()),
        ..main.clone()
    };
    assert_eq!(Probe::edition(&what_if), "what-if");
    assert_eq!(
        Probe::cover_edition("what-if".to_string()),
        Some("what-if".to_string())
    );
    assert_eq!(rows::cover::<Probe>("a", String::new(), &ROOT), Ok(main));
}

/// A stream's stored key is its aggregate, its edition (`''` for main) and
/// its root's bytes, in that order: the order the key's index sorts by.
#[test]
fn a_streams_key_is_aggregate_edition_and_root_bytes() {
    let root = Uuid::from_bytes(ROOT);
    assert_eq!(
        stream_key(StreamRef::main("a", root)),
        ("a".to_string(), String::new(), ROOT.to_vec())
    );
    assert_eq!(
        stream_key(StreamRef::in_edition("a", "e", root)),
        ("a".to_string(), "e".to_string(), ROOT.to_vec())
    );
}

/// A stored root that is not sixteen bytes is the backend's damage, not a
/// root made up.
#[test]
fn a_root_not_sixteen_bytes_is_the_backends_damage() {
    assert_eq!(
        rows::stream_root::<Probe>(&[1, 2, 3]),
        Err(Probe::bad_root(3))
    );
    assert_eq!(
        rows::suspension::<Probe>("a".into(), &[1], String::new()),
        Err(Probe::bad_root(1))
    );
}

/// A dead letter's place is stored as its kind and bytes, a sequence's
/// eight big-endian so bytewise order is the place's, and read back as it
/// was; a stored place of neither shape is the backend's fault.
#[test]
fn a_dead_letters_place_reads_back_as_stored_and_a_bad_one_is_refused() {
    let cover = Cover::default();
    for at in [
        DeadLetterAt::Sequence(0),
        DeadLetterAt::Sequence(258),
        DeadLetterAt::Command(Uuid::from_bytes(ROOT)),
    ] {
        let (kind, bytes) = rows::place(at);
        assert_eq!(rows::letter_place::<Probe>(&cover, kind, &bytes), Ok(at));
    }
    assert!(rows::place(DeadLetterAt::Sequence(1)).1 < rows::place(DeadLetterAt::Sequence(256)).1);
    assert_eq!(
        rows::letter_place::<Probe>(&cover, 0, &[1, 2]),
        Err(StoreError::dead_letter_unreadable(
            cover.clone(),
            Probe::bad_dead_letter_place(0, 2)
        ))
    );
}

/// A replay's stored outcome that names none is the backend's fault; bytes
/// that do not decode are its undecodable.
#[test]
fn a_replay_naming_no_outcome_or_not_decoding_is_the_backends_fault() {
    let cover = Cover::default();
    assert_eq!(
        rows::replay::<Probe>(&cover, &[], "NOT_AN_OUTCOME", None, (None, None)),
        Err(StoreError::dead_letter_unreadable(
            cover.clone(),
            Probe::bad_replay_outcome("NOT_AN_OUTCOME".to_string())
        ))
    );
    let named = ReplayOutcome::ALL[0].name();
    let refused = rows::replay::<Probe>(&cover, &[0xff], named, None, (None, None));
    let Err(StoreError::DeadLetterUnreadable { reason, .. }) = refused else {
        panic!("undecodable bytes are unreadable: {refused:?}");
    };
    assert_eq!(reason.code, "probe-undecodable");
}
