//! The persisted documents' versions, told before a document is decoded,
//! the registries that step them, and the one-line form.

use serde_json::json;
use tidemark::MigrateError;

use crate::Guarantee;

use super::*;

fn root(value: Value) -> Map<String, Value> {
    value.as_object().expect("an object").clone()
}

/// WHY: the current version starts at 1 with no step; the registry is
/// built and checked anyway, so the first change of the line adds a step
/// to machinery already proven.
#[test]
fn the_current_version_is_1_and_the_registries_read_it_alone() {
    assert_eq!(SCHEMA_VERSION, 1);
    let envelopes = envelopes();
    assert_eq!(
        (envelopes.oldest(), envelopes.current()),
        (1, SCHEMA_VERSION)
    );
    let metas = metas();
    assert_eq!((metas.oldest(), metas.current()), (1, SCHEMA_VERSION));
}

/// WHY: a queue written by a newer build must not be read as this one's:
/// the refusal names both numbers, so the operator knows which build reads
/// it.
#[test]
fn the_registry_refuses_a_newer_version_naming_both() {
    assert_eq!(
        envelopes().readable(2),
        Err(MigrateError::TooNew {
            found: 2,
            current: 1
        })
    );
    assert_eq!(
        metas().readable(2),
        Err(MigrateError::TooNew {
            found: 2,
            current: 1
        })
    );
}

/// WHY: a line of no version (tidemark's unstamped, 0) is older than any
/// this build reads: refused, not guessed at.
#[test]
fn the_registry_refuses_a_line_of_no_version() {
    assert_eq!(
        envelopes().readable(tidemark::UNSTAMPED),
        Err(MigrateError::TooOld {
            found: 0,
            oldest: 1
        })
    );
}

/// WHY: reading a current line migrates nothing: it comes through the
/// registry as it was, no step applied.
#[test]
fn the_registry_passes_a_current_line_through_unchanged() {
    let line = v1::Envelope {
        schema_version: 1,
        key: "turn-start:7".to_string(),
        ordering_key: Some("session-a".to_string()),
        sequence: 42,
        time: 1_765_584_000_123_456_789,
        payload: json!({"text": "hi"}),
    };
    let migrated = envelopes()
        .migrate_from(line.clone(), 1)
        .expect("version 1 reads");
    assert_eq!(migrated.object, line);
    assert_eq!((migrated.from, migrated.to), (1, 1));
    assert!(!migrated.migrated());
}

/// WHY: the version is decided from the root before a strict decode, so a
/// newer line (whose other fields this build may not know) is refused as
/// newer, not as corrupt.
#[test]
fn the_version_is_read_from_the_root_alone() {
    assert_eq!(version_of(&root(json!({"schema_version": 1}))), Ok(1));
    assert_eq!(
        version_of(&root(json!({"schema_version": 7, "unheard": true}))),
        Ok(7)
    );
}

/// WHY: tidemark's rule: a document with no version is version 0, which
/// the registry then refuses as too old.
#[test]
fn a_root_without_a_version_is_unstamped() {
    assert_eq!(
        version_of(&root(json!({"key": "k"}))),
        Ok(tidemark::UNSTAMPED)
    );
}

/// WHY: a version that is no non-negative integer is corrupt, and named as
/// found, never read as some version.
#[test]
fn a_version_that_is_no_integer_is_refused_as_corrupt() {
    for found in [
        json!("1"),
        json!(1.5),
        json!(-1),
        json!(null),
        json!(u64::from(u32::MAX) + 1),
    ] {
        assert_eq!(
            version_of(&root(json!({ "schema_version": found.clone() }))),
            Err(MigrateError::BadVersion {
                key: VERSION_KEY.to_string(),
                found: found.to_string()
            }),
            "{found}"
        );
    }
}

/// WHY: an entry is ONE JSON line: what a Maildir file holds, and what a
/// reader takes whole or refuses.
#[test]
fn a_document_is_one_line_and_its_newline() {
    let meta = v1::Meta {
        schema_version: 1,
        guarantee: Guarantee::AtMostOnce,
    };
    assert_eq!(
        encode(&meta),
        b"{\"schema_version\":1,\"guarantee\":\"at-most-once\"}\n"
    );
    assert_eq!(decode(&metas(), &encode(&meta)), Ok(meta));
}

/// WHY: an entry without an ordering key leaves the field out, and reads
/// back as none.
#[test]
fn no_ordering_key_is_left_out() {
    let envelope = v1::Envelope {
        schema_version: 1,
        key: "k".to_string(),
        ordering_key: None,
        sequence: 1,
        time: 0,
        payload: json!("x"),
    };
    let line = encode(&envelope);
    assert_eq!(
        line,
        b"{\"schema_version\":1,\"key\":\"k\",\"sequence\":1,\"time\":0,\"payload\":\"x\"}\n"
    );
    assert_eq!(decode(&envelopes(), &line), Ok(envelope));
}

/// WHY: every way bytes are no document of this build's is told apart,
/// so what is set aside says why: not one line, not JSON, a root that is
/// no object, a newer version, no version, a field the version lacks.
#[test]
fn bytes_that_are_no_document_are_told_why() {
    let read = |bytes: &[u8]| decode(&envelopes(), bytes);
    assert_eq!(read(b"{}"), Err(Unread::NotOneLine));
    assert_eq!(read(b"{}\n{}\n"), Err(Unread::NotOneLine));
    assert!(matches!(read(b"{\n"), Err(Unread::Corrupt(_))));
    assert_eq!(
        read(b"[1]\n"),
        Err(Unread::Version(MigrateError::RootNotAMapping))
    );
    assert_eq!(
        read(b"{\"schema_version\":2,\"newer\":true}\n"),
        Err(Unread::Version(MigrateError::TooNew {
            found: 2,
            current: 1
        }))
    );
    assert_eq!(
        read(b"{\"key\":\"k\"}\n"),
        Err(Unread::Version(MigrateError::TooOld {
            found: 0,
            oldest: 1
        }))
    );
    assert!(matches!(
        read(b"{\"schema_version\":1,\"key\":\"k\",\"sequence\":1,\"time\":0,\"payload\":1,\"extra\":1}\n"),
        Err(Unread::Corrupt(text)) if text.contains("extra")
    ));
}
