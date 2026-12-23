//! Stored values read back: what a backend's rows decode to.

use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_ports::angzarr_proto::v1::{AngzarrDeadLetter, Cover, Diagnostic, EventPage, Snapshot};
use angzarr_ports::angzarr_proto::wire::{self, WireError, WireVersion};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::{
    DeadLetter, DeadLetterAt, LetterId, Replay, ReplayOutcome, ReplayWarning, StoreError,
    SuspendedStream, Suspension,
};
use prost::Message;
use prost_types::Timestamp;

use crate::error::{bad_root, undecodable, undecodable_text, SqlError};
use crate::Dialect;

/// A page's stored bytes, decoded as the wire version that wrote them and
/// mapped to the current page; `sequence` names it if they do not decode.
pub(crate) fn page(
    cover: &Cover,
    sequence: i64,
    wire: i64,
    bytes: &[u8],
) -> Result<EventPage, StoreError> {
    wire::decode_page(wire_of(wire), bytes)
        .map_err(|e| wire_error(e, cover, sequence.unsigned_abs()))
}

/// A snapshot's stored bytes, decoded as the wire version that wrote them
/// and mapped to the current snapshot.
pub(crate) fn snapshot(cover: &Cover, wire: i64, bytes: &[u8]) -> Result<Snapshot, StoreError> {
    wire::decode_snapshot(wire_of(wire), bytes).map_err(|e| wire_error(e, cover, 0))
}

/// A page's bytes as the current version writes them: as stored if they
/// are, else decoded as their version and encoded again (an export is
/// always current).
pub(crate) fn current_page(
    cover: &Cover,
    sequence: i64,
    wire: i64,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    if wire_of(wire) == WireVersion::CURRENT.0 {
        return Ok(bytes);
    }
    Ok(page(cover, sequence, wire, &bytes)?.encode_to_vec())
}

/// A snapshot's bytes as the current version writes them.
pub(crate) fn current_snapshot(
    cover: &Cover,
    wire: i64,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    if wire_of(wire) == WireVersion::CURRENT.0 {
        return Ok(bytes);
    }
    Ok(snapshot(cover, wire, &bytes)?.encode_to_vec())
}

/// A stored `wire` column as a version byte (one out of range is none).
fn wire_of(wire: i64) -> u8 {
    u8::try_from(wire).unwrap_or(WireVersion::UNSTAMPED)
}

fn wire_error(error: WireError, cover: &Cover, sequence: u64) -> StoreError {
    match error {
        WireError::Unknown(wire) => StoreError::WireUnknownVersion { wire },
        WireError::Undecodable(e) => StoreError::Unreadable {
            stream: Box::new(cover.clone()),
            sequence,
            reason: undecodable_text(e),
        },
    }
}

/// A stream of `aggregate` from its stored edition and root.
pub(crate) fn cover<D: Dialect>(
    aggregate: &str,
    edition: String,
    root: &[u8],
) -> Result<Cover, StoreError> {
    Ok(Cover {
        aggregate: aggregate.to_string(),
        root: Some(stream_root(root)?.into()),
        edition: D::cover_edition(edition),
    })
}

/// A stored root, as the ports key a stream by it.
pub(crate) fn stream_root(root: &[u8]) -> Result<angzarr_ports::Uuid, StoreError> {
    let root: [u8; 16] = root.try_into().map_err(|_| bad_root(root.len()))?;
    Ok(angzarr_ports::Uuid::from_bytes(root))
}

/// A dead letter's place as stored: its kind (0 a sequence, 1 a command
/// id) and its bytes, a sequence's eight big-endian, so bytewise order is
/// the place's order.
pub(crate) fn place(at: DeadLetterAt) -> (i64, Vec<u8>) {
    match at {
        DeadLetterAt::Sequence(sequence) => (0, sequence.to_be_bytes().to_vec()),
        DeadLetterAt::Command(id) => (1, id.as_bytes().to_vec()),
    }
}

/// A dead letter's stored row about `cover`, decoded: its place's kind and
/// bytes, and the letter's bytes.
pub(crate) fn dead_letter(
    cover: &Cover,
    kind: i64,
    at: &[u8],
    letter: &[u8],
) -> Result<DeadLetter, StoreError> {
    let unreadable = |reason| StoreError::dead_letter_unreadable(cover.clone(), reason);
    Ok(DeadLetter {
        stream: cover.clone(),
        at: letter_place(cover, kind, at)?,
        letter: AngzarrDeadLetter::decode(letter).map_err(|e| unreadable(undecodable(e)))?,
    })
}

/// A dead letter's stored place about `cover`, its kind and bytes, as
/// the ports place it ([`place`]'s inverse).
pub(crate) fn letter_place(
    cover: &Cover,
    kind: i64,
    at: &[u8],
) -> Result<DeadLetterAt, StoreError> {
    match (kind, at.len()) {
        (0, 8) => Ok(DeadLetterAt::Sequence(u64::from_be_bytes(
            at.try_into().unwrap_or_default(),
        ))),
        (1, 16) => Ok(DeadLetterAt::Command(stream_root(at)?)),
        (kind, length) => Err(StoreError::dead_letter_unreadable(
            cover.clone(),
            SqlError::BadDeadLetterPlace {
                kind: kind.unsigned_abs(),
                length,
            }
            .cause(),
        )),
    }
}

/// A replay's why as its columns hold it: its kind (`reason`, `refusal`
/// or `transport`) and its encoded message, both none for none.
pub(crate) fn stored_why(why: Option<&Why>) -> (Option<&'static str>, Option<Vec<u8>>) {
    match why {
        None => (None, None),
        Some(Why::Reason(reason)) => (Some("reason"), Some(reason.encode_to_vec())),
        Some(Why::Refusal(any)) => (Some("refusal"), Some(any.encode_to_vec())),
        Some(Why::Transport(any)) => (Some("transport"), Some(any.encode_to_vec())),
    }
}

/// A replay's warnings as its column holds them: each name followed by a
/// space.
pub(crate) fn stored_warnings(warnings: &[ReplayWarning]) -> String {
    warnings.iter().map(|w| format!("{} ", w.name())).collect()
}

/// A replay's stored columns besides its outcome: its warnings' names,
/// its encoded preview and the id of the letter holding it.
pub(crate) struct StoredReplayExtras {
    pub(crate) warnings: String,
    pub(crate) preview: Option<Vec<u8>>,
    pub(crate) held_by: Option<i64>,
}

/// A replay's stored columns about the letter on `cover`, decoded: when
/// requested, its outcome's name, when decided, its why's kind and bytes,
/// and its warnings, preview and hold. One that does not decode is
/// [`StoreError::DeadLetterUnreadable`].
pub(crate) fn replay(
    cover: &Cover,
    replayed_at: &[u8],
    outcome: &str,
    outcome_at: Option<Vec<u8>>,
    why: (Option<String>, Option<Vec<u8>>),
    extras: StoredReplayExtras,
) -> Result<Replay, StoreError> {
    let unreadable = |reason| StoreError::dead_letter_unreadable(cover.clone(), reason);
    let time = |bytes: &[u8]| Timestamp::decode(bytes).map_err(|e| unreadable(undecodable(e)));
    let named = ReplayOutcome::named(outcome).ok_or_else(|| {
        unreadable(
            SqlError::BadReplayOutcome {
                outcome: outcome.to_string(),
            }
            .cause(),
        )
    })?;
    let why = match why {
        (Some(kind), Some(bytes)) => Some(match kind.as_str() {
            "reason" => Why::Reason(
                Diagnostic::decode(bytes.as_slice()).map_err(|e| unreadable(undecodable(e)))?,
            ),
            "refusal" => {
                Why::Refusal(Any::decode(bytes.as_slice()).map_err(|e| unreadable(undecodable(e)))?)
            }
            _ => Why::Transport(
                Any::decode(bytes.as_slice()).map_err(|e| unreadable(undecodable(e)))?,
            ),
        }),
        _ => None,
    };
    let warnings = (extras.warnings.split_whitespace())
        .map(|name| {
            ReplayWarning::named(name).ok_or_else(|| {
                unreadable(
                    SqlError::BadReplayWarning {
                        warning: name.to_string(),
                    }
                    .cause(),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let preview = (extras.preview.as_deref())
        .map(|bytes| Any::decode(bytes).map_err(|e| unreadable(undecodable(e))))
        .transpose()?;
    Ok(Replay {
        replayed_at: time(replayed_at)?,
        outcome: named,
        outcome_at: outcome_at.as_deref().map(time).transpose()?,
        why,
        warnings,
        preview,
        held_by: extras.held_by.map(|id| LetterId(id.unsigned_abs())),
    })
}

/// A suspension's stored row: its aggregate, its stream's edition (`''` for
/// main) and root (sixteen bytes), or neither for the whole aggregate, and
/// its component (`''` for every handler). A root of another length, or
/// none in an edition, is [`bad_root`].
pub(crate) fn suspension(
    aggregate: String,
    edition: String,
    root: &[u8],
    component: String,
) -> Result<Suspension, StoreError> {
    let stream = match (edition.as_str(), root) {
        ("", []) => None,
        _ => Some(SuspendedStream {
            root: stream_root(root)?,
            edition: Some(edition).filter(|e| !e.is_empty()),
        }),
    };
    Ok(Suspension {
        aggregate,
        stream,
        component: Some(component).filter(|c| !c.is_empty()),
    })
}
