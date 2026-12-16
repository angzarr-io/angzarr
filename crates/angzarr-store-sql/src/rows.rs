//! Stored values read back: what a backend's rows decode to, each failure
//! as its backend's error ([`Dialect`]'s faults).

use angzarr_ports::angzarr_proto::v1::angzarr_dead_letter::Why;
use angzarr_ports::angzarr_proto::v1::{AngzarrDeadLetter, Cover, Diagnostic, EventPage, Snapshot};
use angzarr_ports::angzarr_proto::wire::{self, WireError, WireVersion};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::{DeadLetter, DeadLetterAt, Replay, ReplayOutcome, StoreError, Suspension};
use prost::Message;
use prost_types::Timestamp;

use crate::Dialect;

/// A page's stored bytes, decoded as the wire version that wrote them and
/// mapped to the current page; `sequence` names it if they do not decode.
pub fn page<D: Dialect>(
    cover: &Cover,
    sequence: i64,
    wire: i64,
    bytes: &[u8],
) -> Result<EventPage, StoreError> {
    wire::decode_page(wire_of(wire), bytes)
        .map_err(|e| wire_error::<D>(e, cover, sequence.unsigned_abs()))
}

/// A snapshot's stored bytes, decoded as the wire version that wrote them
/// and mapped to the current snapshot.
pub fn snapshot<D: Dialect>(
    cover: &Cover,
    wire: i64,
    bytes: &[u8],
) -> Result<Snapshot, StoreError> {
    wire::decode_snapshot(wire_of(wire), bytes).map_err(|e| wire_error::<D>(e, cover, 0))
}

/// A page's bytes as the current version writes them: as stored if they
/// are, else decoded as their version and encoded again (an export is
/// always current).
pub fn current_page<D: Dialect>(
    cover: &Cover,
    sequence: i64,
    wire: i64,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    if wire_of(wire) == WireVersion::CURRENT.0 {
        return Ok(bytes);
    }
    Ok(page::<D>(cover, sequence, wire, &bytes)?.encode_to_vec())
}

/// A snapshot's bytes as the current version writes them.
pub fn current_snapshot<D: Dialect>(
    cover: &Cover,
    wire: i64,
    bytes: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    if wire_of(wire) == WireVersion::CURRENT.0 {
        return Ok(bytes);
    }
    Ok(snapshot::<D>(cover, wire, &bytes)?.encode_to_vec())
}

/// A stored `wire` column as a version byte (one out of range is none).
fn wire_of(wire: i64) -> u8 {
    u8::try_from(wire).unwrap_or(WireVersion::UNSTAMPED)
}

fn wire_error<D: Dialect>(error: WireError, cover: &Cover, sequence: u64) -> StoreError {
    match error {
        WireError::Unknown(wire) => StoreError::WireUnknownVersion { wire },
        WireError::Undecodable(e) => StoreError::Unreadable {
            stream: Box::new(cover.clone()),
            sequence,
            reason: D::undecodable(e),
        },
    }
}

/// A stream of `aggregate` from its stored edition and root.
pub fn cover<D: Dialect>(
    aggregate: &str,
    edition: String,
    root: &[u8],
) -> Result<Cover, StoreError> {
    Ok(Cover {
        aggregate: aggregate.to_string(),
        root: Some(stream_root::<D>(root)?.into()),
        edition: D::cover_edition(edition),
    })
}

/// A stored root, as the ports key a stream by it.
pub fn stream_root<D: Dialect>(root: &[u8]) -> Result<angzarr_ports::Uuid, StoreError> {
    let root: [u8; 16] = root.try_into().map_err(|_| D::bad_root(root.len()))?;
    Ok(angzarr_ports::Uuid::from_bytes(root))
}

/// A dead letter's place as stored: its kind (0 a sequence, 1 a command
/// id) and its bytes, a sequence's eight big-endian, so bytewise order is
/// the place's order.
pub fn place(at: DeadLetterAt) -> (i64, Vec<u8>) {
    match at {
        DeadLetterAt::Sequence(sequence) => (0, sequence.to_be_bytes().to_vec()),
        DeadLetterAt::Command(id) => (1, id.as_bytes().to_vec()),
    }
}

/// A dead letter's stored row about `cover`, decoded: its place's kind and
/// bytes, and the letter's bytes.
pub fn dead_letter<D: Dialect>(
    cover: &Cover,
    kind: i64,
    at: &[u8],
    letter: &[u8],
) -> Result<DeadLetter, StoreError> {
    let unreadable = |reason| StoreError::dead_letter_unreadable(cover.clone(), reason);
    Ok(DeadLetter {
        stream: cover.clone(),
        at: letter_place::<D>(cover, kind, at)?,
        letter: AngzarrDeadLetter::decode(letter).map_err(|e| unreadable(undecodable::<D>(e)))?,
    })
}

/// A dead letter's stored place about `cover`, its kind and bytes, as
/// the ports place it ([`place`]'s inverse).
pub fn letter_place<D: Dialect>(
    cover: &Cover,
    kind: i64,
    at: &[u8],
) -> Result<DeadLetterAt, StoreError> {
    match (kind, at.len()) {
        (0, 8) => Ok(DeadLetterAt::Sequence(u64::from_be_bytes(
            at.try_into().unwrap_or_default(),
        ))),
        (1, 16) => Ok(DeadLetterAt::Command(stream_root::<D>(at)?)),
        (kind, length) => Err(StoreError::dead_letter_unreadable(
            cover.clone(),
            D::bad_dead_letter_place(kind.unsigned_abs(), length),
        )),
    }
}

/// A message that does not decode, as `D`'s cause, with prost's text.
pub fn undecodable<D: Dialect>(error: prost::DecodeError) -> angzarr_ports::Cause {
    D::undecodable(error.to_string())
}

/// A replay's why as its columns hold it: its kind (`reason`, `refusal`
/// or `transport`) and its encoded message, both none for none.
pub fn stored_why(why: Option<&Why>) -> (Option<&'static str>, Option<Vec<u8>>) {
    match why {
        None => (None, None),
        Some(Why::Reason(reason)) => (Some("reason"), Some(reason.encode_to_vec())),
        Some(Why::Refusal(any)) => (Some("refusal"), Some(any.encode_to_vec())),
        Some(Why::Transport(any)) => (Some("transport"), Some(any.encode_to_vec())),
    }
}

/// A replay's stored columns about the letter on `cover`, decoded: when
/// requested, its outcome's name, when decided, its why's kind and bytes.
/// One that does not decode is [`StoreError::DeadLetterUnreadable`].
pub fn replay<D: Dialect>(
    cover: &Cover,
    replayed_at: &[u8],
    outcome: &str,
    outcome_at: Option<Vec<u8>>,
    why: (Option<String>, Option<Vec<u8>>),
) -> Result<Replay, StoreError> {
    let unreadable = |reason| StoreError::dead_letter_unreadable(cover.clone(), reason);
    let time = |bytes: &[u8]| Timestamp::decode(bytes).map_err(|e| unreadable(undecodable::<D>(e)));
    let named = ReplayOutcome::named(outcome)
        .ok_or_else(|| unreadable(D::bad_replay_outcome(outcome.to_string())))?;
    let why = match why {
        (Some(kind), Some(bytes)) => Some(match kind.as_str() {
            "reason" => Why::Reason(
                Diagnostic::decode(bytes.as_slice())
                    .map_err(|e| unreadable(undecodable::<D>(e)))?,
            ),
            "refusal" => Why::Refusal(
                Any::decode(bytes.as_slice()).map_err(|e| unreadable(undecodable::<D>(e)))?,
            ),
            _ => Why::Transport(
                Any::decode(bytes.as_slice()).map_err(|e| unreadable(undecodable::<D>(e)))?,
            ),
        }),
        _ => None,
    };
    Ok(Replay {
        replayed_at: time(replayed_at)?,
        outcome: named,
        outcome_at: outcome_at.as_deref().map(time).transpose()?,
        why,
    })
}

/// A suspension's stored row: its aggregate, its root's bytes (none for
/// every root, else sixteen) and its component (`''` for every handler).
/// A root of another length is [`Dialect::bad_root`].
pub fn suspension<D: Dialect>(
    aggregate: String,
    root: &[u8],
    component: String,
) -> Result<Suspension, StoreError> {
    Ok(Suspension {
        aggregate,
        root: match root {
            [] => None,
            root => Some(stream_root::<D>(root)?),
        },
        component: Some(component).filter(|c| !c.is_empty()),
    })
}
