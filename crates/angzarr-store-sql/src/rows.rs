//! Stored values read back: what a store's rows decode to, a value that is none
//! that a store writes being the store's own error ([`Dialect`]).

use angzarr_ports::angzarr_proto::v1::{ComponentKind, Cover, DiagnosticList, EventPage, Snapshot};
use angzarr_ports::angzarr_proto::wire::{self, WireError, WireVersion};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::{
    Cause, Letter, LetterFailure, LetterId, StoreError, StoredInstant as _, SuspendedStream,
    Suspension, Timestamp, Why,
};
use prost::Message;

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
        edition: Some(edition).filter(|edition| !edition.is_empty()),
    })
}

/// A stored root, as the ports key a stream by it.
pub fn stream_root<D: Dialect>(root: &[u8]) -> Result<angzarr_ports::Uuid, StoreError> {
    let root: [u8; 16] = root.try_into().map_err(|_| D::bad_root(root.len()))?;
    Ok(angzarr_ports::Uuid::from_bytes(root))
}

/// `dead_letters.behind` of one that holds its handler at the event: the event's own
/// sequence is in it once the handler has gone on.
pub const HELD: i64 = -1;

/// A dead letter's row on its stream, as its columns hold it.
pub struct LetterRow {
    pub id: i64,
    pub handler: String,
    pub handler_kind: i64,
    pub event: Vec<u8>,
    pub failures: i64,
    /// Of its first failure and its latest: when, why's kind and why.
    pub first: (Vec<u8>, String, Vec<u8>),
    pub latest: (Vec<u8>, String, Vec<u8>),
    pub counts: bool,
    pub passing_at: Option<i64>,
    pub behind: i64,
}

impl LetterRow {
    /// The dead letter on `cover` it holds, decoded, and its event's own bytes.
    pub fn letter<D: Dialect>(self, cover: Cover) -> Result<(Letter, Vec<u8>), StoreError> {
        match self.decoded(&cover) {
            Ok(letter) => Ok((letter, self.event)),
            Err(column) => Err(StoreError::dead_letter_unreadable(
                cover,
                D::bad_column(column),
            )),
        }
    }

    /// The dead letter, or the column whose value is none that a store writes.
    fn decoded(&self, cover: &Cover) -> Result<Letter, &'static str> {
        let kind = i32::try_from(self.handler_kind).ok();
        let kind = kind.and_then(|kind| ComponentKind::try_from(kind).ok());
        let event = EventPage::decode(self.event.as_slice()).ok();
        Ok(Letter {
            id: LetterId(self.id.try_into().map_err(|_| "id")?),
            handler: self.handler.clone(),
            handler_kind: (kind.filter(|kind| *kind != ComponentKind::Unspecified))
                .ok_or("handler_kind")?,
            stream: cover.clone(),
            event: (event.filter(|event| event.sequence.is_some())).ok_or("event")?,
            failures: self.failures.try_into().map_err(|_| "failures")?,
            first: failure(&self.first, ["first_at", "first_why_kind", "first_why"])?,
            latest: failure(&self.latest, ["latest_at", "latest_why_kind", "latest_why"])?,
            behind: self.behind != HELD,
            counts: self.counts,
            passes: self.passing_at.is_some(),
        })
    }
}

/// `at` as `dead_letters.passing_at` holds it: nanoseconds since the epoch,
/// none for one before it, and for one past the last that it counts, that one.
pub fn nanos(at: Timestamp) -> i64 {
    i64::try_from(at.as_nanosecond().max(0)).unwrap_or(i64::MAX)
}

/// The instant that [`nanos`] stored.
pub fn instant(nanos: i64) -> Timestamp {
    Timestamp::from_nanosecond(nanos.max(0).into()).unwrap_or(Timestamp::MAX)
}

/// The instant that a `recorded_at` column holds
/// ([`instant_column`](crate::statements::instant_column)).
pub fn recorded(nanos: i64) -> Timestamp {
    let range = if nanos < 0 {
        Timestamp::MIN
    } else {
        Timestamp::MAX
    };
    Timestamp::from_nanosecond(nanos.into()).unwrap_or(range)
}

/// When a dead letter's event failed first, of its column's bytes.
pub fn first_failed<D: Dialect>(at: &[u8]) -> Result<Timestamp, Cause> {
    instant_of(at).map_err(|_| D::bad_column("first_at"))
}

/// The instant that `at`, Protobuf's bytes, holds: one that does not exist is
/// the nearest, so that what stands beside it is read.
fn instant_of(at: &[u8]) -> Result<Timestamp, prost::DecodeError> {
    Ok(prost_types::Timestamp::decode(at)?.nearest())
}

/// A stored failure, decoded, or the one of its columns that is damaged.
fn failure(
    (at, kind, why): &(Vec<u8>, String, Vec<u8>),
    [at_column, kind_column, why_column]: [&'static str; 3],
) -> Result<LetterFailure, &'static str> {
    let why = match kind.as_str() {
        "transport" => Any::decode(why.as_slice()).map(Why::Transport),
        "reasons" => DiagnosticList::decode(why.as_slice()).map(Why::Reasons),
        _ => return Err(kind_column),
    };
    Ok(LetterFailure {
        at: instant_of(at).map_err(|_| at_column)?,
        why: why.map_err(|_| why_column)?,
    })
}

/// A suspension's stored row: its aggregate, its stream's edition (`''` for
/// main) and root (sixteen bytes), or neither for the whole aggregate, nor an
/// aggregate for the whole handler, and its component. A root of another
/// length, or none in an edition, is [`bad_root`].
pub fn suspension<D: Dialect>(
    aggregate: String,
    edition: String,
    root: &[u8],
    component: String,
) -> Result<Suspension, StoreError> {
    let stream = match (edition.as_str(), root) {
        ("", []) => None,
        _ => Some(SuspendedStream {
            root: stream_root::<D>(root)?,
            edition: Some(edition).filter(|e| !e.is_empty()),
        }),
    };
    Ok(Suspension {
        aggregate,
        stream,
        component,
    })
}

/// Since when a suspension is in place, as its column holds it.
pub fn since<D: Dialect>(at: &[u8]) -> Result<Timestamp, StoreError> {
    instant_of(at).map_err(|error| StoreError::Damaged {
        cause: D::undecodable(error.to_string()),
    })
}
