//! The JSONL format's records: one per line, each one object with one key,
//! its kind. The proto messages inside are proto3 JSON values (the crate's
//! documentation has the format); the envelopes are these serde structs,
//! which refuse a key they do not know.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// One line of the file.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Record {
    /// The first line: what the file is and what wrote it.
    Header(Header),
    /// One of a stream's own pages.
    Page(PageRecord),
    /// A stream's snapshot.
    Snapshot(SnapshotRecord),
    /// A handler's position on a stream, above 0 or waiting.
    Position(PositionRecord),
    /// A reactor's state on a stream.
    ReactorState(ReactorStateRecord),
    /// A dead letter about a stream.
    DeadLetter(DeadLetterRecord),
    /// A suspension in place: the runtime's operational state.
    Suspension(SuspensionRecord),
    /// The last line: the counts, as the store reported them while
    /// exporting.
    End(End),
}

/// The first line, as this build writes it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Header {
    /// [`FORMAT`](crate::FORMAT).
    pub format: String,
    /// The version of the records' JSON
    /// ([`SCHEMA_VERSION`](crate::SCHEMA_VERSION) of the build that wrote
    /// it).
    #[serde(rename = "schema_version")]
    pub schema_version: u32,
    /// The backend the rows came from, as its package names it.
    pub store: String,
    /// The versions of the store's ledger, in order.
    pub ledger: Vec<u64>,
}

/// A page and the stream it is on (`Cover`, `EventPage`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageRecord {
    pub cover: Value,
    pub page: Value,
}

/// A snapshot and its stream (`Cover`, `Snapshot`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotRecord {
    pub cover: Value,
    pub snapshot: Value,
}

/// A handler's next sequence on a stream, and what it waits on there: a
/// failure's stable code, or `""` for work it has not finished; absent
/// while it waits on nothing. `target` is the aggregate whose failure it is,
/// absent where that is not named.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionRecord {
    pub cover: Value,
    pub handler: String,
    pub next: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// A reactor's state on a stream it reacts to (`Cover`, `Snapshot`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReactorStateRecord {
    pub cover: Value,
    pub reactor: String,
    pub state: Value,
}

/// A dead letter (`AngzarrDeadLetter`), its stream and where on it, its
/// store-assigned id, its replays, oldest first, absent with none, and the
/// stream it parks for its receiver (a `Cover`), absent while it parks
/// none.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub cover: Value,
    pub at: At,
    pub letter: Value,
    pub id: Count,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replays: Vec<ReplayRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parks: Option<Value>,
}

/// One replay of a dead letter (`DeadLetterReplay`): when it was requested
/// (a `Timestamp`), its outcome by name (`REPLAY_OUTCOME_APPLIED`), when
/// the outcome left pending, and why: at most one of `reason` (a
/// `Diagnostic`), `refusal` and `transport` (each an `Any`, expanded); its
/// warnings by name (`REPLAY_WARNING_RESEQUENCED`), a projector's
/// `preview` (an `Any`, expanded) and the id of the letter holding it
/// while pending (`heldBy`), each absent with none.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplayRecord {
    pub replayed_at: Value,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_at: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_by: Option<Count>,
}

/// A suspension: its aggregate, its stream's root (a `UUID` in proto3 JSON)
/// and edition (absent for main) unless it holds every stream of the
/// aggregate, and its component unless it holds every event handler.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuspensionRecord {
    pub aggregate: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component: Option<String>,
}

/// Where on its stream a dead letter is: `{"sequence": "N"}` or
/// `{"commandId": UUID}` (a `UUID` in proto3 JSON).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum At {
    Sequence(Count),
    CommandId(Value),
}

/// The last line: how many records lie between the header and it, and
/// each stream's counts, in the file's order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct End {
    pub records: Count,
    pub streams: Vec<StreamCount>,
}

/// One stream's counts: its own pages, its head (the sequence after its
/// last own page, 0 with none), its snapshot's sequence if it has one,
/// its positions, its reactors' states and its dead letters.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamCount {
    pub cover: Value,
    pub pages: Count,
    pub head: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Count>,
    pub positions: Count,
    pub reactor_states: Count,
    pub dead_letters: Count,
}

/// A digest's first line, `{"header": ...}`: what it is and its version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DigestHeader {
    /// [`DIGEST_FORMAT`](crate::DIGEST_FORMAT).
    pub format: String,
    /// The version of its lines' JSON, the export's
    /// ([`SCHEMA_VERSION`](crate::SCHEMA_VERSION)).
    pub schema_version: u32,
}

/// A digest's first line.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum DigestRecord {
    Header(DigestHeader),
}

/// One line of a re-fold digest: a stream folded, its head, and its
/// state (an `Any`, expanded), absent for an aggregate with no form of its
/// state to show. Not a record of the export's file: a digest is a file
/// of its own.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DigestLine {
    pub cover: Value,
    pub head: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<Value>,
}

/// A `uint64`, written as proto3 JSON writes one: a decimal string.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Count(pub u64);

impl Serialize for Count {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for Count {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Count, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map(Count).map_err(|_| {
            serde::de::Error::invalid_value(serde::de::Unexpected::Str(&text), &"a decimal uint64")
        })
    }
}
