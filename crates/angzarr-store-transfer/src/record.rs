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
    /// A handler's position on a stream, above 0.
    Position(PositionRecord),
    /// A dead letter on a stream.
    DeadLetter(DeadLetterRecord),
    /// Somebody has yet to have an event.
    Outbox(OutboxRecord),
    /// A line of an ingester's: its feed's place, and the number of its next fact.
    Feed(FeedRecord),
    /// A fact that an ingester has yet to send.
    Fact(FactRecord),
    /// What an ingester knows of a fact that came in.
    SeenFact(SeenFactRecord),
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

/// A handler's next sequence on a stream.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionRecord {
    pub cover: Value,
    pub handler: String,
    pub next: Count,
}

/// A dead letter: its stream, its store-assigned id, the handler that failed
/// and its kind (a `ComponentKind` by name), the event it failed on
/// (`EventPage`), how many tries failed, why the first and the latest did,
/// whether it counts towards suspending its whole handler, whether the latest
/// failure can pass by itself, and whether the handler has gone on past the event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub cover: Value,
    pub id: Count,
    pub handler: String,
    pub handler_kind: String,
    pub event: Value,
    pub failures: u32,
    pub first: FailureRecord,
    pub latest: FailureRecord,
    pub counts: bool,
    pub passes: bool,
    pub behind: bool,
}

/// An entry in the outbox: `hearer` has yet to have the stream's event at `sequence`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutboxRecord {
    pub cover: Value,
    pub hearer: String,
    pub sequence: Count,
}

/// A line of an ingester's, keyed as a stream is: the number of its next fact, and where
/// its feed stands (`bytes`), absent where nothing was taken in with a place.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedRecord {
    pub cover: Value,
    pub next: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Value>,
}

/// A fact that waits to be sent, in the page that holds it (`EventPage`), and its line.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactRecord {
    pub cover: Value,
    pub fact: Value,
}

/// That an ingester knows a fact, by its type's full name and its id (a `UUID` in proto3
/// JSON), and since when (`Timestamp`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeenFactRecord {
    pub ingester: String,
    #[serde(rename = "type")]
    pub type_name: String,
    pub id: Value,
    pub at: Value,
}

/// When a try failed (`Timestamp`) and why.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureRecord {
    pub at: Value,
    pub why: WhyRecord,
}

/// Why a try failed: `{"reasons": DiagnosticList}` or `{"transport": Any}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum WhyRecord {
    Reasons(Value),
    Transport(Value),
}

/// A suspension: its aggregate, its stream's root (a `UUID` in proto3 JSON)
/// and edition (absent for main) unless it holds every stream of the
/// aggregate, its component, and since when it is in place (`Timestamp`). A
/// whole handler's names no aggregate: it is empty.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuspensionRecord {
    pub aggregate: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
    pub component: String,
    pub since: Value,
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
/// its positions and its dead letters.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamCount {
    pub cover: Value,
    pub pages: Count,
    pub head: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Count>,
    pub positions: Count,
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
