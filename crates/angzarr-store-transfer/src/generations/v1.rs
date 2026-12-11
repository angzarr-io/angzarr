//! Schema version 1: the JSON an export of generation `20261019` holds
//! (angzarr `82f01b8`, spec `153e6aa`), frozen. Only the framework's
//! fields are spelled; every `Any` (a business payload, a state, a
//! refusal) and every leaf whose JSON no later version changes (a `UUID`,
//! a `Timestamp`, a `FactOrigin`, a `Diagnostic`) is an opaque JSON value.
//! A key this version did not write refuses the record.

use serde::Deserialize;
use serde_json::Value;

use super::{At, Count, Lined};

/// A file of this version: its records, each with its line.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Export {
    pub records: Vec<Lined<Record>>,
}

/// One record after the header.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Record {
    Page(Box<PageRecord>),
    Snapshot(Box<SnapshotRecord>),
    Position(PositionRecord),
    DeadLetter(Box<DeadLetterRecord>),
    End(End),
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct PageRecord {
    pub cover: Cover,
    pub page: EventPage,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct SnapshotRecord {
    pub cover: Cover,
    pub snapshot: Snapshot,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct PositionRecord {
    pub cover: Cover,
    pub handler: String,
    pub next: Count,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub cover: Cover,
    pub at: At,
    pub letter: DeadLetter,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct End {
    pub records: Count,
    pub streams: Vec<StreamCount>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct StreamCount {
    pub cover: Cover,
    pub pages: Count,
    pub head: Count,
    pub snapshot: Option<Count>,
    pub positions: Count,
    pub dead_letters: Count,
}

/// `Cover`: the aggregate was its `domain`.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Cover {
    pub domain: String,
    pub root: Option<Value>,
    pub edition: Option<String>,
}

/// `EventPage`: its sequence a bare `uint64`, absent at 0.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventPage {
    pub event: Option<Value>,
    pub meta_event: Option<MetaEvent>,
    pub meta: Option<EventMeta>,
    pub sequence: Option<Count>,
}

/// `MetaEvent`: a fork alone (`EditionCreated`, with no parent).
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct MetaEvent {
    pub created: Option<Empty>,
}

/// A message with no field.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Empty {}

/// `EventMeta`: a command's or a fact's cause.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventMeta {
    pub command: Option<CommandCause>,
    pub fact: Option<FactCause>,
    pub correlation_id: Option<Value>,
    pub recorded_at: Option<Value>,
    pub rules_version: String,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandCause {
    pub command_id: Option<Value>,
}

/// `FactCause`: the fact's id was its `commandId`, its origin `origin`.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct FactCause {
    pub command_id: Option<Value>,
    pub origin: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Snapshot {
    pub sequence: Option<Count>,
    pub state: Option<Value>,
    pub rules_version: String,
}

/// `EventBook`, with the presence `notices` this version carried.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventBook {
    pub cover: Option<Cover>,
    pub snapshot: Option<Snapshot>,
    pub pages: Vec<EventPage>,
    pub next_sequence: Option<Count>,
    pub notices: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventRef {
    pub stream: Option<Cover>,
    pub sequence: Option<Count>,
}

/// `AngzarrDeadLetter` of this version.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct DeadLetter {
    pub rejected_command: Option<CommandBook>,
    pub rejected_reaction: Option<ReactionDelivery>,
    pub rejected_events: Option<EventBook>,
    pub failed_edition_removal: Option<Cover>,
    pub refusal: Option<Value>,
    pub reason: Option<Value>,
    pub transport: Option<Value>,
    pub retry_count: Option<Value>,
    pub occurred_at: Option<Value>,
    pub source_component: String,
    pub source_component_kind: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandBook {
    pub cover: Option<Cover>,
    pub page: Option<CommandPage>,
}

/// `CommandPage`: a command or a fact in its `body`.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandPage {
    pub command: Option<Command>,
    pub fact: Option<Fact>,
    pub command_id: Option<Value>,
    pub correlation_id: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Command {
    pub payload: Option<Value>,
    pub handling: Option<Handling>,
}

/// `Handling`: its expected sequence an `optional uint64`.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Handling {
    pub expected_sequence: Option<Count>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Fact {
    pub payload: Option<Value>,
    pub origin: Option<Value>,
}

/// `ReactionDelivery`: a policy's output, a command or a fact.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ReactionDelivery {
    pub cover: Option<Cover>,
    pub command: Option<Value>,
    pub fact: Option<Value>,
    pub command_id: Option<Value>,
    pub correlation_id: Option<Value>,
    pub causation: Option<EventRef>,
    pub component: String,
}
