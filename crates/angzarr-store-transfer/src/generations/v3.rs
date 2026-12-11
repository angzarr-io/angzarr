//! Schema version 3: the JSON an export of generation `20261210` holds
//! (angzarr `39fea79` on, spec `cd71fc5` and `b2bc49a`), frozen, and the
//! step that brings version 2 to it. The current version: what an import
//! lands, through the build's descriptors, and what an upgrade writes.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{v1, v2, At, Count, LeftOut, Lined};

/// The tombstone's type as angzarr-ports spelled it before the spec held
/// it: a purged stream's tombstone written then carries it.
const PORTS_TOMBSTONE: &str = "angzarr.ports.v1.StreamClosed";

/// The tombstone's type URL as the spec holds it (`io.angzarr.v1`).
const TOMBSTONE_URL: &str = "/io.angzarr.v1.StreamClosed";

/// A file of this version: its records, each with its line, and what the
/// steps to it left out.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Export {
    pub records: Vec<Lined<Record>>,
    pub left_out: Vec<LeftOut>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Record {
    Page(Box<PageRecord>),
    Snapshot(Box<SnapshotRecord>),
    Position(PositionRecord),
    DeadLetter(Box<DeadLetterRecord>),
    End(End),
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct PageRecord {
    pub cover: Cover,
    pub page: EventPage,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct SnapshotRecord {
    pub cover: Cover,
    pub snapshot: Snapshot,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct PositionRecord {
    pub cover: Cover,
    pub handler: String,
    pub next: Count,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub cover: Cover,
    pub at: At,
    pub letter: DeadLetter,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct End {
    pub records: Count,
    pub streams: Vec<StreamCount>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct StreamCount {
    pub cover: Cover,
    pub pages: Count,
    pub head: Count,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Count>,
    pub positions: Count,
    pub dead_letters: Count,
}

/// `Cover`: the stream's `aggregate`.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Cover {
    pub aggregate: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub edition: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Sequence {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence: Option<Count>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_count: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventPage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta_event: Option<MetaEvent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta: Option<EventMeta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence: Option<Sequence>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct MetaEvent {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created: Option<EditionCreated>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended: Option<Empty>,
}

/// `EditionCreated`: the fork's parent edition, none for main.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EditionCreated {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
}

/// A message with no field.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Empty {}

/// `EventMeta`: a command's, a fact's or a process manager's event's cause.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<CommandCause>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fact: Option<FactCause>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<EventCause>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded_at: Option<Value>,
    pub rules_version: String,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandCause {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<Empty>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub produced: Option<Produced>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct FactCause {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fact_id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub produced: Option<Produced>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventCause {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub produced: Option<Produced>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Produced {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub causation: Option<EventRef>,
    pub component: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depth: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventRef {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<Cover>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence: Option<Sequence>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Snapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence: Option<Sequence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<Value>,
    pub rules_version: String,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventBook {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cover: Option<Cover>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Snapshot>,
    pub pages: Vec<EventPage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_sequence: Option<Sequence>,
}

/// `AngzarrDeadLetter`: a rejected command, rejected events, a rejected
/// fact or a process manager's refused command.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct DeadLetter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_command: Option<CommandBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_events: Option<EventBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_fact: Option<ReferenceBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_refusal: Option<RefusedCommand>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_count: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub occurred_at: Option<Value>,
    pub source_component: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_component_kind: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandBook {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cover: Option<Cover>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page: Option<CommandPage>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandPage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<ClientProvenance>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub produced: Option<Produced>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command_id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ClientProvenance {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handling: Option<Handling>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Handling {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_sequence: Option<Sequence>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ReferenceBook {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cover: Option<Cover>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page: Option<FactPage>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct FactPage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub produced: Option<Produced>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fact_id: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct RefusedCommand {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trigger: Option<EventBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<CommandBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance: Option<Cover>,
}

// ------------------------------------------------------------ the step

/// A cover's `domain` is its `aggregate`.
pub(crate) fn cover(c: v2::Cover) -> Cover {
    Cover {
        aggregate: c.domain,
        root: c.root,
        edition: c.edition,
    }
}

fn sequence(s: v2::Sequence) -> Sequence {
    Sequence {
        sequence: s.sequence,
        sub: s.sub,
        sub_count: s.sub_count,
    }
}

/// A purge's tombstone written while angzarr-ports held its type names the
/// spec's type; every other payload is the application's, untouched.
fn event(any: Value) -> Value {
    match any {
        Value::Object(mut fields) => {
            let ports = fields
                .get("@type")
                .and_then(Value::as_str)
                .is_some_and(|url| url.rsplit('/').next() == Some(PORTS_TOMBSTONE));
            if ports {
                fields.insert("@type".to_string(), Value::from(TOMBSTONE_URL));
            }
            Value::Object(fields)
        }
        other => other,
    }
}

/// A file of this version written while angzarr-ports held the
/// tombstone's type (angzarr `39fea79` to `d6b1439`) names that type;
/// read, it names the spec's, as the step from 2 does: the same JSON but
/// for that one framework type, so no version of its own.
pub(crate) fn tombstones_named_by_the_spec(export: &mut Export) {
    let named = |page: &mut EventPage| page.event = page.event.take().map(event);
    for lined in &mut export.records {
        match &mut lined.record {
            Record::Page(p) => named(&mut p.page),
            Record::DeadLetter(d) => {
                let books = [
                    d.letter.rejected_events.as_mut(),
                    (d.letter.rejected_refusal.as_mut()).and_then(|r| r.trigger.as_mut()),
                ];
                for book in books.into_iter().flatten() {
                    book.pages.iter_mut().for_each(named);
                }
            }
            _ => {}
        }
    }
}

fn page(p: v2::EventPage) -> EventPage {
    EventPage {
        event: p.event.map(event),
        meta_event: p.meta_event.map(|m| MetaEvent {
            created: m
                .created
                .map(|v1::Empty {}| EditionCreated { parent: None }),
            ended: m.ended.map(|v1::Empty {}| Empty {}),
        }),
        meta: p.meta.map(meta),
        sequence: p.sequence.map(sequence),
    }
}

fn produced(p: v2::Produced) -> Produced {
    Produced {
        causation: p.causation.map(|r| EventRef {
            stream: r.stream.map(cover),
            sequence: r.sequence.map(sequence),
        }),
        component: p.component,
        depth: p.depth,
    }
}

fn meta(m: v2::EventMeta) -> EventMeta {
    EventMeta {
        command: m.command.map(|c| CommandCause {
            command_id: c.command_id,
            client: c.client.map(|v1::Empty {}| Empty {}),
            produced: c.produced.map(produced),
        }),
        fact: m.fact.map(|f| FactCause {
            fact_id: f.fact_id,
            external: f.external,
            produced: f.produced.map(produced),
        }),
        event: None,
        correlation_id: m.correlation_id,
        recorded_at: m.recorded_at,
        rules_version: m.rules_version,
    }
}

fn snapshot(s: v2::Snapshot) -> Snapshot {
    Snapshot {
        sequence: s.sequence.map(sequence),
        state: s.state,
        rules_version: s.rules_version,
    }
}

fn event_book(b: v2::EventBook) -> EventBook {
    EventBook {
        cover: b.cover.map(cover),
        snapshot: b.snapshot.map(snapshot),
        pages: b.pages.into_iter().map(page).collect(),
        next_sequence: b.next_sequence.map(sequence),
    }
}

fn command_book(b: v2::CommandBook) -> CommandBook {
    CommandBook {
        cover: b.cover.map(cover),
        page: b.page.map(|p| CommandPage {
            payload: p.payload,
            client: p.client.map(|c| ClientProvenance {
                handling: c.handling.map(|h| Handling {
                    expected_sequence: h.expected_sequence.map(sequence),
                }),
            }),
            produced: p.produced.map(produced),
            command_id: p.command_id,
            correlation_id: p.correlation_id,
        }),
    }
}

fn dead_letter(l: v2::DeadLetter) -> DeadLetter {
    DeadLetter {
        rejected_command: l.rejected_command.map(command_book),
        rejected_events: l.rejected_events.map(event_book),
        rejected_fact: None,
        rejected_refusal: None,
        refusal: l.refusal,
        reason: l.reason,
        transport: l.transport,
        retry_count: l.retry_count,
        occurred_at: l.occurred_at,
        source_component: l.source_component,
        source_component_kind: l.source_component_kind,
    }
}

fn record(r: v2::Record) -> Record {
    match r {
        v2::Record::Page(p) => Record::Page(Box::new(PageRecord {
            cover: cover(p.cover),
            page: page(p.page),
        })),
        v2::Record::Snapshot(s) => Record::Snapshot(Box::new(SnapshotRecord {
            cover: cover(s.cover),
            snapshot: snapshot(s.snapshot),
        })),
        v2::Record::Position(p) => Record::Position(PositionRecord {
            cover: cover(p.cover),
            handler: p.handler,
            next: p.next,
        }),
        v2::Record::DeadLetter(d) => Record::DeadLetter(Box::new(DeadLetterRecord {
            cover: cover(d.cover),
            at: d.at,
            letter: dead_letter(d.letter),
        })),
        v2::Record::End(e) => Record::End(End {
            records: e.records,
            streams: (e.streams.into_iter())
                .map(|c| StreamCount {
                    cover: cover(c.cover),
                    pages: c.pages,
                    head: c.head,
                    snapshot: c.snapshot,
                    positions: c.positions,
                    dead_letters: c.dead_letters,
                })
                .collect(),
        }),
    }
}

/// Version 2 to 3: a cover's `domain` is its `aggregate`, at every cover
/// of the record (never inside a payload), and a purge's tombstone names
/// the spec's type. What 3 adds (a fork's parent, a process manager's
/// event cause, the rejected fact and refusal letters) is absent.
impl From<v2::Export> for Export {
    fn from(old: v2::Export) -> Export {
        Export {
            records: (old.records.into_iter())
                .map(|Lined { line, record: r }| Lined {
                    line,
                    record: record(r),
                })
                .collect(),
            left_out: old.left_out,
        }
    }
}
