//! Schema version 2: the JSON an export of generation `20261209` holds
//! (angzarr `7741044`, spec `d80461b`), frozen, and the step that brings
//! version 1 to it. Spelled as [`super::v1`] is: the framework's fields,
//! every `Any` and unchanged leaf opaque.

use serde::Deserialize;
use serde_json::Value;

use super::{v1, At, Count, LeftOut, Lined, Omission};

/// A file of this version: its records, each with its line, and what the
/// steps to it left out.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Export {
    pub records: Vec<Lined<Record>>,
    pub left_out: Vec<LeftOut>,
}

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

/// `Cover`: still `domain`.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Cover {
    pub domain: String,
    pub root: Option<Value>,
    pub edition: Option<String>,
}

/// `Sequence`: an event's place, a message of its own.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Sequence {
    pub sequence: Option<Count>,
    pub sub: Option<Value>,
    pub sub_count: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventPage {
    pub event: Option<Value>,
    pub meta_event: Option<MetaEvent>,
    pub meta: Option<EventMeta>,
    pub sequence: Option<Sequence>,
}

/// `MetaEvent`: a fork (no parent yet) or an edition's end.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct MetaEvent {
    pub created: Option<v1::Empty>,
    pub ended: Option<v1::Empty>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventMeta {
    pub command: Option<CommandCause>,
    pub fact: Option<FactCause>,
    pub correlation_id: Option<Value>,
    pub recorded_at: Option<Value>,
    pub rules_version: String,
}

/// `CommandCause`: its provenance, a client's or produced.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandCause {
    pub command_id: Option<Value>,
    pub client: Option<v1::Empty>,
    pub produced: Option<Produced>,
}

/// `FactCause`: `factId`, and an external origin or produced.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct FactCause {
    pub fact_id: Option<Value>,
    pub external: Option<Value>,
    pub produced: Option<Produced>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Produced {
    pub causation: Option<EventRef>,
    pub component: String,
    pub depth: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventRef {
    pub stream: Option<Cover>,
    pub sequence: Option<Sequence>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Snapshot {
    pub sequence: Option<Sequence>,
    pub state: Option<Value>,
    pub rules_version: String,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct EventBook {
    pub cover: Option<Cover>,
    pub snapshot: Option<Snapshot>,
    pub pages: Vec<EventPage>,
    pub next_sequence: Option<Sequence>,
}

/// `AngzarrDeadLetter`: a rejected command or rejected events.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct DeadLetter {
    pub rejected_command: Option<CommandBook>,
    pub rejected_events: Option<EventBook>,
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

/// `CommandPage`: a command alone, its provenance a client's or produced.
#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CommandPage {
    pub payload: Option<Value>,
    pub client: Option<ClientProvenance>,
    pub produced: Option<Produced>,
    pub command_id: Option<Value>,
    pub correlation_id: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct ClientProvenance {
    pub handling: Option<Handling>,
}

#[derive(Clone, Debug, PartialEq, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Handling {
    pub expected_sequence: Option<Sequence>,
}

// ------------------------------------------------------------ the step

/// A bare sequence as this version's `Sequence`: present, `{}` at 0.
fn sequence(n: Option<Count>) -> Sequence {
    Sequence {
        sequence: n.filter(|n| n.0 > 0),
        ..Sequence::default()
    }
}

pub(crate) fn cover(c: v1::Cover) -> Cover {
    Cover {
        domain: c.domain,
        root: c.root,
        edition: c.edition,
    }
}

fn page(p: v1::EventPage) -> EventPage {
    EventPage {
        event: p.event,
        meta_event: p.meta_event.map(|m| MetaEvent {
            created: m.created,
            ended: None,
        }),
        meta: p.meta.map(meta),
        sequence: Some(sequence(p.sequence)),
    }
}

/// A command's cause keeps its id, its provenance unknown; a fact's id was
/// its `commandId`, and its `origin` is its external provenance.
fn meta(m: v1::EventMeta) -> EventMeta {
    EventMeta {
        command: m.command.map(|c| CommandCause {
            command_id: c.command_id,
            ..CommandCause::default()
        }),
        fact: m.fact.map(|f| FactCause {
            fact_id: f.command_id,
            external: f.origin,
            produced: None,
        }),
        correlation_id: m.correlation_id,
        recorded_at: m.recorded_at,
        rules_version: m.rules_version,
    }
}

fn snapshot(s: v1::Snapshot) -> Snapshot {
    Snapshot {
        sequence: Some(sequence(s.sequence)),
        state: s.state,
        rules_version: s.rules_version,
    }
}

fn event_ref(r: v1::EventRef) -> EventRef {
    EventRef {
        stream: r.stream.map(cover),
        sequence: Some(sequence(r.sequence)),
    }
}

/// Rejected events: their pages and snapshot stepped. Presence notices
/// have no counterpart.
fn event_book(b: v1::EventBook) -> Result<EventBook, Omission> {
    if !b.notices.is_empty() {
        return Err(Omission::PresenceNotices);
    }
    Ok(EventBook {
        cover: b.cover.map(cover),
        snapshot: b.snapshot.map(snapshot),
        pages: b.pages.into_iter().map(page).collect(),
        next_sequence: b.next_sequence.map(|n| sequence(Some(n))),
    })
}

/// A rejected command: a client's command keeps its handling as its
/// client provenance (none, unknown, without one). A rejected fact has no
/// counterpart.
fn command_book(b: v1::CommandBook) -> Result<CommandBook, Omission> {
    let page = match b.page {
        None => None,
        Some(v1::CommandPage { fact: Some(_), .. }) => return Err(Omission::RejectedFact),
        Some(p) => Some(CommandPage {
            payload: p.command.as_ref().and_then(|c| c.payload.clone()),
            client: p
                .command
                .and_then(|c| c.handling)
                .map(|h| ClientProvenance {
                    handling: Some(Handling {
                        expected_sequence: h.expected_sequence.map(|n| sequence(Some(n))),
                    }),
                }),
            produced: None,
            command_id: p.command_id,
            correlation_id: p.correlation_id,
        }),
    };
    Ok(CommandBook {
        cover: b.cover.map(cover),
        page,
    })
}

/// A policy's rejected command, produced by its component from its
/// causation; its depth was never recorded, so it is unset. A policy's
/// rejected fact has no counterpart.
fn reaction(r: v1::ReactionDelivery) -> Result<CommandBook, Omission> {
    if r.fact.is_some() {
        return Err(Omission::ReactionFact);
    }
    Ok(CommandBook {
        cover: r.cover.map(cover),
        page: Some(CommandPage {
            payload: r.command,
            client: None,
            produced: Some(Produced {
                causation: r.causation.map(event_ref),
                component: r.component,
                depth: None,
            }),
            command_id: r.command_id,
            correlation_id: r.correlation_id,
        }),
    })
}

fn dead_letter(l: v1::DeadLetter) -> Result<DeadLetter, Omission> {
    if l.failed_edition_removal.is_some() {
        return Err(Omission::EditionRemoval);
    }
    let rejected_command = match (l.rejected_command, l.rejected_reaction) {
        (Some(b), _) => Some(command_book(b)?),
        (None, Some(r)) => Some(reaction(r)?),
        (None, None) => None,
    };
    Ok(DeadLetter {
        rejected_command,
        rejected_events: l.rejected_events.map(event_book).transpose()?,
        refusal: l.refusal,
        reason: l.reason,
        transport: l.transport,
        retry_count: l.retry_count,
        occurred_at: l.occurred_at,
        source_component: l.source_component,
        source_component_kind: l.source_component_kind,
    })
}

fn stream_count(c: v1::StreamCount) -> StreamCount {
    StreamCount {
        cover: cover(c.cover),
        pages: c.pages,
        head: c.head,
        snapshot: c.snapshot,
        positions: c.positions,
        dead_letters: c.dead_letters,
    }
}

/// One record stepped; a dead letter with no counterpart is left out.
fn record(r: v1::Record) -> Result<Record, Omission> {
    Ok(match r {
        v1::Record::Page(p) => Record::Page(Box::new(PageRecord {
            cover: cover(p.cover),
            page: page(p.page),
        })),
        v1::Record::Snapshot(s) => Record::Snapshot(Box::new(SnapshotRecord {
            cover: cover(s.cover),
            snapshot: snapshot(s.snapshot),
        })),
        v1::Record::Position(p) => Record::Position(PositionRecord {
            cover: cover(p.cover),
            handler: p.handler,
            next: p.next,
        }),
        v1::Record::DeadLetter(d) => Record::DeadLetter(Box::new(DeadLetterRecord {
            letter: dead_letter(d.letter)?,
            cover: cover(d.cover),
            at: d.at,
        })),
        v1::Record::End(e) => Record::End(End {
            records: e.records,
            streams: e.streams.into_iter().map(stream_count).collect(),
        }),
    })
}

/// Version 1 to 2: `Sequence` a message, a fact's cause `factId` and
/// `external`, provenance on commands, dead letters of the payloads that
/// remain. A letter with no counterpart (a refused fact, a policy's
/// refused fact, a failed edition removal, rejected events with presence
/// notices) is left out, named by its line, and the end's counts lose it.
impl From<v1::Export> for Export {
    fn from(old: v1::Export) -> Export {
        let mut records = Vec::with_capacity(old.records.len());
        let mut left_out = Vec::new();
        let mut uncounted = Vec::new();
        for Lined { line, record: r } in old.records {
            let stream = match &r {
                v1::Record::DeadLetter(d) => Some(cover(d.cover.clone())),
                _ => None,
            };
            match record(r) {
                Ok(record) => records.push(Lined { line, record }),
                Err(why) => {
                    left_out.push(LeftOut { line, why });
                    uncounted.extend(stream);
                }
            }
        }
        for lined in &mut records {
            if let Record::End(end) = &mut lined.record {
                uncount(end, &uncounted);
            }
        }
        Export { records, left_out }
    }
}

/// The end without the letters left out: one record and one of its
/// stream's letters each.
fn uncount(end: &mut End, streams: &[Cover]) {
    for stream in streams {
        end.records.0 = end.records.0.saturating_sub(1);
        if let Some(count) = end.streams.iter_mut().find(|c| &c.cover == stream) {
            count.dead_letters.0 = count.dead_letters.0.saturating_sub(1);
        }
    }
}
