//! Schema version 5: version 4's records, each dead letter with its
//! store-assigned id and its replays (spec `398c4d1`, decision 14.162: the
//! DLQ admin addresses a letter by its id, `StoredDeadLetter.id`, and keeps
//! its replays beside it, `DeadLetterReplay`), and a letter's
//! `undecodable` payload (decision 14.160: an outbox entry whose bytes do
//! not decode, kept at the no-origin place); and the step that brings
//! version 4 to it. The current version: what an import lands, through
//! the build's descriptors, and what an upgrade writes.
//!
//! Every other record is spelled as version 4 spells it, so its types are
//! version 4's; [`Record`], [`DeadLetterRecord`], [`DeadLetter`] and
//! [`Replay`] are this version's own.
//!
//! **The step.** A version 4 file holds no ids and no replays: each dead
//! letter is given an id in the order the file lists the letters, 1, 2,
//! 3, ..., and no replay. A store landing the file gives a letter kept
//! after the import an id above every imported one.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{v3, v4, At, Count, LeftOut, Lined};

pub use super::v4::{
    Cover, End, PageRecord, PositionRecord, SnapshotRecord, StreamCount, SuspensionRecord,
};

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
    Suspension(SuspensionRecord),
    End(End),
}

/// A dead letter, its stream and where on it, its id (a `uint64`, a
/// decimal string) and its replays, oldest first, absent with none.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub cover: Cover,
    pub at: At,
    pub letter: DeadLetter,
    pub id: Count,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replays: Vec<Replay>,
}

/// `AngzarrDeadLetter`: version 4's, and an undecodable outbox entry.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct DeadLetter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_command: Option<v3::CommandBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_events: Option<v3::EventBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_fact: Option<v3::ReferenceBook>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rejected_refusal: Option<v3::RefusedCommand>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub undecodable: Option<UndecodablePayload>,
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

/// `UndecodablePayload`: the entry's bytes as held (an `Any`), the
/// triggering event it was written past, and its producer.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct UndecodablePayload {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<v3::EventRef>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub component: String,
}

/// One replay of a letter (`DeadLetterReplay`): when it was requested
/// (`replayedAt`, a `Timestamp`), its outcome by name, when the outcome
/// left pending (`outcomeAt`, absent while pending), and why, at most one
/// of `reason` (a `Diagnostic`), `refusal` and `transport` (each an
/// `Any`), absent when nothing needs saying. Two whys are no replay.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ReplayFields", into = "ReplayFields")]
pub struct Replay {
    pub replayed_at: Value,
    pub outcome: Outcome,
    pub outcome_at: Option<Value>,
    pub why: Option<Why>,
}

/// What a replay came to, by the name the distributed transport's
/// `ReplayOutcome` gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    #[serde(rename = "REPLAY_OUTCOME_PENDING")]
    Pending,
    #[serde(rename = "REPLAY_OUTCOME_APPLIED")]
    Applied,
    #[serde(rename = "REPLAY_OUTCOME_DUPLICATE")]
    Duplicate,
    #[serde(rename = "REPLAY_OUTCOME_FAILED")]
    Failed,
}

/// A replay's why, in proto3 JSON.
#[derive(Clone, Debug, PartialEq)]
pub enum Why {
    Reason(Value),
    Refusal(Value),
    Transport(Value),
}

/// A replay as its JSON object spells it: the why as one of three keys.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReplayFields {
    replayed_at: Value,
    outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome_at: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refusal: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transport: Option<Value>,
}

impl TryFrom<ReplayFields> for Replay {
    type Error = &'static str;

    fn try_from(fields: ReplayFields) -> Result<Replay, &'static str> {
        let whys = [
            fields.reason.map(Why::Reason),
            fields.refusal.map(Why::Refusal),
            fields.transport.map(Why::Transport),
        ];
        let mut whys = whys.into_iter().flatten();
        let why = whys.next();
        if whys.next().is_some() {
            return Err("a replay holds at most one of reason, refusal and transport");
        }
        Ok(Replay {
            replayed_at: fields.replayed_at,
            outcome: fields.outcome,
            outcome_at: fields.outcome_at,
            why,
        })
    }
}

impl From<Replay> for ReplayFields {
    fn from(replay: Replay) -> ReplayFields {
        let (mut reason, mut refusal, mut transport) = (None, None, None);
        match replay.why {
            Some(Why::Reason(v)) => reason = Some(v),
            Some(Why::Refusal(v)) => refusal = Some(v),
            Some(Why::Transport(v)) => transport = Some(v),
            None => {}
        }
        ReplayFields {
            replayed_at: replay.replayed_at,
            outcome: replay.outcome,
            outcome_at: replay.outcome_at,
            reason,
            refusal,
            transport,
        }
    }
}

// ------------------------------------------------------------ the step

fn dead_letter(l: v3::DeadLetter) -> DeadLetter {
    DeadLetter {
        rejected_command: l.rejected_command,
        rejected_events: l.rejected_events,
        rejected_fact: l.rejected_fact,
        rejected_refusal: l.rejected_refusal,
        undecodable: None,
        refusal: l.refusal,
        reason: l.reason,
        transport: l.transport,
        retry_count: l.retry_count,
        occurred_at: l.occurred_at,
        source_component: l.source_component,
        source_component_kind: l.source_component_kind,
    }
}

/// `r` at version 5; a dead letter takes the next of `ids`.
fn record(r: v4::Record, ids: &mut impl Iterator<Item = u64>) -> Record {
    match r {
        v4::Record::Page(p) => Record::Page(p),
        v4::Record::Snapshot(s) => Record::Snapshot(s),
        v4::Record::Position(p) => Record::Position(p),
        v4::Record::DeadLetter(d) => Record::DeadLetter(Box::new(DeadLetterRecord {
            cover: d.cover,
            at: d.at,
            letter: dead_letter(d.letter),
            id: Count(ids.next().expect("ids never run out")),
            replays: Vec::new(),
        })),
        v4::Record::Suspension(s) => Record::Suspension(s),
        v4::Record::End(e) => Record::End(e),
    }
}

/// Version 4 to 5: every record as it was; each dead letter given an id
/// in file order, from 1, and no replay.
impl From<v4::Export> for Export {
    fn from(old: v4::Export) -> Export {
        let mut ids = 1u64..;
        Export {
            records: (old.records.into_iter())
                .map(|Lined { line, record: r }| Lined {
                    line,
                    record: record(r, &mut ids),
                })
                .collect(),
            left_out: old.left_out,
        }
    }
}
