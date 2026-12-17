//! Schema version 6: version 5's records, each dead letter with the
//! stream it parks while it is in its receiver's park mark, and each
//! replay with its warnings, its preview and the letter holding it (spec
//! `8789d49`, decision 14.168: the park mark kept in the position store,
//! `DeadLetterReplay.warnings`, `.preview` and `.held_by`); and the step
//! that brings version 5 to it. The current version: what an import
//! lands, through the build's descriptors, and what an upgrade writes.
//!
//! Every other record is spelled as version 5 spells it, so its types are
//! version 5's; [`Record`], [`DeadLetterRecord`], [`Replay`] and
//! [`Warning`] are this version's own.
//!
//! **The step.** A version 5 file holds no park mark and no warning,
//! preview or hold: each letter parks nothing, and each replay is carried
//! with none.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{v5, At, Count, LeftOut, Lined};

pub use super::v5::{
    Cover, DeadLetter, End, Outcome, PageRecord, PositionRecord, SnapshotRecord, StreamCount,
    SuspensionRecord, UndecodablePayload, Why,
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
/// decimal string), its replays, oldest first, absent with none, and the
/// stream it parks for its receiver (a `Cover`), absent while it parks
/// none.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeadLetterRecord {
    pub cover: Cover,
    pub at: At,
    pub letter: DeadLetter,
    pub id: Count,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replays: Vec<Replay>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parks: Option<Cover>,
}

/// One replay of a letter (`DeadLetterReplay`): version 5's, with its
/// warnings by name (absent with none), a projector's preview (an `Any`)
/// and the id of the letter holding it while pending (`heldBy`, a
/// `uint64`), each absent with none.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ReplayFields", into = "ReplayFields")]
pub struct Replay {
    pub replayed_at: Value,
    pub outcome: Outcome,
    pub outcome_at: Option<Value>,
    pub why: Option<Why>,
    pub warnings: Vec<Warning>,
    pub preview: Option<Value>,
    pub held_by: Option<Count>,
}

/// What a replay warns of, by the name the distributed transport's
/// `ReplayWarning` gives it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Warning {
    #[serde(rename = "REPLAY_WARNING_RESEQUENCED")]
    Resequenced,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<Warning>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    preview: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    held_by: Option<Count>,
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
            warnings: fields.warnings,
            preview: fields.preview,
            held_by: fields.held_by,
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
            warnings: replay.warnings,
            preview: replay.preview,
            held_by: replay.held_by,
        }
    }
}

// ------------------------------------------------------------ the step

fn replay(r: v5::Replay) -> Replay {
    Replay {
        replayed_at: r.replayed_at,
        outcome: r.outcome,
        outcome_at: r.outcome_at,
        why: r.why,
        warnings: Vec::new(),
        preview: None,
        held_by: None,
    }
}

fn record(r: v5::Record) -> Record {
    match r {
        v5::Record::Page(p) => Record::Page(p),
        v5::Record::Snapshot(s) => Record::Snapshot(s),
        v5::Record::Position(p) => Record::Position(p),
        v5::Record::DeadLetter(d) => Record::DeadLetter(Box::new(DeadLetterRecord {
            cover: d.cover,
            at: d.at,
            letter: d.letter,
            id: d.id,
            replays: d.replays.into_iter().map(replay).collect(),
            parks: None,
        })),
        v5::Record::Suspension(s) => Record::Suspension(s),
        v5::Record::End(e) => Record::End(e),
    }
}

/// Version 5 to 6: every record as it was; no letter parks, and no replay
/// warns, previews or is held.
impl From<v5::Export> for Export {
    fn from(old: v5::Export) -> Export {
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
