//! Schema version 7: version 6's records, and each reactor's state on each
//! stream it reacts to (spec 14.181; angzarr-ports' `Write::reactor_state`),
//! counted by the end; and the step that brings version 6 to it. The
//! current version: what an import lands, through the build's descriptors,
//! and what an upgrade writes.
//!
//! Every other record is spelled as version 6 spells it, so its types are
//! version 6's; [`Record`], [`ReactorStateRecord`], [`End`] and
//! [`StreamCount`] are this version's own.
//!
//! **The step.** A version 6 file holds no reactor's state: every record is
//! carried as it was, and each stream counts none.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{v6, Count, LeftOut, Lined};

pub use super::v6::{
    Cover, DeadLetter, DeadLetterRecord, Outcome, PageRecord, PositionRecord, Replay,
    SnapshotRecord, SuspensionRecord, UndecodablePayload, Warning, Why,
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
    ReactorState(Box<ReactorStateRecord>),
    DeadLetter(Box<DeadLetterRecord>),
    Suspension(SuspensionRecord),
    End(End),
}

/// A reactor's state on a stream it reacts to, a `Snapshot`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReactorStateRecord {
    pub cover: Cover,
    pub reactor: String,
    pub state: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct End {
    pub records: Count,
    pub streams: Vec<StreamCount>,
}

/// One stream's counts: version 6's, with its reactors' states.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StreamCount {
    pub cover: Cover,
    pub pages: Count,
    pub head: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Count>,
    pub positions: Count,
    pub reactor_states: Count,
    pub dead_letters: Count,
}

// ------------------------------------------------------------ the step

fn count(c: v6::StreamCount) -> StreamCount {
    StreamCount {
        cover: c.cover,
        pages: c.pages,
        head: c.head,
        snapshot: c.snapshot,
        positions: c.positions,
        reactor_states: Count(0),
        dead_letters: c.dead_letters,
    }
}

fn record(r: v6::Record) -> Record {
    match r {
        v6::Record::Page(p) => Record::Page(p),
        v6::Record::Snapshot(s) => Record::Snapshot(s),
        v6::Record::Position(p) => Record::Position(p),
        v6::Record::DeadLetter(d) => Record::DeadLetter(d),
        v6::Record::Suspension(s) => Record::Suspension(s),
        v6::Record::End(e) => Record::End(End {
            records: e.records,
            streams: e.streams.into_iter().map(count).collect(),
        }),
    }
}

/// Version 6 to 7: every record as it was, and no reactor's state.
impl From<v6::Export> for Export {
    fn from(old: v6::Export) -> Export {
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
