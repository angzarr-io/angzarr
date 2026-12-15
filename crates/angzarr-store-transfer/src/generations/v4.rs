//! Schema version 4: version 3's records and a suspension
//! (decision 14.165: an export carries the runtime's operational state
//! and an import restores it), and the step that brings version 3 to it.
//! The current version: what an import lands, through the build's
//! descriptors, and what an upgrade writes.
//!
//! Every record version 3 holds is spelled as version 3 spells it, so its
//! types are version 3's; only [`Record`] is this version's own, with the
//! [`SuspensionRecord`] beside them. A version 3 file holds no suspension:
//! its step carries each record across unchanged.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{v3, LeftOut, Lined};

pub use super::v3::{
    Cover, DeadLetterRecord, End, PageRecord, PositionRecord, SnapshotRecord, StreamCount,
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

/// A suspension in place: its aggregate, its root (a `UUID` in proto3
/// JSON) unless it holds the whole aggregate, and its component unless it
/// holds every event handler.
#[derive(Clone, Debug, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct SuspensionRecord {
    pub aggregate: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub component: Option<String>,
}

// ------------------------------------------------------------ the step

fn record(r: v3::Record) -> Record {
    match r {
        v3::Record::Page(p) => Record::Page(p),
        v3::Record::Snapshot(s) => Record::Snapshot(s),
        v3::Record::Position(p) => Record::Position(p),
        v3::Record::DeadLetter(d) => Record::DeadLetter(d),
        v3::Record::End(e) => Record::End(e),
    }
}

/// Version 3 to 4: every record as it was; version 3 holds no suspension.
impl From<v3::Export> for Export {
    fn from(old: v3::Export) -> Export {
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
