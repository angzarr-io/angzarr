//! Schema version 8: version 7's records, each handler's position with what
//! the handler waits on there (angzarr-ports' `Position::waiting`); and the
//! step that brings version 7 to it. The current version: what an import
//! lands, through the build's descriptors, and what an upgrade writes.
//!
//! Every other record is spelled as version 7 spells it, so its types are
//! version 7's; [`Record`] and [`PositionRecord`] are this version's own.
//!
//! **The step.** A version 7 file says a stream is parked by its letters
//! alone (`parks`), and once the last of them is gone nothing would say its
//! handler is not done there. So each stream a letter parks is marked
//! ([`DEAD_LETTERED`]) beside its receiver's position, once however many
//! letters park it, as a store's own upgrade marks it (migration 0020); one
//! with no position gets one at 0, at the line of the first letter that
//! parks it, in its stream's place among the positions and counted by the
//! end. Every other position waits on nothing.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{v7, Count, LeftOut, Lined};

pub use super::v7::{
    Cover, DeadLetter, DeadLetterRecord, End, Outcome, PageRecord, ReactorStateRecord, Replay,
    SnapshotRecord, StreamCount, SuspensionRecord, UndecodablePayload, Warning, Why,
};

/// What a position beside a parked stream waits on: the code a park saves.
const DEAD_LETTERED: &str = "dead-lettered";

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

/// A handler's position on a stream, and what it waits on there: a
/// failure's stable code, or `""` for work it has not finished; absent
/// while it waits on nothing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionRecord {
    pub cover: Cover,
    pub handler: String,
    pub next: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,
}

// ------------------------------------------------------------ the step

/// A stream and its receiver, as a map tells them apart.
type Place = (String, String);

fn place(cover: &Cover, handler: &str) -> Place {
    let cover = serde_json::to_string(cover).unwrap_or_default();
    (cover, handler.to_string())
}

/// Each stream a letter of `records` parks, for whom, with the line of the
/// first letter that does.
fn parked(records: &[Lined<v7::Record>]) -> BTreeMap<Place, (u64, Cover)> {
    let mut parked = BTreeMap::new();
    for Lined { line, record } in records {
        if let v7::Record::DeadLetter(letter) = record {
            if let Some(cover) = &letter.parks {
                (parked.entry(place(cover, &letter.letter.source_component)))
                    .or_insert((*line, cover.clone()));
            }
        }
    }
    parked
}

fn record(r: v7::Record, parked: &mut BTreeMap<Place, (u64, Cover)>) -> Record {
    match r {
        v7::Record::Page(p) => Record::Page(p),
        v7::Record::Snapshot(s) => Record::Snapshot(s),
        v7::Record::Position(p) => {
            let waits = parked.remove(&place(&p.cover, &p.handler)).is_some();
            Record::Position(PositionRecord {
                cover: p.cover,
                handler: p.handler,
                next: p.next,
                waiting: waits.then(|| DEAD_LETTERED.to_string()),
            })
        }
        v7::Record::ReactorState(s) => Record::ReactorState(s),
        v7::Record::DeadLetter(d) => Record::DeadLetter(d),
        v7::Record::Suspension(s) => Record::Suspension(s),
        v7::Record::End(e) => Record::End(e),
    }
}

/// Where in `records` a new position of `handler` on `cover` goes: after
/// the stream's pages, its snapshot and the positions of handlers before
/// it; a stream with none of them has it first; and one the file holds no
/// record of goes after every stream.
fn position_goes(records: &[Lined<Record>], cover: &Cover, handler: &str) -> usize {
    let before = |record: &Record| match record {
        Record::Page(p) => p.cover == *cover,
        Record::Snapshot(s) => s.cover == *cover,
        Record::Position(p) => p.cover == *cover && *p.handler < *handler,
        _ => false,
    };
    let of_the_stream = |record: &Record| match record {
        Record::Position(p) => p.cover == *cover,
        Record::ReactorState(s) => s.cover == *cover,
        Record::DeadLetter(d) => d.cover == *cover,
        _ => false,
    };
    let of_no_stream = |record: &Record| matches!(record, Record::Suspension(_) | Record::End(_));
    let first = |is: &dyn Fn(&Record) -> bool| records.iter().position(|r| is(&r.record));
    (records.iter().rposition(|r| before(&r.record)))
        .map(|last| last + 1)
        .or_else(|| first(&of_the_stream))
        .or_else(|| first(&of_no_stream))
        .unwrap_or(records.len())
}

/// `end` counting one position more, on `cover`.
fn count_position(end: &mut End, cover: &Cover) {
    end.records.0 += 1;
    if let Some(stream) = end.streams.iter_mut().find(|s| s.cover == *cover) {
        stream.positions.0 += 1;
        return;
    }
    end.streams.push(StreamCount {
        cover: cover.clone(),
        pages: Count(0),
        head: Count(0),
        snapshot: None,
        positions: Count(1),
        reactor_states: Count(0),
        dead_letters: Count(0),
    });
}

/// Version 7 to 8: each parked stream marked beside its receiver's
/// position, and every other record as it was.
impl From<v7::Export> for Export {
    fn from(old: v7::Export) -> Export {
        let mut parked = parked(&old.records);
        let mut records: Vec<Lined<Record>> = (old.records.into_iter())
            .map(|Lined { line, record: r }| Lined {
                line,
                record: record(r, &mut parked),
            })
            .collect();
        for ((_, handler), (line, cover)) in parked {
            for lined in &mut records {
                if let Record::End(end) = &mut lined.record {
                    count_position(end, &cover);
                }
            }
            let at = position_goes(&records, &cover, &handler);
            let position = Record::Position(PositionRecord {
                cover,
                handler,
                next: Count(0),
                waiting: Some(DEAD_LETTERED.to_string()),
            });
            records.insert(
                at,
                Lined {
                    line,
                    record: position,
                },
            );
        }
        Export {
            records,
            left_out: old.left_out,
        }
    }
}
