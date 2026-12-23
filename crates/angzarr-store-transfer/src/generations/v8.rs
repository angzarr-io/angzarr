//! Schema version 8: version 7's records, each handler's position with what
//! the handler waits on there (angzarr-ports' `Position::waiting`) and the
//! aggregate it waits for (`target`, which the step never names), and each
//! suspension of a stream with the stream's edition; and the step that brings
//! version 7 to it. The current version: what an import
//! lands, through the build's descriptors, and what an upgrade writes.
//!
//! Every other record is spelled as version 7 spells it, so its types are
//! version 7's; [`Record`], [`PositionRecord`] and [`SuspensionRecord`] are
//! this version's own.
//!
//! **The step.** A version 7 file says a stream is parked by its letters
//! alone (`parks`), and once the last of them is gone nothing would say its
//! handler is not done there. So each stream a letter parks is marked
//! ([`DEAD_LETTERED`]) beside its receiver's position, once however many
//! letters park it, as a store's own upgrade marks it (migration 0020); one
//! with no position gets one at 0, at the line of the first letter that
//! parks it, in its stream's place among the positions and counted by the
//! end. A file from before letters said `parks` (version 5 and before) shows
//! a held stream only by its receiver's letter about the very event the
//! position is at, 0 with none: each such stream not parked is marked
//! unfinished in the same way, so that the first start tries it once more
//! (that migration again). Every other position waits on nothing.
//!
//! A version 7 suspension of a root holds it in main and in every edition; a
//! version 8 one holds one stream, in its edition (decision 14.180). So each
//! is main's and one more for each edition the file has the root in, by its
//! events or its positions, at the same line, in their order and counted by
//! the end, as a store's own upgrade makes them. A whole aggregate's stays
//! one.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{v7, At, Count, LeftOut, Lined};

pub use super::v7::{
    Cover, DeadLetter, DeadLetterRecord, End, Outcome, PageRecord, ReactorStateRecord, Replay,
    SnapshotRecord, StreamCount, UndecodablePayload, Warning, Why,
};

/// What a position beside a parked stream waits on: the code a park saves.
const DEAD_LETTERED: &str = "dead-lettered";

/// What a position beside a stream held, but not parked, waits on: work not
/// finished.
const UNFINISHED: &str = "";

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
/// while it waits on nothing; and the aggregate whose failure it is, absent
/// where that is not named, and only ever beside a failure.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionRecord {
    pub cover: Cover,
    pub handler: String,
    pub next: Count,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// A suspension in place: its aggregate, its stream's root (a `UUID` in
/// proto3 JSON) and edition (absent for main) unless it holds the whole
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

// ------------------------------------------------------------ the step

/// A stream and its receiver, as a map tells them apart.
type Place = (String, String);

fn place(cover: &Cover, handler: &str) -> Place {
    let cover = serde_json::to_string(cover).unwrap_or_default();
    (cover, handler.to_string())
}

/// What a stream's receiver waits on there, with the line of the first
/// letter that says so.
struct Waits {
    line: u64,
    cover: Cover,
    on: &'static str,
}

/// Each stream a letter of `records` parks, and each one not parked that a
/// letter holds (one about the event its receiver's position is at), for
/// whom.
fn waiting(records: &[Lined<v7::Record>]) -> BTreeMap<Place, Waits> {
    let next: BTreeMap<Place, u64> = (records.iter())
        .filter_map(|lined| match &lined.record {
            v7::Record::Position(p) => Some((place(&p.cover, &p.handler), p.next.0)),
            _ => None,
        })
        .collect();
    let (mut parked, mut held) = (BTreeMap::new(), BTreeMap::new());
    for Lined { line, record } in records {
        let v7::Record::DeadLetter(letter) = record else {
            continue;
        };
        let (into, cover, on) = match &letter.parks {
            Some(cover) => (&mut parked, cover, DEAD_LETTERED),
            None => (&mut held, &letter.cover, UNFINISHED),
        };
        let at = place(cover, &letter.letter.source_component);
        let position = next.get(&at).copied().unwrap_or_default();
        if letter.parks.is_some() || letter.at == At::Sequence(Count(position)) {
            into.entry(at).or_insert_with(|| Waits {
                line: *line,
                cover: cover.clone(),
                on,
            });
        }
    }
    held.extend(parked);
    held
}

fn record(r: v7::Record, waiting: &mut BTreeMap<Place, Waits>) -> Record {
    match r {
        v7::Record::Page(p) => Record::Page(p),
        v7::Record::Snapshot(s) => Record::Snapshot(s),
        v7::Record::Position(p) => {
            let waits = waiting.remove(&place(&p.cover, &p.handler));
            Record::Position(PositionRecord {
                cover: p.cover,
                handler: p.handler,
                next: p.next,
                waiting: waits.map(|waits| waits.on.to_string()),
                target: None,
            })
        }
        v7::Record::ReactorState(s) => Record::ReactorState(s),
        v7::Record::DeadLetter(d) => Record::DeadLetter(d),
        v7::Record::Suspension(s) => Record::Suspension(SuspensionRecord {
            aggregate: s.aggregate,
            root: s.root,
            edition: None,
            component: s.component,
        }),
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

/// Each edition `records` have `aggregate`'s `root` in, by its events or its
/// positions.
fn editions(records: &[Lined<Record>], aggregate: &str, root: &Value) -> BTreeSet<String> {
    (records.iter())
        .filter_map(|lined| match &lined.record {
            Record::Page(p) => Some(&p.cover),
            Record::Position(p) => Some(&p.cover),
            _ => None,
        })
        .filter(|cover| cover.aggregate == aggregate && cover.root.as_ref() == Some(root))
        .filter_map(|cover| cover.edition.clone())
        .collect()
}

/// `records` with each suspension of a root, main's, given again for each
/// edition the file has the root in, all in a store's order: by aggregate,
/// then the whole aggregate before each stream, main before each edition.
fn suspend_editions(records: &mut Vec<Lined<Record>>) {
    let more: Vec<Lined<Record>> = (records.iter())
        .filter_map(|lined| match &lined.record {
            Record::Suspension(s) => Some((lined.line, s, s.root.as_ref()?)),
            _ => None,
        })
        .flat_map(|(line, s, root)| {
            (editions(records, &s.aggregate, root).into_iter()).map(move |edition| Lined {
                line,
                record: Record::Suspension(SuspensionRecord {
                    edition: Some(edition),
                    ..s.clone()
                }),
            })
        })
        .collect();
    let is = |lined: &Lined<Record>| matches!(lined.record, Record::Suspension(_));
    let Some(last) = records.iter().rposition(is) else {
        return;
    };
    let added = more.len();
    records.splice(last + 1..last + 1, more);
    let first = records.iter().position(is).unwrap_or(last);
    // Stable: those of one edition keep the order they had, by root and
    // then handler.
    records[first..=last + added].sort_by_cached_key(|lined| match &lined.record {
        Record::Suspension(s) => (s.aggregate.clone(), s.root.is_some(), s.edition.clone()),
        _ => Default::default(),
    });
    for lined in records {
        if let Record::End(end) = &mut lined.record {
            end.records.0 += added as u64;
        }
    }
}

/// Version 7 to 8: each parked or held stream marked beside its receiver's
/// position, each suspended root suspended in each of its editions, and
/// every other record as it was.
impl From<v7::Export> for Export {
    fn from(old: v7::Export) -> Export {
        let mut waiting = waiting(&old.records);
        let mut records: Vec<Lined<Record>> = (old.records.into_iter())
            .map(|Lined { line, record: r }| Lined {
                line,
                record: record(r, &mut waiting),
            })
            .collect();
        for ((_, handler), Waits { line, cover, on }) in waiting {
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
                waiting: Some(on.to_string()),
                target: None,
            });
            records.insert(
                at,
                Lined {
                    line,
                    record: position,
                },
            );
        }
        suspend_editions(&mut records);
        Export {
            records,
            left_out: old.left_out,
        }
    }
}
