//! An import's rows judged whole, before any lands ([`plan`]): the shape
//! every store keeps, checked over the set and not by row order, so every
//! store refuses the same sets and lands the same ones. A store holding
//! [`Import`](crate::Import) plans, then lands the plan at once.

use std::collections::{BTreeMap, BTreeSet};

use crate::time::Timestamp;
use angzarr_proto::v1::{event_page, meta_event, Cover, EventPage, Snapshot};

use crate::error::StoreError;
use crate::runtime_store::{Suspended, Suspension};
use crate::store::{ImportRow, Imported, Letter, LetterId};
use crate::stream::{cover, key, Key, StreamRef};
use crate::tombstone;

/// One stream's pages, by sequence, as they land.
#[derive(Clone, PartialEq, Debug)]
pub struct PlannedStream {
    pub stream: Cover,
    pub pages: Vec<EventPage>,
}

/// What an import lands, checked: each stream's pages; each stream's
/// snapshot; each handler's position on a stream, above 0; each dead
/// letter; each suspension, in its order; and their counts.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct ImportPlan {
    pub streams: Vec<PlannedStream>,
    pub snapshots: Vec<(Cover, Snapshot)>,
    pub positions: Vec<(Cover, String, u64)>,
    pub dead_letters: Vec<Letter>,
    pub suspensions: Vec<Suspended>,
    pub imported: Imported,
}

impl ImportPlan {
    /// Whether it lands nothing.
    pub fn is_empty(&self) -> bool {
        self.imported == Imported::default()
    }
}

/// Judge `rows` whole: what lands, or why none of it may.
///
/// Each stream is as stores keep it (decision 14.68, amended), whatever order its rows come in:
/// - pages run on by one from 0 or from the stream's latest
///   tombstone; below that tombstone a purge leaves only earlier
///   tombstones, at rising sequences ([`StoreError::Discontinuous`] otherwise);
/// - a position is its handler's record and only
///   refers to a stream, which another store may hold: it is held to none
///   of the pages;
/// - every cover is a stream ([`StoreError::MalformedStream`]);
/// - a stream has one snapshot, a handler one position and one dead letter on it, an id one dead
///   letter, a suspension one
///   row: a second is a bad file
///   ([`StoreError::ImportDuplicateRow`]); and a snapshot is below its
///   stream's head as imported ([`StoreError::ImportSnapshotPastHead`]);
/// - a stream's end is its last event, and no snapshot covers it
///   ([`StoreError::ImportPastEnd`]): whether a stream has ended is seen by its
///   last event.
pub fn plan(rows: &[ImportRow]) -> Result<ImportPlan, StoreError> {
    let Gathered {
        mut pages,
        snapshots,
        mut positions,
        letters,
        suspensions,
        ids: _,
    } = Gathered::of(rows)?;
    for (k, run) in &mut pages {
        run.sort_by_key(EventPage::plain_sequence);
        check_stream(k, run)?;
        ends_last(k, run, snapshots.get(k))?;
    }
    below_heads(&snapshots, &pages)?;
    positions.retain(|_, next| *next > 0);
    let mut streams: BTreeSet<&Key> = pages.keys().collect();
    streams.extend(snapshots.keys());
    streams.extend(positions.keys().map(|(k, _)| k));
    streams.extend(letters.keys().map(|(k, _)| k));
    let imported = Imported {
        streams: streams.len() as u64,
        pages: pages.values().map(|run| run.len() as u64).sum(),
        snapshots: snapshots.len() as u64,
        positions: positions.len() as u64,
        dead_letters: letters.len() as u64,
        outbox: 0,
        suspensions: suspensions.len() as u64,
    };
    Ok(ImportPlan {
        streams: (pages.into_iter())
            .map(|(k, pages)| PlannedStream {
                stream: cover(&k),
                pages,
            })
            .collect(),
        snapshots: (snapshots.into_iter())
            .map(|(k, s)| (cover(&k), s))
            .collect(),
        positions: (positions.into_iter())
            .map(|((k, handler), next)| (cover(&k), handler, next))
            .collect(),
        dead_letters: letters.into_values().collect(),
        suspensions: (suspensions.into_iter())
            .map(|(suspension, since)| Suspended { suspension, since })
            .collect(),
        imported,
    })
}

/// The rows by kind and key, each key's row once.
struct Gathered {
    pages: BTreeMap<Key, Vec<EventPage>>,
    snapshots: BTreeMap<Key, Snapshot>,
    positions: BTreeMap<(Key, String), u64>,
    letters: BTreeMap<(Key, String), Letter>,
    suspensions: BTreeMap<Suspension, Timestamp>,
    ids: BTreeSet<LetterId>,
}

impl Gathered {
    /// `rows` gathered, refused [`StoreError::ImportDuplicateRow`] at the
    /// second row of a snapshot, position or dead letter.
    fn of(rows: &[ImportRow]) -> Result<Gathered, StoreError> {
        let mut gathered = Gathered {
            pages: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            positions: BTreeMap::new(),
            letters: BTreeMap::new(),
            suspensions: BTreeMap::new(),
            ids: BTreeSet::new(),
        };
        for row in rows {
            gathered.add(row)?;
        }
        Ok(gathered)
    }

    fn add(&mut self, row: &ImportRow) -> Result<(), StoreError> {
        let twice = |stream: &Cover, kind, place: &str| {
            Err(StoreError::import_duplicate_row(
                stream.clone(),
                kind,
                place,
            ))
        };
        match row {
            ImportRow::Page { stream, page } => {
                self.pages
                    .entry(key(StreamRef::try_from(stream)?))
                    .or_default()
                    .push((**page).clone());
            }
            ImportRow::Snapshot { stream, snapshot } => {
                if self
                    .snapshots
                    .insert(key(StreamRef::try_from(stream)?), snapshot.clone())
                    .is_some()
                {
                    return twice(stream, "snapshot", "");
                }
            }
            ImportRow::Position {
                stream,
                handler,
                next,
            } => {
                let place = (key(StreamRef::try_from(stream)?), handler.clone());
                if self.positions.insert(place, *next).is_some() {
                    return twice(stream, "position", handler);
                }
            }
            ImportRow::DeadLetter(letter) => {
                let Letter {
                    id,
                    handler,
                    stream,
                    ..
                } = &**letter;
                let place = (key(StreamRef::try_from(stream)?), handler.clone());
                if !self.ids.insert(*id) {
                    return twice(stream, "dead-letter-id", &id.0.to_string());
                }
                if self.letters.insert(place, (**letter).clone()).is_some() {
                    return twice(stream, "dead-letter", handler);
                }
            }
            ImportRow::Outbox { .. } => {}
            ImportRow::Suspension(Suspended { suspension, since }) => {
                if (self.suspensions.insert(suspension.clone(), *since)).is_some() {
                    return twice(&suspension.scope(), "suspension", &suspension.component);
                }
            }
        }
        Ok(())
    }
}

/// That each snapshot is below its stream's head as imported (0 for a
/// stream with no page): [`StoreError::ImportSnapshotPastHead`] otherwise.
fn below_heads(
    snapshots: &BTreeMap<Key, Snapshot>,
    pages: &BTreeMap<Key, Vec<EventPage>>,
) -> Result<(), StoreError> {
    for (k, snapshot) in snapshots {
        let last = pages.get(k).and_then(|run| run.last());
        let head = last.map_or(0, |p| p.plain_sequence() + 1);
        let sequence = snapshot.sequence.map_or(0, |s| s.sequence);
        if sequence >= head {
            return Err(StoreError::ImportSnapshotPastHead {
                stream: Box::new(cover(k)),
                sequence,
                head,
            });
        }
    }
    Ok(())
}

/// That nothing of a stream, whose pages are `run`, is at or past its end but the
/// end: no event, nor its `snapshot`. [`StoreError::ImportPastEnd`] otherwise.
fn ends_last(k: &Key, run: &[EventPage], snapshot: Option<&Snapshot>) -> Result<(), StoreError> {
    let Some(at) = run.iter().position(is_end) else {
        return Ok(());
    };
    let end = run[at].plain_sequence();
    let after = run.get(at + 1).map(EventPage::plain_sequence);
    let covers = snapshot.and_then(|one| one.sequence).map(|at| at.sequence);
    match after.or(covers.filter(|at| *at >= end)) {
        None => Ok(()),
        Some(sequence) => Err(StoreError::ImportPastEnd {
            stream: Box::new(cover(k)),
            sequence,
            end,
        }),
    }
}

/// Whether `page` ends its stream.
fn is_end(page: &EventPage) -> bool {
    let Some(event_page::Body::MetaEvent(meta)) = &page.body else {
        return false;
    };
    matches!(meta.kind, Some(meta_event::Kind::Ended(_)))
}

/// One stream's pages, sorted, as a store keeps them (see [`plan`]).
fn check_stream(k: &Key, run: &[EventPage]) -> Result<(), StoreError> {
    let stream = || cover(k);
    let latest = run.iter().rposition(tombstone::is);
    let (from, start) = match latest {
        Some(at) => (at, run[at].plain_sequence()),
        None => (0, 0),
    };
    for (due, page) in (start..).zip(&run[from..]) {
        if page.plain_sequence() != due {
            return Err(StoreError::discontinuous(
                stream(),
                due,
                page.plain_sequence(),
            ));
        }
    }
    let mut last = None;
    for page in &run[..from] {
        let sequence = page.plain_sequence();
        if !tombstone::is(page) || last.is_some_and(|l| sequence <= l) {
            let due = last.map_or(0, |l: u64| l + 1);
            return Err(StoreError::discontinuous(stream(), due, sequence));
        }
        last = Some(sequence);
    }
    Ok(())
}

#[cfg(test)]
#[path = "import.test.rs"]
mod tests;
