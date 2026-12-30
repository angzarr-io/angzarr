//! An import's rows judged whole, before any lands ([`plan`]): the shape
//! every store keeps, checked over the set and not by row order, so every
//! store refuses the same sets and lands the same ones. A store holding
//! [`Import`](crate::Import) plans, then lands the plan at once.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use crate::time::Timestamp;
use angzarr_proto::v1::{event_page, meta_event, Cover, EventPage, Snapshot};

use crate::buffer::FactKey;
use crate::error::StoreError;
use crate::outbox::Entries;
use crate::runtime_store::{Suspended, Suspension};
use crate::store::{ImportRow, Imported, Letter, LetterId, SeenFact};
use crate::stream::{cover, key, Key, StreamRef};
use crate::tombstone;

/// One stream's pages, by sequence, as they land.
#[derive(Clone, PartialEq, Debug)]
pub struct PlannedStream {
    pub stream: Cover,
    pub pages: Vec<EventPage>,
}

/// One hearer's entries in the outbox for a run of a stream's events.
#[derive(Clone, PartialEq, Debug)]
pub struct PlannedEntries {
    pub stream: Cover,
    pub hearer: String,
    pub events: Range<u64>,
}

impl PlannedEntries {
    /// Them, as a store adds them.
    ///
    /// # Errors
    ///
    /// None of a plan's: its streams are well formed.
    pub fn of(&self) -> Result<Entries<'_>, StoreError> {
        Ok(Entries {
            stream: StreamRef::try_from(&self.stream)?,
            hearer: &self.hearer,
            events: self.events.clone(),
        })
    }
}

/// A line of an ingester's ([`crate::buffer`]): the number of its next fact, where its feed
/// stands, and the facts that wait, by number.
#[derive(Clone, PartialEq, Debug)]
pub struct PlannedFeed {
    pub stream: Cover,
    pub next: u64,
    pub place: Option<Vec<u8>>,
    pub facts: Vec<EventPage>,
}

/// What an import lands, checked: each stream's pages; each stream's
/// snapshot; each handler's position on a stream, above 0; each dead
/// letter; the outbox's entries, by stream and hearer; each line of an ingester's, with its
/// facts; what the ingesters know; each suspension, in its order; and their counts.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct ImportPlan {
    pub streams: Vec<PlannedStream>,
    pub snapshots: Vec<(Cover, Snapshot)>,
    pub positions: Vec<(Cover, String, u64)>,
    pub dead_letters: Vec<Letter>,
    pub outbox: Vec<PlannedEntries>,
    pub feeds: Vec<PlannedFeed>,
    pub seen_facts: Vec<SeenFact>,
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
/// - a stream has one snapshot, a handler one position on it, one dead letter that holds
///   it there and one of each event behind it, an id one dead letter, a hearer one entry for an event, a line of
///   an ingester's one row and one fact under each number, an ingester one row of a fact
///   that it knows, a suspension one row: a second is a bad file
///   ([`StoreError::ImportDuplicateRow`]); and a snapshot is below its
///   stream's head as imported ([`StoreError::ImportSnapshotPastHead`]);
/// - a stream's end is its last event, and no snapshot covers it
///   ([`StoreError::ImportPastEnd`]): whether a stream has ended is seen by its
///   last event;
/// - an entry in the outbox is for one of the events
///   ([`StoreError::ImportEventMissing`]);
/// - a fact that waits is of a line that has its row and numbered it
///   ([`StoreError::Discontinuous`], `expected` the number that the line gives next).
pub fn plan(rows: &[ImportRow]) -> Result<ImportPlan, StoreError> {
    let Gathered {
        mut pages,
        snapshots,
        mut positions,
        letters,
        outbox,
        feeds,
        mut facts,
        seen_facts,
        suspensions,
        ids: _,
    } = Gathered::of(rows)?;
    for (k, run) in &mut pages {
        run.sort_by_key(EventPage::plain_sequence);
        check_stream(k, run)?;
        ends_last(k, run, snapshots.get(k))?;
    }
    below_heads(&snapshots, &pages)?;
    of_events(&outbox, &pages)?;
    of_feeds(&facts, &feeds)?;
    positions.retain(|_, next| *next > 0);
    let mut streams: BTreeSet<&Key> = pages.keys().collect();
    streams.extend(snapshots.keys());
    streams.extend(positions.keys().map(|(k, _)| k));
    streams.extend(letters.keys().map(|(k, ..)| k));
    streams.extend(feeds.keys());
    let imported = Imported {
        streams: streams.len() as u64,
        pages: pages.values().map(|run| run.len() as u64).sum(),
        snapshots: snapshots.len() as u64,
        positions: positions.len() as u64,
        dead_letters: letters.len() as u64,
        outbox: outbox.len() as u64,
        feeds: feeds.len() as u64,
        facts: facts.values().map(|run| run.len() as u64).sum(),
        seen_facts: seen_facts.len() as u64,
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
        outbox: runs(outbox),
        feeds: (feeds.into_iter())
            .map(|(k, (next, place))| PlannedFeed {
                stream: cover(&k),
                next,
                place,
                facts: facts.remove(&k).unwrap_or_default().into_values().collect(),
            })
            .collect(),
        seen_facts: (seen_facts.into_iter())
            .map(|((ingester, fact), at)| SeenFact { ingester, fact, at })
            .collect(),
        suspensions: (suspensions.into_iter())
            .map(|(suspension, since)| Suspended { suspension, since })
            .collect(),
        imported,
    })
}

/// An entry in the outbox: the stream, its hearer, the event's sequence.
type Entry = (Key, String, u64);

/// Of a line, the number of its next fact, and where its feed stands.
type Feed = (u64, Option<Vec<u8>>);

/// The facts that wait, by line and number.
type Facts = BTreeMap<Key, BTreeMap<u64, EventPage>>;

/// The rows by kind and key, each key's row once.
struct Gathered {
    pages: BTreeMap<Key, Vec<EventPage>>,
    snapshots: BTreeMap<Key, Snapshot>,
    positions: BTreeMap<(Key, String), u64>,
    letters: BTreeMap<(Key, String, Option<u64>), Letter>,
    outbox: BTreeSet<Entry>,
    feeds: BTreeMap<Key, Feed>,
    facts: Facts,
    seen_facts: BTreeMap<(String, FactKey), Timestamp>,
    suspensions: BTreeMap<Suspension, Timestamp>,
    ids: BTreeSet<LetterId>,
}

impl Gathered {
    /// `rows` gathered, refused [`StoreError::ImportDuplicateRow`] at the
    /// second row of a snapshot, position, dead letter or entry in the outbox.
    fn of(rows: &[ImportRow]) -> Result<Gathered, StoreError> {
        let mut gathered = Gathered {
            pages: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            positions: BTreeMap::new(),
            letters: BTreeMap::new(),
            outbox: BTreeSet::new(),
            feeds: BTreeMap::new(),
            facts: BTreeMap::new(),
            seen_facts: BTreeMap::new(),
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
                let behind = letter.behind.then(|| letter.event.plain_sequence());
                let place = (key(StreamRef::try_from(stream)?), handler.clone(), behind);
                if !self.ids.insert(*id) {
                    return twice(stream, "dead-letter-id", &id.0.to_string());
                }
                if self.letters.insert(place, (**letter).clone()).is_some() {
                    return twice(stream, "dead-letter", handler);
                }
            }
            ImportRow::Outbox {
                stream,
                hearer,
                sequence,
            } => {
                let entry = (key(StreamRef::try_from(stream)?), hearer.clone(), *sequence);
                if !self.outbox.insert(entry) {
                    return twice(stream, "outbox", &format!("{hearer} {sequence}"));
                }
            }
            ImportRow::Feed {
                stream,
                next,
                place,
            } => {
                let k = key(StreamRef::try_from(stream)?);
                if self.feeds.insert(k, (*next, place.clone())).is_some() {
                    return twice(stream, "feed", "");
                }
            }
            ImportRow::Fact { stream, page } => {
                let on = self.facts.entry(key(StreamRef::try_from(stream)?));
                let number = page.plain_sequence();
                if on.or_default().insert(number, (**page).clone()).is_some() {
                    return twice(stream, "fact", &number.to_string());
                }
            }
            ImportRow::SeenFact(SeenFact { ingester, fact, at }) => {
                let place = (ingester.clone(), fact.clone());
                if self.seen_facts.insert(place, *at).is_some() {
                    let of = Suspension::of_aggregate(ingester, ingester).scope();
                    let place = format!("{} {}", fact.type_name, fact.id);
                    return twice(&of, "seen-fact", &place);
                }
            }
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

/// That each entry of `outbox` is for one of `pages`, each stream's in order.
fn of_events(
    outbox: &BTreeSet<Entry>,
    pages: &BTreeMap<Key, Vec<EventPage>>,
) -> Result<(), StoreError> {
    let held = |k, sequence: &u64| {
        let run = pages.get(k).map_or(&[][..], Vec::as_slice);
        (run.binary_search_by_key(sequence, EventPage::plain_sequence)).is_ok()
    };
    match outbox.iter().find(|(k, _, sequence)| !held(k, sequence)) {
        None => Ok(()),
        Some((k, hearer, sequence)) => Err(StoreError::ImportEventMissing {
            stream: Box::new(cover(k)),
            sequence: *sequence,
            hearer: hearer.clone(),
        }),
    }
}

/// That each line of `facts` is one of `feeds`, which numbered them.
fn of_feeds(facts: &Facts, feeds: &BTreeMap<Key, Feed>) -> Result<(), StoreError> {
    for (k, run) in facts {
        let next = feeds.get(k).map_or(0, |(next, _)| *next);
        if let Some((number, _)) = run.range(next..).next() {
            return Err(StoreError::discontinuous(cover(k), next, *number));
        }
    }
    Ok(())
}

/// `outbox` in runs of one hearer's events.
fn runs(outbox: BTreeSet<Entry>) -> Vec<PlannedEntries> {
    let mut runs: Vec<(Key, PlannedEntries)> = Vec::new();
    for (k, hearer, sequence) in outbox {
        match runs.last_mut() {
            Some((of, run)) if *of == k && run.hearer == hearer && run.events.end == sequence => {
                run.events.end += 1;
            }
            _ => {
                let run = PlannedEntries {
                    stream: cover(&k),
                    hearer,
                    events: sequence..sequence + 1,
                };
                runs.push((k, run));
            }
        }
    }
    runs.into_iter().map(|(_, run)| run).collect()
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
