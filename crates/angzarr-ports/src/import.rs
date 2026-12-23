//! An import's rows judged whole, before any lands ([`plan`]): the shape
//! every store keeps, checked over the set and not by row order, so every
//! store refuses the same sets and lands the same ones. A store holding
//! [`Import`](crate::Import) plans, then lands the plan at once.

use std::collections::{BTreeMap, BTreeSet};

use angzarr_proto::v1::{Cover, EventPage, Snapshot};

use crate::error::StoreError;
use crate::runtime_store::Suspension;
use crate::store::{
    is_ended, is_fork, parent_of, DeadLetterAt, ImportRow, Imported, KeptLetter, LetterId,
    Position, NO_ORIGIN,
};
use crate::stream::{cover, key, Key, StreamRef};
use crate::tombstone;

/// One stream's pages, by sequence, as they land.
#[derive(Clone, PartialEq, Debug)]
pub struct PlannedStream {
    pub stream: Cover,
    pub pages: Vec<EventPage>,
}

/// What an import lands, checked: each stream's pages, every parent
/// edition's stream before the streams forked from it; each stream's
/// snapshot; each handler's position on a stream, above 0 or waiting; each reactor's
/// state on a stream; each dead letter; each suspension, in its order; and their counts.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct ImportPlan {
    pub streams: Vec<PlannedStream>,
    pub snapshots: Vec<(Cover, Snapshot)>,
    pub positions: Vec<(Cover, String, Position)>,
    pub reactor_states: Vec<(Cover, String, Snapshot)>,
    pub dead_letters: Vec<KeptLetter>,
    pub suspensions: Vec<Suspension>,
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
/// Each stream is as stores keep it (decisions 14.32, 14.86, 14.129,
/// 14.142 and the purge's 14.68, amended), whatever order its rows come in:
/// - pages run on by one from the stream's start (main's 0, an edition
///   stream's fork) or from its latest tombstone; below that tombstone a
///   purge leaves only earlier tombstones, the fork and an edition's end,
///   at rising sequences ([`StoreError::Discontinuous`] otherwise);
/// - main holds no fork ([`StoreError::EditionNameRequired`]); an edition
///   stream's first page is its fork ([`StoreError::EditionNotForked`]),
///   its only one ([`StoreError::EditionAlreadyForked`]), at or below its
///   parent's head as imported ([`StoreError::Conflict`]), the parent an
///   edition that holds the stream (`EditionNotForked`, naming it) or main;
///   nothing but a tombstone follows its end ([`StoreError::EditionEnded`]);
/// - a position or a reactor's state on a stream of an edition no imported
///   stream is forked in is refused [`StoreError::EditionNotFound`];
/// - every cover is a stream ([`StoreError::MalformedStream`]);
/// - a stream has one snapshot, a handler one position on it, a reactor
///   one state, a dead letter's key one letter, a letter's id one letter, a suspension one
///   row: a second is a bad file
///   ([`StoreError::ImportDuplicateRow`]); and a snapshot is below its
///   stream's head as imported ([`StoreError::ImportSnapshotPastHead`]).
pub fn plan(rows: &[ImportRow]) -> Result<ImportPlan, StoreError> {
    let Gathered {
        mut pages,
        snapshots,
        mut positions,
        reactor_states,
        letters,
        suspensions,
        ids: _,
    } = Gathered::of(rows)?;
    for (k, run) in &mut pages {
        run.sort_by_key(EventPage::plain_sequence);
        check_stream(k, run)?;
    }
    let order = parents_first(&pages)?;
    below_heads(&snapshots, &pages)?;
    positions.retain(|_, position| position.says_anything());
    for (k, _) in positions.keys().chain(reactor_states.keys()) {
        if let Some(name) = &k.1 {
            if !pages.keys().any(|p| p.1.as_ref() == Some(name)) {
                return Err(StoreError::EditionNotFound { name: name.clone() });
            }
        }
    }
    let mut streams: BTreeSet<&Key> = pages.keys().collect();
    streams.extend(snapshots.keys());
    streams.extend(positions.keys().map(|(k, _)| k));
    streams.extend(reactor_states.keys().map(|(k, _)| k));
    // The no-origin place is no stream (`NO_ORIGIN`).
    let nowhere = key(NO_ORIGIN);
    streams.extend(letters.keys().map(|(k, ..)| k).filter(|k| **k != nowhere));
    let imported = Imported {
        streams: streams.len() as u64,
        pages: pages.values().map(|run| run.len() as u64).sum(),
        snapshots: snapshots.len() as u64,
        positions: positions.len() as u64,
        reactor_states: reactor_states.len() as u64,
        dead_letters: letters.len() as u64,
        suspensions: suspensions.len() as u64,
    };
    Ok(ImportPlan {
        streams: (order.into_iter())
            .map(|k| PlannedStream {
                stream: cover(&k),
                pages: pages[&k].clone(),
            })
            .collect(),
        snapshots: (snapshots.into_iter())
            .map(|(k, s)| (cover(&k), s))
            .collect(),
        positions: (positions.into_iter())
            .map(|((k, handler), position)| (cover(&k), handler, position))
            .collect(),
        reactor_states: (reactor_states.into_iter())
            .map(|((k, reactor), state)| (cover(&k), reactor, state))
            .collect(),
        dead_letters: letters.into_values().collect(),
        suspensions: suspensions.into_iter().collect(),
        imported,
    })
}

/// A dead letter's place on its stream: where, then which component.
type LetterPlace = (Key, DeadLetterAt, String);

/// The rows by kind and key, each key's row once.
struct Gathered {
    pages: BTreeMap<Key, Vec<EventPage>>,
    snapshots: BTreeMap<Key, Snapshot>,
    positions: BTreeMap<(Key, String), Position>,
    reactor_states: BTreeMap<(Key, String), Snapshot>,
    letters: BTreeMap<LetterPlace, KeptLetter>,
    suspensions: BTreeSet<Suspension>,
    ids: BTreeSet<LetterId>,
}

impl Gathered {
    /// `rows` gathered, refused [`StoreError::ImportDuplicateRow`] at the
    /// second row of a snapshot, position, reactor's state or letter key.
    fn of(rows: &[ImportRow]) -> Result<Gathered, StoreError> {
        let mut gathered = Gathered {
            pages: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            positions: BTreeMap::new(),
            reactor_states: BTreeMap::new(),
            letters: BTreeMap::new(),
            suspensions: BTreeSet::new(),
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
                position,
            } => {
                let place = (key(StreamRef::try_from(stream)?), handler.clone());
                if self.positions.insert(place, position.clone()).is_some() {
                    return twice(stream, "position", handler);
                }
            }
            ImportRow::ReactorState {
                stream,
                reactor,
                state,
            } => {
                let place = (key(StreamRef::try_from(stream)?), reactor.clone());
                if self.reactor_states.insert(place, state.clone()).is_some() {
                    return twice(stream, "reactor-state", reactor);
                }
            }
            ImportRow::DeadLetter(kept) => {
                let letter = &kept.letter;
                let k = letter.key()?;
                if !self.ids.insert(kept.id) {
                    return twice(&letter.stream, "dead-letter-id", &kept.id.0.to_string());
                }
                let place = (key(k.stream), k.at, k.component.to_string());
                if self.letters.insert(place, (**kept).clone()).is_some() {
                    let at = match k.at {
                        DeadLetterAt::Sequence(n) => n.to_string(),
                        DeadLetterAt::Command(id) => id.to_string(),
                    };
                    return twice(
                        &letter.stream,
                        "dead-letter",
                        &format!("{at}:{}", k.component),
                    );
                }
            }
            ImportRow::Suspension(suspension) => {
                if !self.suspensions.insert(suspension.clone()) {
                    let scope = Cover {
                        aggregate: suspension.aggregate.clone(),
                        root: suspension.root.map(Into::into),
                        edition: None,
                    };
                    let component = suspension.component.as_deref().unwrap_or_default();
                    return twice(&scope, "suspension", component);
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

/// One stream's pages, sorted, as a store keeps them (see [`plan`]), its
/// fork's bound against its parent aside.
fn check_stream(k: &Key, run: &[EventPage]) -> Result<(), StoreError> {
    let stream = || cover(k);
    let edition = k.1.is_some();
    if !edition && run.iter().any(is_fork) {
        return Err(StoreError::EditionNameRequired);
    }
    if edition {
        if !run.first().is_some_and(is_fork) {
            return Err(StoreError::edition_not_forked(stream()));
        }
        if run.iter().skip(1).any(is_fork) {
            return Err(StoreError::edition_already_forked(stream()));
        }
        if let Some(end) = run.iter().position(is_ended) {
            if run[end + 1..].iter().any(|p| !tombstone::is(p)) {
                return Err(StoreError::edition_ended(stream()));
            }
        }
    }
    let latest = run.iter().rposition(tombstone::is);
    let (from, start) = match latest {
        Some(at) => (at, run[at].plain_sequence()),
        None if edition => (0, run[0].plain_sequence()),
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
        let kept = tombstone::is(page) || is_fork(page) || is_ended(page);
        let sequence = page.plain_sequence();
        if !kept || last.is_some_and(|l| sequence <= l) {
            let due = last.map_or(0, |l: u64| l + 1);
            return Err(StoreError::discontinuous(stream(), due, sequence));
        }
        last = Some(sequence);
    }
    Ok(())
}

/// The streams with pages, each edition stream after the stream it was
/// forked from, its fork checked against that parent's head as imported.
fn parents_first(pages: &BTreeMap<Key, Vec<EventPage>>) -> Result<Vec<Key>, StoreError> {
    let mut order = Vec::with_capacity(pages.len());
    let mut placed: BTreeSet<Key> = BTreeSet::new();
    for k in pages.keys() {
        place(k, pages, &mut placed, &mut order, &mut BTreeSet::new())?;
    }
    Ok(order)
}

/// Place `k` after its ancestors. `visiting` holds the forks being placed,
/// so a cycle of parents is refused, not followed.
fn place(
    k: &Key,
    pages: &BTreeMap<Key, Vec<EventPage>>,
    placed: &mut BTreeSet<Key>,
    order: &mut Vec<Key>,
    visiting: &mut BTreeSet<Key>,
) -> Result<(), StoreError> {
    if placed.contains(k) {
        return Ok(());
    }
    if k.1.is_some() {
        let fork = &pages[k][0];
        let parent: Key = (k.0.clone(), parent_of(fork).map(str::to_string), k.2);
        let held = pages.contains_key(&parent);
        if parent.1.is_some() && (!held || !visiting.insert(k.clone())) {
            return Err(StoreError::edition_not_forked(cover(&parent)));
        }
        if held {
            place(&parent, pages, placed, order, visiting)?;
        }
        let head = pages
            .get(&parent)
            .and_then(|run| run.last())
            .map_or(0, |last| last.plain_sequence() + 1);
        if fork.plain_sequence() > head {
            return Err(StoreError::conflict(cover(k), fork.plain_sequence(), head));
        }
    }
    placed.insert(k.clone());
    order.push(k.clone());
    Ok(())
}

#[cfg(test)]
#[path = "import.test.rs"]
mod tests;
