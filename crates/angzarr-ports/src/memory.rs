//! A real backend in memory: every port and every opt-in capability, held to
//! the conformance suite (ruling 13). Not a test toy: tests, games and
//! anything else that needs no durability use it as their store. It keeps
//! nothing past the process.
//!
//! `MemoryStore` is a handle: clones share one store (so two handles are
//! two clones), and every operation is atomic under one lock, held only
//! for the operation itself (never across an `.await`).
//!
//! - **A write** is checked whole, then lands under the lock at once: its
//!   stream's pages against the expected length and its snapshot, its
//!   positions, the event it failed on and the
//!   suspension that failure is one too many for, all or none.
//! - **Push** ([`CommitNotify`]): every commit of anything, through any
//!   clone, notifies the clones' one [`CommitSignal`] once it has landed.
//! - **Read units** read one moment: the store's data is copy-on-write
//!   behind `Arc`s, so a read unit keeps the moment it began. While one
//!   holds it, a writer copies only the collections it changes, and no
//!   page: a stream's pages are shared in chunks that are never changed
//!   while shared.
//! - **No operation costs a stream's history**: a read copies the pages it
//!   answers, a head or an append's check reads the stream's length, and
//!   the dedup lookup is an index of each stream's commands.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard};

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::{event_page, Cover, EventMeta, EventPage, Snapshot};
use prost::bytes::Bytes;
use prost::Message;

use crate::admission::{self, Facts, Halt, Landing, Need};
use crate::buffer::{id_of, of_line, Buffer, Ids, LineFacts, TakeIn, TakenIn};
use crate::error::StoreError;
use crate::migrate::{plan_run, plan_undo, AppliedMigration, Backup, Migration, Migrations};
use crate::notify::{CommitNotify, CommitSignal, CommitWait, Follower, Touched};
#[cfg(feature = "delete")]
use crate::outbox::Hearer;
use crate::outbox::{self as rules, Backlog, Waiting};
use crate::runtime_store::{RuntimeStore, Suspended, Suspension};
use crate::store::{
    Begun, ChangeToken, DeadLetterStore, EventStore, Export, ExportRow, FailedEvent, Import,
    ImportRow, Imported, Letter, LetterId, ListStreams, Pending, PositionStore, Processed,
    ReadStore, ReadUnit, ReadUntilTime, SnapshotStore, Standing, Start, Started, Watch, Write,
    Written,
};
use crate::stream::{cover, key, Head, Key, PositionKey, Slice, StreamRef};
use crate::time::{SignedDuration, StoredInstant as _, Timestamp};
use crate::tombstone;
use buffer::Buffered;
use outbox::Outbox;

mod buffer;
mod outbox;

/// A position's place: the stream, then the handler.
type PositionPlace = (Key, String);

/// Whose dead letter, on which stream, and of which event if it is behind.
type LetterPlace = (Key, String, Option<u64>);

/// The place of `letter`, which is on stream `k`.
fn letter_place(k: Key, letter: &Letter) -> LetterPlace {
    let behind = letter.behind.then(|| letter.event.plain_sequence());
    (k, letter.handler.clone(), behind)
}

fn place(position: PositionKey<'_>) -> PositionPlace {
    (key(position.stream), position.handler.to_string())
}

/// The most pages a log's chunk grows to.
const CHUNK: usize = 64;

/// One stream's pages, append-only, in chunks. A chunk is shared by
/// every moment holding it (a read unit, a backup) and is never changed
/// while shared: a page lands in the last chunk only while no other moment
/// holds it, else in a new one. So keeping a moment costs a write no copy
/// of any page. No chunk is empty.
#[derive(Clone, Default)]
struct Log {
    /// Each chunk with the position of its first page, by position.
    chunks: Vec<(usize, Arc<Vec<Option<EventPage>>>)>,
    len: usize,
}

/// The log of a stream with no rows.
static EMPTY: Log = Log {
    chunks: Vec::new(),
    len: 0,
};

impl Log {
    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The index of the chunk holding position `at` (the last chunk for a
    /// position past the end); `None` while the log is empty.
    fn chunk_of(&self, at: usize) -> Option<usize> {
        self.chunks
            .partition_point(|(start, _)| *start <= at)
            .checked_sub(1)
    }

    fn get(&self, at: usize) -> Option<&EventPage> {
        let (start, pages) = &self.chunks[self.chunk_of(at)?];
        pages.get(at - start)?.as_ref()
    }

    fn last(&self) -> Option<&EventPage> {
        self.len.checked_sub(1).and_then(|at| self.get(at))
    }

    /// The pages at positions `from..to`, borrowed.
    fn range(&self, from: usize, to: usize) -> impl Iterator<Item = &EventPage> {
        let (first, skip) = match self.chunk_of(from) {
            Some(i) => (i, from - self.chunks[i].0),
            None => (0, 0),
        };
        self.chunks[first..]
            .iter()
            .flat_map(|(_, pages)| pages.iter())
            .skip(skip)
            .take(to.saturating_sub(from))
            .flatten()
    }

    fn iter(&self) -> impl Iterator<Item = &EventPage> {
        self.range(0, self.len)
    }

    fn push(&mut self, page: EventPage) {
        self.push_slot(Some(page));
    }

    /// Push a page, or a hole where a delete removed one.
    fn push_slot(&mut self, page: Option<EventPage>) {
        if let Some((_, pages)) = self.chunks.last_mut() {
            if pages.len() < CHUNK {
                if let Some(pages) = Arc::get_mut(pages) {
                    pages.push(page);
                    self.len += 1;
                    return;
                }
            }
        }
        self.chunks.push((self.len, Arc::new(vec![page])));
        self.len += 1;
    }

    #[cfg(feature = "delete")]
    /// Whether any event follows the last tombstone (or there is no
    /// tombstone and the log holds one).
    fn has_events_after_tombstone(&self) -> bool {
        let from = self.last_tombstone().map_or(0, |at| at + 1);
        self.range(from, self.len).next().is_some()
    }

    /// The position of the last tombstone, if any.
    fn last_tombstone(&self) -> Option<usize> {
        self.chunks.iter().rev().find_map(|(start, pages)| {
            let at = pages
                .iter()
                .rposition(|page| page.as_ref().is_some_and(tombstone::is))?;
            Some(start + at)
        })
    }

    #[cfg(feature = "delete")]
    /// Delete the pages after the last tombstone (from the start, with
    /// none), leaving holes: sequences never move. How many were deleted.
    fn empty_after_tombstone(&mut self) -> u64 {
        let from = self.last_tombstone().map_or(0, |at| at + 1);
        let mut removed = 0;
        for (start, pages) in &mut self.chunks {
            if *start + pages.len() <= from {
                continue;
            }
            let pages = Arc::make_mut(pages);
            for (offset, page) in pages.iter_mut().enumerate() {
                if *start + offset >= from && page.is_some() {
                    *page = None;
                    removed += 1;
                }
            }
        }
        removed
    }
}

/// The store's data. Each collection is copy-on-write behind its own
/// `Arc`, and so is each stream's log: while a read unit holds the data, a
/// write copies only the collections it changes, and of those only the
/// stream it appends to (never its pages: see [`Log`]).
#[derive(Clone, Default)]
struct Data {
    /// Each stream's log. Only a stream holding a row has one here.
    streams: Arc<BTreeMap<Key, Arc<Log>>>,
    snapshots: Arc<BTreeMap<Key, Snapshot>>,
    /// Each above 0: one never written reads as 0.
    positions: Arc<BTreeMap<PositionPlace, u64>>,
    /// The last start at each position that had one, and until when it holds; none,
    /// once the position has moved.
    starts: Arc<BTreeMap<PositionPlace, (Started, Option<Timestamp>)>>,
    /// Where a compensation may be out ([`PositionStore::note_compensation`]).
    noted: Arc<BTreeSet<PositionPlace>>,
    /// Each handler's dead letters on each stream, by the event's sequence for one
    /// that is behind it: the one that holds it there has none.
    dead_letters: Arc<BTreeMap<LetterPlace, Letter>>,
    /// Who has yet to have which event.
    outbox: Arc<Outbox>,
    /// What the ingesters have yet to send, and where their feeds stand.
    buffered: Arc<Buffered>,
    /// Each suspension in place, and since when.
    suspensions: Arc<BTreeMap<Suspension, Timestamp>>,
    /// The last dead letter id given: the next dead letter kept takes the one after,
    /// so no id is ever given twice, a removed dead letter's included.
    last_letter: u64,
    /// Commits of anything: the change token.
    commits: u64,
}

impl Data {
    fn log(&self, k: &Key) -> &Log {
        self.streams.get(k).map_or(&EMPTY, |log| log.as_ref())
    }

    /// When the event of each entry that waits for `hearer` in the outbox was recorded, if it
    /// says so.
    fn recorded<'a>(&'a self, hearer: &'a str) -> impl Iterator<Item = Option<Timestamp>> + 'a {
        self.outbox.for_one(hearer).map(|(k, sequence)| {
            let page = self.log(k).get(usize::try_from(sequence).ok()?)?;
            let recorded = page.meta.as_ref()?.recorded_at.as_ref()?;
            Some(recorded.nearest())
        })
    }

    /// What `hearer` has yet to do, `entries` saying of each that waits for it when its event
    /// was recorded.
    fn backlog(&self, hearer: &str, entries: impl Iterator<Item = Option<Timestamp>>) -> Backlog {
        let own = |one: &&Letter| one.handler == hearer;
        let (given, rest): (Vec<_>, Vec<&Letter>) =
            (self.dead_letters.values().filter(own)).partition(|one| one.again.is_some());
        let given = given.iter().map(|one| one.again);
        let entries: Vec<_> = entries.chain(given).collect();
        let first = rest.iter().min_by_key(|one| one.id);
        Backlog {
            hearer: hearer.to_string(),
            entries: entries.len() as u64,
            oldest: entries.into_iter().flatten().min(),
            dead_letters: rest.len() as u64,
            oldest_dead_letter: first.map(|one| one.failure.at),
        }
    }

    /// `write`'s marks and its failure, where its owner keeps them: a position
    /// moved takes the dead letter that held it, unless its event is the one that
    /// the owner now goes on from. Whether the failure left a dead letter, and whether it
    /// suspended the owner.
    fn land_step(&mut self, write: &Write<'_>) -> (bool, bool) {
        let place = |stream| (key(stream), write.owner.to_string());
        if let Some(failure) = &write.failure {
            let (k, handler) = place(failure.stream);
            for behind in [None, Some(failure.position)] {
                let at = (k.clone(), handler.clone(), behind);
                let given = |one: &Letter| one.again.is_some();
                if self.dead_letters.get(&at).is_some_and(given) {
                    Arc::make_mut(&mut self.dead_letters).remove(&at);
                }
            }
            if failure.behind {
                self.leave_behind(&(k, handler), failure.position);
            }
        }
        for mark in write.marks {
            let at = place(mark.stream);
            let held = (at.0.clone(), at.1.clone(), None);
            if mark.moves() && self.dead_letters.contains_key(&held) {
                Arc::make_mut(&mut self.dead_letters).remove(&held);
            }
            if mark.moves() && self.starts.contains_key(&at) {
                let last = Arc::make_mut(&mut self.starts).get_mut(&at);
                last.into_iter().for_each(|(_, until)| *until = None);
            }
            if mark.moves() && self.noted.contains(&at) {
                Arc::make_mut(&mut self.noted).remove(&at);
            }
            let positions = Arc::make_mut(&mut self.positions);
            match mark.next {
                0 => positions.remove(&at),
                next => positions.insert(at, next),
            };
        }
        let Some(failure) = write.failure else {
            return (false, false);
        };
        if !self.land_failure(place(failure.stream), failure) {
            return (false, false);
        }
        let suspended = failure.counts.is_some_and(|limit| {
            let since = failure.failure.at;
            self.suspend_at(limit, write.owner, since)
        });
        (true, suspended)
    }

    /// `start` as [`PositionStore::start`] has it.
    fn start(&mut self, start: Start<'_>) -> Begun {
        let at = place(start.key);
        if self.positions.get(&at).copied().unwrap_or_default() != start.position {
            return Begun::Elsewhere(SignedDuration::ZERO);
        }
        let (last, until) = self.starts.get(&at).copied().unwrap_or_default();
        let started = match (start.started, until) {
            (Some(started), Some(_)) if started == last => started,
            (None, until) if until.is_none_or(|until| until <= start.now) => Started(last.0 + 1),
            (_, until) => {
                let left = until.map_or(SignedDuration::ZERO, |until| {
                    until.duration_since(start.now)
                });
                return Begun::Elsewhere(left.max(SignedDuration::ZERO));
            }
        };
        let holds = SignedDuration::from_nanos(start.holds_nanos());
        let until = start.now.saturating_add(holds).unwrap_or(Timestamp::MAX);
        Arc::make_mut(&mut self.starts).insert(at, (started, Some(until)));
        Begun::Here(started)
    }

    /// [`PositionStore::note_compensation`].
    fn note(&mut self, key: PositionKey<'_>, position: u64) -> Result<(), StoreError> {
        let at = place(key);
        let stands = self.positions.get(&at).copied().unwrap_or_default();
        if stands != position {
            let moved = StoreError::position_moved;
            return Err(moved(key.handler, key.stream, position, stands));
        }
        Arc::make_mut(&mut self.noted).insert(at);
        Ok(())
    }

    /// Suspend `handler` whole, since `since`, if as many as `limit` of its
    /// dead letters count; whether it did.
    fn suspend_at(&mut self, limit: NonZeroU32, handler: &str, since: Timestamp) -> bool {
        let letters = self.dead_letters.values();
        let counting = letters.filter(|letter| letter.counts && letter.handler == handler);
        counting.count() as u64 >= u64::from(limit.get())
            && self.suspend(&Suspension::of_handler(handler), since)
    }

    /// Put `suspension` in place since `since`; false, and as it was, if it is
    /// already.
    fn suspend(&mut self, suspension: &Suspension, since: Timestamp) -> bool {
        if self.suspensions.contains_key(suspension) {
            return false;
        }
        Arc::make_mut(&mut self.suspensions).insert(suspension.clone(), since);
        true
    }

    /// Lift `suspension`; false if it is not in place. A whole handler's
    /// dead letters count no more once it is lifted.
    fn resume(&mut self, suspension: &Suspension) -> bool {
        if !self.suspensions.contains_key(suspension) {
            return false;
        }
        Arc::make_mut(&mut self.suspensions).remove(suspension);
        if suspension.is_of_handler() {
            let letters = Arc::make_mut(&mut self.dead_letters).values_mut();
            for letter in letters.filter(|letter| letter.handler == suspension.component) {
                letter.counts = false;
            }
        }
        true
    }

    /// The dead letter that holds the handler at `at`, if it is about the event at
    /// `sequence`, holds it there no more.
    fn leave_behind(&mut self, (k, handler): &PositionPlace, sequence: u64) {
        let held = (k.clone(), handler.clone(), None);
        let about = |letter: &Letter| letter.event.plain_sequence() == sequence;
        if !self.dead_letters.get(&held).is_some_and(about) {
            return;
        }
        let letters = Arc::make_mut(&mut self.dead_letters);
        if let Some(mut letter) = letters.remove(&held) {
            letter.behind = true;
            letter.counts = false;
            letters.insert(letter_place(held.0, &letter), letter);
        }
    }

    /// The dead letter of `failure` at `at`, unless one rests there: whether it is.
    fn land_failure(&mut self, at: PositionPlace, failure: FailedEvent<'_>) -> bool {
        let letters = Arc::make_mut(&mut self.dead_letters);
        let at = (at.0, at.1, failure.behind.then_some(failure.position));
        if letters.contains_key(&at) {
            return false;
        }
        self.last_letter += 1;
        let letter = Letter {
            id: LetterId(self.last_letter),
            handler: at.1.clone(),
            handler_kind: failure.handler_kind,
            stream: failure.stream.to_cover(),
            event: as_bytes(failure.event),
            behind: failure.behind,
            failure: failure.failure.clone(),
            counts: failure.counts.is_some(),
            again: None,
        };
        letters.insert(at, letter);
        true
    }

    /// Where `write`'s owner is on `stream` once `marks`, its own, are made.
    fn standing(&self, write: &Write<'_>, marks: usize, stream: StreamRef<'_>) -> u64 {
        let before = write.marks[..marks].iter();
        let moved = before.rev().find(|moved| moved.stream == stream);
        let kept = || self.positions.get(&(key(stream), write.owner.to_string()));
        moved.map_or_else(|| kept().copied().unwrap_or_default(), |moved| moved.next)
    }

    /// The fact of `write` the admission rule needs next, added to `facts`.
    fn learn(&self, write: &Write<'_>, need: Need<'_>, facts: &mut Facts) {
        match need {
            Need::Length(stream) => {
                facts.length = Some(self.log(&key(stream)).len() as u64);
            }
            Need::Position(mark) => {
                let at = self.standing(write, facts.positions.len(), mark.stream);
                facts.positions.push(at);
            }
            Need::Standing(failure) => {
                facts.standing = Some(self.standing(write, write.marks.len(), failure.stream));
            }
            Need::Deleted(failure) => {
                let latest = self.log(&key(failure.stream)).last_tombstone();
                facts.deleted = Some(latest.unwrap_or_default() as u64);
            }
        }
    }

    /// Whether `write` may land, whole ([`crate::admission`]).
    fn admitted<'a>(&self, write: &Write<'a>) -> Result<Landing<'a>, StoreError> {
        let mut facts = Facts::default();
        loop {
            let judged = admission::lands(write, &facts)
                .and_then(|landing| landing.moves(&facts).map(|()| landing));
            match judged {
                Ok(landing) => return Ok(landing),
                Err(Halt::Needs(need)) => self.learn(write, need, &mut facts),
                Err(Halt::Refused(refused)) => return Err(refused),
            }
        }
    }

    /// Refuse the failure of an event that `write`'s owner went on from before, where
    /// its dead letter is there no more ([`FailedEvent`]).
    fn again(&self, write: &Write<'_>) -> Result<(), StoreError> {
        let Some(failed) = write.failure.filter(|failed| failed.behind) else {
            return Ok(());
        };
        let on = |mark: &crate::Mark<'_>| mark.stream == failed.stream && mark.moves();
        let at = (key(failed.stream), write.owner.to_string());
        let own = (at.0, at.1, Some(failed.position));
        if write.marks.iter().any(on) || self.dead_letters.contains_key(&own) {
            return Ok(());
        }
        let stands = self.standing(write, write.marks.len(), failed.stream);
        let moved = StoreError::position_moved;
        Err(moved(write.owner, failed.stream, failed.position, stands))
    }

    /// Every row, as [`Export`] orders it: each stream holding any row,
    /// in key order, then each suspension in its order.
    fn export(&self) -> Vec<ExportRow> {
        let mut streams: BTreeSet<&Key> = self
            .streams
            .iter()
            .filter(|(_, log)| !log.is_empty())
            .map(|(k, _)| k)
            .collect();
        streams.extend(self.snapshots.keys());
        streams.extend(self.positions.keys().map(|(k, _)| k));
        streams.extend(self.dead_letters.keys().map(|(k, _, _)| k));
        streams.extend(self.buffered.keys());
        let suspensions = (self.suspensions.iter()).map(|(suspension, since)| {
            ExportRow::Suspension(Suspended {
                suspension: suspension.clone(),
                since: *since,
            })
        });
        (streams.into_iter())
            .flat_map(|k| self.export_stream(k))
            .chain(self.buffered.seen())
            .chain(suspensions)
            .collect()
    }

    /// What `write` does to the outbox, or to the buffer where its owner's entries are
    /// there, and what then waits on the stream it wrote.
    fn keep_outbox(&mut self, write: &Write<'_>) -> Vec<Waiting> {
        let step = rules::step(write);
        if write.pending == Pending::Buffer {
            let buffered = Arc::make_mut(&mut self.buffered);
            step.gone
                .iter()
                .for_each(|entries| buffered.remove(entries));
        }
        if !step.gone.is_empty() || !step.made.is_empty() {
            let outbox = Arc::make_mut(&mut self.outbox);
            let gone = step
                .gone
                .iter()
                .filter(|_| write.pending == Pending::Outbox);
            gone.for_each(|entries| outbox.remove(entries));
            step.made.iter().for_each(|entries| outbox.add(entries));
        }
        let Some(events) = write.events else {
            return Vec::new();
        };
        let k = key(events.stream);
        let waits = step.asked.iter().flat_map(|hearer| {
            let of_it = self.outbox.of(&k, hearer, 0);
            of_it.map(|sequence| ((*hearer).to_string(), sequence))
        });
        rules::pages(waits)
    }

    /// Stream `k`'s rows: its pages, its snapshot, the positions on
    /// it by handler, the dead letters on it by handler, its entries in the outbox by
    /// hearer, its feed's row and its facts.
    fn export_stream(&self, k: &Key) -> Vec<ExportRow> {
        let stream = cover(k);
        let mut rows: Vec<ExportRow> = self
            .log(k)
            .iter()
            .map(|page| ExportRow::Page {
                stream: stream.clone(),
                sequence: page.plain_sequence(),
                stored: page.encode_to_vec(),
            })
            .collect();
        rows.extend(self.snapshots.get(k).map(|snapshot| ExportRow::Snapshot {
            stream: stream.clone(),
            stored: snapshot.encode_to_vec(),
        }));
        rows.extend(self.positions.iter().filter(|((on, _), _)| on == k).map(
            |((_, handler), next)| ExportRow::Position {
                stream: stream.clone(),
                handler: handler.clone(),
                next: *next,
            },
        ));
        let on_it = (self.dead_letters.iter()).filter(|((on, ..), _)| on == k);
        let mut letters: Vec<&Letter> = on_it.map(|(_, letter)| letter).collect();
        letters.sort_by_key(|letter| (&letter.handler, letter.id));
        rows.extend(letters.into_iter().map(|letter| ExportRow::DeadLetter {
            letter: Box::new(letter.clone()),
            stored: letter.event.encode_to_vec(),
        }));
        rows.extend(
            (self.outbox.on(k)).map(|(hearer, sequence)| ExportRow::Outbox {
                stream: stream.clone(),
                hearer: hearer.clone(),
                sequence,
            }),
        );
        rows.extend(self.buffered.export(k));
        rows
    }

    /// Remove every row of stream `k` a delete removes: its events (and
    /// so its command ids), its snapshot, and the
    /// dead letters on it, never the positions on it (decision 14.68).
    ///
    /// A stream that is deleted already keeps all of it. Each collection is
    /// changed only if it holds a row of `k`, so a delete
    /// copies no collection it leaves as it was.
    #[cfg(feature = "delete")]
    fn delete(&mut self, stream: StreamRef<'_>, meta: &EventMeta, hearers: &[Hearer<'_>]) -> u64 {
        let k = &key(stream);
        let held = self.streams.get(k).filter(|log| !log.is_empty());
        if held.is_some_and(|log| !log.has_events_after_tombstone()) {
            return 0;
        }
        if self.snapshots.contains_key(k) {
            Arc::make_mut(&mut self.snapshots).remove(k);
        }
        if self.dead_letters.keys().any(|(on, ..)| on == k) {
            Arc::make_mut(&mut self.dead_letters).retain(|(on, ..), _| on != k);
        }
        // The stream is kept: its events after the last tombstone are
        // deleted and a tombstone follows them, at the next sequence.
        let Some(log) = self.streams.get(k).filter(|log| !log.is_empty()) else {
            return 0;
        };
        let head = log.len() as u64;
        let streams = Arc::make_mut(&mut self.streams);
        let log = Arc::make_mut(streams.get_mut(k).expect("held above"));
        let from = log.last_tombstone().map_or(0, |at| at as u64 + 1);
        let removed = log.empty_after_tombstone();
        let tombstone = tombstone::page(head, meta.clone());
        let outbox = Arc::make_mut(&mut self.outbox);
        outbox.remove_all(stream, &(from..head));
        for entries in &rules::of_tombstone(stream, &tombstone, hearers) {
            outbox.add(entries);
        }
        log.push(tombstone);
        removed
    }
}

/// `log`, the whole of a stream, as a slice of `from <= sequence < to`:
/// only the pages in it are copied.
fn slice(log: &Log, from: u64, to: Option<u64>) -> Slice {
    let len = log.len() as u64;
    let start = from.min(len) as usize;
    let end = to.unwrap_or(len).clamp(from.min(len), len) as usize;
    Slice {
        last_recorded_at: last_recorded_at(log),
        pages: log.range(start, end).cloned().collect(),
    }
}

/// The head of the stream whose whole `log` is.
fn head(log: &Log) -> Head {
    Head {
        next_sequence: log.len() as u64,
        last_recorded_at: last_recorded_at(log),
    }
}

fn last_recorded_at(log: &Log) -> Option<Timestamp> {
    log.last()
        .and_then(|p| p.meta.as_ref())
        .and_then(|m| m.recorded_at)
        .map(|at| at.nearest())
}

/// The input that caused `page` (decision 14.102), when it names a well-formed
/// id.
fn cause(page: &EventPage) -> Option<Uuid> {
    let causation = page.meta.as_ref()?.causation.as_ref()?;
    Uuid::try_from(causation.input_id()?).ok()
}

fn covers_of(streams: &BTreeMap<Key, Arc<Log>>, aggregate: &str) -> Vec<Cover> {
    streams
        .iter()
        .filter(|(k, log)| k.0 == aggregate && !log.is_empty())
        .map(|(k, _)| cover(k))
        .collect()
}

/// Where each command's pages are on each stream's log, by position,
/// in order: the dedup lookup's index. It covers exactly the pages of
/// [`Data::streams`] whose [`cause`] is known, and changes with them under
/// the store's lock. No read unit holds it (a unit looks up no command), so
/// it is never shared and never copied but by a backup.
type Commands = BTreeMap<Key, BTreeMap<Uuid, Vec<usize>>>;

/// `page` as a store has it: its event's bytes, and no object beside them, so
/// that what is read back is decoded here as from any other store.
fn as_bytes(page: &EventPage) -> EventPage {
    let mut page = page.clone();
    if let Some(event_page::Body::Event(event)) = &mut page.body {
        event.value = Bytes::from(std::mem::take(&mut event.value)).into();
    }
    page
}

/// What the store's lock guards: the data, and the index of its commands.
#[derive(Clone, Default)]
struct State {
    data: Arc<Data>,
    commands: Commands,
    /// The streams the commit under way hands to the store's followers, each
    /// with the events it wrote: taken as it ends
    /// ([`MemoryStore::committed`]).
    touched: Vec<Touched>,
}

impl State {
    /// Land `pages` on `k`'s log, and index their commands.
    fn land(&mut self, k: Key, pages: &[EventPage]) {
        self.touched.push(Touched::wrote(cover(&k), pages));
        let data = Arc::make_mut(&mut self.data);
        let log = Arc::make_mut(
            Arc::make_mut(&mut data.streams)
                .entry(k.clone())
                .or_default(),
        );
        let by_id = self.commands.entry(k).or_default();
        for page in pages {
            if let Some(id) = cause(page) {
                by_id.entry(id).or_default().push(log.len());
            }
            log.push(as_bytes(page));
        }
    }

    /// Land an import's stream `k`: each page at its sequence and a hole
    /// where a delete left one; its commands indexed; one touch.
    fn land_imported(&mut self, k: Key, pages: &[EventPage]) {
        self.touched.push(Touched::wrote(cover(&k), pages));
        let data = Arc::make_mut(&mut self.data);
        let log = Arc::make_mut(
            Arc::make_mut(&mut data.streams)
                .entry(k.clone())
                .or_default(),
        );
        let by_id = self.commands.entry(k).or_default();
        for page in pages {
            while (log.len() as u64) < page.plain_sequence() {
                log.push_slot(None);
            }
            if let Some(id) = cause(page) {
                by_id.entry(id).or_default().push(log.len());
            }
            log.push(as_bytes(page));
        }
    }

    /// Whether the store holds any row an import refuses to land over.
    fn holds_any_row(&self) -> bool {
        let data = &self.data;
        data.streams.values().any(|log| !log.is_empty())
            || !data.snapshots.is_empty()
            || !data.positions.is_empty()
            || !data.dead_letters.is_empty()
            || !data.buffered.is_empty()
            || !data.suspensions.is_empty()
    }

    /// Delete stream `k` (see `Data::delete`), its commands with it.
    #[cfg(feature = "delete")]
    fn delete(&mut self, stream: StreamRef<'_>, meta: &EventMeta, hearers: &[Hearer<'_>]) -> u64 {
        let k = &key(stream);
        let removed = Arc::make_mut(&mut self.data).delete(stream, meta, hearers);
        // What is left of the stream is its tombstones.
        let mut by_id: BTreeMap<Uuid, Vec<usize>> = BTreeMap::new();
        for page in self.data.log(k).iter() {
            if let Some(id) = cause(page) {
                by_id
                    .entry(id)
                    .or_default()
                    .push(page.plain_sequence() as usize);
            }
        }
        self.commands.insert(k.clone(), by_id);
        // A delete that removed no event lands nothing a follower reads.
        if removed > 0 {
            let tombstone = self.data.log(k).last().cloned();
            self.touched
                .push(Touched::wrote(cover(k), tombstone.as_slice()));
        }
        removed
    }

    /// The pages of `k` caused by `id`, in order.
    fn find_command(&self, k: &Key, id: Uuid) -> Vec<EventPage> {
        let log = self.data.log(k);
        let at = self.commands.get(k).and_then(|by_id| by_id.get(&id));
        at.into_iter()
            .flatten()
            .filter_map(|at| log.get(*at).cloned())
            .collect()
    }
}

/// The in-memory store. See the module.
#[derive(Clone, Default)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
    /// Notified after each commit: clones share it, as they share the data.
    signal: CommitSignal,
}

impl MemoryStore {
    /// A new, empty store.
    pub fn new() -> MemoryStore {
        MemoryStore::default()
    }

    /// The commit `state` holds ends: counted, and the streams it touched
    /// handed to the followers with their events, once the lock is let go.
    /// Every commit ends here.
    fn committed(&self, mut state: MutexGuard<'_, State>) {
        Arc::make_mut(&mut state.data).commits += 1;
        let touched = std::mem::take(&mut state.touched);
        drop(state);
        self.signal.wrote(&touched);
    }

    /// The store's state, for one operation: every read is made under the
    /// lock, so no read holds the data past it and makes a writer copy it.
    fn lock(&self) -> MutexGuard<'_, State> {
        // A panic under the lock leaves no half-written data (every write
        // is checked before it changes anything), so a poisoned lock is
        // still sound.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The data now, held past the lock: a moment (a read unit's, a
    /// backup's, an export's).
    fn data(&self) -> Arc<Data> {
        Arc::clone(&self.lock().data)
    }
}

/// What a [`MemoryStore`] is named in the runtime's readiness
/// ([`EventStore::name`]).
pub const MEMORY_STORE: &str = "memory";

impl EventStore for MemoryStore {
    /// [`MEMORY_STORE`]: it has no file to be found by.
    fn name(&self) -> &str {
        MEMORY_STORE
    }

    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let mut state = self.lock();
        // Judge it all first: a refusal lands nothing.
        let next_sequence = state.data.admitted(&write)?.next_sequence();
        state.data.again(&write)?;
        let landing = write.events.filter(|events| !events.pages.is_empty());
        let snapshot = (write.events).and_then(|e| Some((key(e.stream), e.snapshot?.clone())));
        if landing.is_none()
            && snapshot.is_none()
            && write.marks.is_empty()
            && write.failure.is_none()
            && write.taken.is_empty()
        {
            return Ok(Written {
                next_sequence,
                ..Written::default()
            });
        }
        if let Some(events) = landing {
            state.land(key(events.stream), events.pages);
        }
        let data = Arc::make_mut(&mut state.data);
        if let Some((k, snapshot)) = snapshot {
            Arc::make_mut(&mut data.snapshots).insert(k, snapshot);
        }
        let (dead_letter, suspended) = data.land_step(&write);
        let waiting = data.keep_outbox(&write);
        Touched::within(&mut state.touched, write.trace);
        self.committed(state);
        Ok(Written {
            next_sequence,
            dead_letter,
            suspended,
            waiting,
        })
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        Ok(slice(self.lock().data.log(&key(stream)), from, to))
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        Ok(head(self.lock().data.log(&key(stream))))
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        Ok(self.lock().find_command(&key(stream), command_id))
    }

    /// Landed: a store in memory has no medium to refuse a write.
    async fn probe(&self) -> Result<(), StoreError> {
        Ok(())
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        Ok(covers_of(&self.lock().data.streams, aggregate))
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let state = self.lock();
        let open = state.data.outbox.open(hearer, after.map(key));
        Ok(open.take(limit).collect())
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        let state = self.lock();
        let waits = state.data.outbox.of(&key(stream), hearer, from);
        Ok(waits.take(limit).collect())
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<Backlog>, StoreError> {
        let state = self.lock();
        Ok(hearers
            .iter()
            .map(|hearer| state.data.backlog(hearer, state.data.recorded(hearer)))
            .collect())
    }
}

impl Buffer for MemoryStore {
    async fn take_in(&self, taking: TakeIn<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        let mut state = self.lock();
        let data = Arc::make_mut(&mut state.data);
        let taken = Arc::make_mut(&mut data.buffered).take_in(taking, ids);
        if matches!(taken, TakenIn::Saved { .. }) {
            self.committed(state);
        }
        Ok(taken)
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self.lock().data.buffered.place(&key(line)))
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<LineFacts, StoreError> {
        let state = self.lock();
        let (data, k) = (&state.data, key(line));
        let letters = data.dead_letters.iter();
        let own = letters.filter(|((on, handler, _), _)| *on == k && handler == line.aggregate);
        let refused = own.map(|(_, letter)| &letter.event);
        let facts = data.buffered.of(&k, from).chain(refused);
        Ok(of_line(
            facts.cloned().collect(),
            (from, to),
            data.buffered.next(&k),
        ))
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let state = self.lock();
        let open = state.data.buffered.open(ingester, after.map(key));
        Ok(open.take(limit).collect())
    }

    async fn buffer_backlog(&self, ingesters: &[&str]) -> Result<Vec<Backlog>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        let of = |ingester: &&str| data.backlog(ingester, data.buffered.taken_in(ingester));
        Ok(ingesters.iter().map(of).collect())
    }
}

impl crate::Store for MemoryStore {
    fn runtime_store(&self) -> &impl crate::RuntimeStore {
        self
    }
}

impl RuntimeStore for MemoryStore {
    async fn suspend(&self, suspended: &Suspended) -> Result<(), StoreError> {
        let mut state = self.lock();
        if Arc::make_mut(&mut state.data).suspend(&suspended.suspension, suspended.since) {
            self.committed(state);
        }
        Ok(())
    }

    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        let mut state = self.lock();
        if !Arc::make_mut(&mut state.data).resume(suspension) {
            return Err(suspension.not_found());
        }
        self.committed(state);
        Ok(())
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspended>, StoreError> {
        let state = self.lock();
        let of = |(held, _): &(&Suspension, &Timestamp)| held.component == component;
        let of = state.data.suspensions.iter().filter(of);
        Ok(of
            .map(|(suspension, since)| Suspended {
                suspension: suspension.clone(),
                since: *since,
            })
            .collect())
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        let state = self.lock();
        let mut held = state.data.suspensions.keys();
        Ok(held.any(|suspension| suspension.covers(component, stream)))
    }
}

impl SnapshotStore for MemoryStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        Ok(self.lock().data.snapshots.get(&key(stream)).cloned())
    }
}

impl PositionStore for MemoryStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        let state = self.lock();
        Ok(state
            .data
            .positions
            .get(&place(key))
            .copied()
            .unwrap_or_default())
    }

    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        let mut state = self.lock();
        let started = Arc::make_mut(&mut state.data).start(start);
        if started.here().is_some() {
            self.committed(state);
        }
        Ok(started)
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        let mut state = self.lock();
        Arc::make_mut(&mut state.data).note(key, position)?;
        self.committed(state);
        Ok(())
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        let (state, place) = (self.lock(), place(key));
        Ok(Standing {
            position: state.data.positions.get(&place).copied().unwrap_or(0),
            compensates: state.data.noted.contains(&place),
        })
    }
}

#[cfg(feature = "delete")]
impl crate::Delete for MemoryStore {
    /// Under the store's lock, so the head checked is the head deleted
    /// (14.43).
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[crate::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let mut state = self.lock();
        let head = state.data.log(&key(stream)).len() as u64;
        if head != expected {
            return Err(StoreError::conflict(stream, expected, head));
        }
        let deleted = state.delete(stream, meta, hearers);
        Touched::within(&mut state.touched, crate::trace::taken().as_ref());
        self.committed(state);
        Ok(deleted)
    }
}

/// Without the `delete` feature delete is not enabled: the port refuses
/// ([`StoreError::DeleteNotEnabled`]) and touches nothing, and the code that
/// removes history is not compiled in.
#[cfg(not(feature = "delete"))]
impl crate::Delete for MemoryStore {
    async fn delete(
        &self,
        _stream: StreamRef<'_>,
        _expected: u64,
        _meta: &EventMeta,
        _hearers: &[crate::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        Err(StoreError::DeleteNotEnabled)
    }
}

/// A read-only unit on a [`MemoryStore`]: the store's data as it stood at
/// begin, held, so nothing written after is seen through it.
pub struct MemoryRead {
    data: Arc<Data>,
}

impl ReadStore for MemoryStore {
    type Reads<'s> = MemoryRead;

    async fn begin_read(&self) -> Result<MemoryRead, StoreError> {
        Ok(MemoryRead { data: self.data() })
    }
}

impl ReadUnit for MemoryRead {
    async fn covers(&mut self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        Ok(covers_of(&self.data.streams, aggregate))
    }

    async fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        Ok(slice(self.data.log(&key(stream)), from, to))
    }

    async fn head(&mut self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        Ok(head(self.data.log(&key(stream))))
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        Ok(self.data.snapshots.get(&key(stream)).cloned())
    }
}

impl CommitNotify for MemoryStore {
    /// Every commit of anything through any clone, as the change token
    /// counts them.
    fn next_commit(&self) -> CommitWait {
        self.signal.wait()
    }

    fn follow(&self) -> Follower {
        self.signal.follow()
    }
}

impl Watch for MemoryStore {
    /// How many commits of anything: equal between two reads only if
    /// nothing was committed between.
    async fn change_token(&self) -> Result<ChangeToken, StoreError> {
        Ok(ChangeToken::new([self.lock().data.commits, 0]))
    }
}

/// Where a [`MemoryStore`] is backed up: a slot holding at most one copy.
/// Clones share the slot.
#[derive(Clone, Default)]
pub struct BackupSlot {
    copy: Arc<Mutex<Option<MemoryStore>>>,
}

impl BackupSlot {
    /// An empty slot.
    pub fn new() -> BackupSlot {
        BackupSlot::default()
    }

    /// A slot already holding `store`.
    pub fn holding(store: MemoryStore) -> BackupSlot {
        BackupSlot {
            copy: Arc::new(Mutex::new(Some(store))),
        }
    }

    /// The store the slot holds, if any: a handle on it.
    pub fn store(&self) -> Option<MemoryStore> {
        self.copy
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

/// A store in memory has no schema: its set and its ledger are empty, and
/// a run applies nothing.
impl Migrations for MemoryStore {
    fn migrations(&self) -> Vec<Migration> {
        Vec::new()
    }

    async fn applied(&self) -> Result<Vec<AppliedMigration>, StoreError> {
        Ok(Vec::new())
    }

    async fn run_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        plan_run(&[], &[], target).map(|_| Vec::new())
    }

    async fn undo_to(&self, target: u64) -> Result<Vec<AppliedMigration>, StoreError> {
        plan_undo(&[], &[], target).map(|_| Vec::new())
    }
}

/// A backup is a copy of the data as it stands, in a slot of its own,
/// sharing nothing with the store after.
impl Backup for MemoryStore {
    type Target = BackupSlot;

    async fn backup(&self, target: &BackupSlot) -> Result<(), StoreError> {
        let mut slot = target
            .copy
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_some() {
            return Err(StoreError::BackupExists {
                target: "memory".to_string(),
            });
        }
        // The data is copy-on-write: the copy shares it until either side
        // writes, and then neither sees the other's write. The index of
        // commands is never shared: the copy gets its own.
        let copy = self.lock().clone();
        // A store of its own: its commits are not this one's to push.
        *slot = Some(MemoryStore {
            state: Arc::new(Mutex::new(copy)),
            signal: CommitSignal::new(),
        });
        Ok(())
    }
}

impl ReadUntilTime for MemoryStore {
    async fn read_until_time(
        &self,
        stream: StreamRef<'_>,
        until: Timestamp,
    ) -> Result<Slice, StoreError> {
        let state = self.lock();
        let log = state.data.log(&key(stream));
        let by = |p: &EventPage| {
            p.meta
                .as_ref()
                .and_then(|m| m.recorded_at)
                .is_some_and(|at| at.nearest() <= until)
        };
        Ok(Slice {
            last_recorded_at: last_recorded_at(log),
            pages: log.iter().take_while(|p| by(p)).cloned().collect(),
        })
    }
}

impl ListStreams for MemoryStore {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        Ok(data
            .streams
            .iter()
            .filter(|(k, _)| aggregate.is_none_or(|d| k.0 == d))
            .filter(|(_, log)| log.last().is_some_and(|last| !tombstone::is(last)))
            .map(|(k, log)| (cover(k), log.len() as u64))
            .collect())
    }
}

impl Processed for MemoryStore {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        Ok(self
            .lock()
            .data
            .positions
            .iter()
            .filter(|((_, of), _)| of == handler)
            .map(|((k, _), next)| (cover(k), *next))
            .collect())
    }
}

impl MemoryStore {
    /// The dead letters that rest, or those `given` again, as [`DeadLetterStore`] has them.
    fn letters_of(
        &self,
        given: bool,
        (handler, stream): (Option<&str>, Option<StreamRef<'_>>),
        (after, limit): (Option<LetterId>, usize),
    ) -> Vec<Letter> {
        let on = stream.map(key);
        let state = self.lock();
        let mut kept: Vec<&Letter> = (state.data.dead_letters.iter())
            .filter(|((k, ..), _)| on.as_ref().is_none_or(|on| on == k))
            .map(|(_, letter)| letter)
            .filter(|letter| handler.is_none_or(|handler| letter.handler == handler))
            .filter(|letter| after.is_none_or(|after| letter.id > after))
            .filter(|letter| letter.again.is_some() == given)
            .collect();
        kept.sort_by_key(|letter| letter.id);
        kept.into_iter().take(limit).cloned().collect()
    }
}

impl DeadLetterStore for MemoryStore {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        Ok(self.letters_of(false, (handler, stream), (after, limit)))
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        Ok(self.letters_of(true, (handler, stream), (after, limit)))
    }

    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        let mut state = self.lock();
        let rests = |letter: &Letter| letter.id == id && letter.again.is_none();
        if !state.data.dead_letters.values().any(rests) {
            return Ok(false);
        }
        let letters = Arc::make_mut(&mut Arc::make_mut(&mut state.data).dead_letters);
        for letter in letters.values_mut().filter(|letter| rests(letter)) {
            (letter.again, letter.counts) = (Some(at.max(Timestamp::UNIX_EPOCH)), false);
        }
        self.committed(state);
        Ok(true)
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        let mut state = self.lock();
        let mut letters = state.data.dead_letters.iter();
        let found = letters.find(|(_, letter)| letter.id == id);
        let found = found.map(|(at, letter)| (at.clone(), id_of(&letter.event)));
        let Some((at, known)) = found else {
            return Ok(false);
        };
        let data = Arc::make_mut(&mut state.data);
        if let Some(known) = known.filter(|_| forgets) {
            Arc::make_mut(&mut data.buffered).forget(&at.1, known);
        }
        Arc::make_mut(&mut data.dead_letters).remove(&at);
        self.committed(state);
        Ok(true)
    }
}

impl Import for MemoryStore {
    /// The rows judged whole ([`crate::import::plan`]), then landed under
    /// the store's lock at once: one commit.
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let plan = crate::import::plan(rows)?;
        let mut state = self.lock();
        if state.holds_any_row() {
            return Err(StoreError::ImportTargetNotEmpty);
        }
        if plan.is_empty() {
            return Ok(plan.imported);
        }
        for planned in &plan.streams {
            let k = key(StreamRef::try_from(&planned.stream)?);
            state.land_imported(k, &planned.pages);
        }
        let data = Arc::make_mut(&mut state.data);
        let snapshots = Arc::make_mut(&mut data.snapshots);
        for (stream, snapshot) in &plan.snapshots {
            snapshots.insert(key(StreamRef::try_from(stream)?), snapshot.clone());
        }
        let positions = Arc::make_mut(&mut data.positions);
        for (stream, handler, next) in &plan.positions {
            let at = (key(StreamRef::try_from(stream)?), handler.clone());
            positions.insert(at, *next);
        }
        let letters = Arc::make_mut(&mut data.dead_letters);
        for letter in &plan.dead_letters {
            let stream = StreamRef::try_from(&letter.stream)?;
            letters.insert(letter_place(key(stream), letter), letter.clone());
        }
        let outbox = Arc::make_mut(&mut data.outbox);
        for entries in &plan.outbox {
            outbox.add(&entries.of()?);
        }
        let buffered = Arc::make_mut(&mut data.buffered);
        for feed in &plan.feeds {
            let k = key(StreamRef::try_from(&feed.stream)?);
            buffered.put_feed(k.clone(), feed.next, feed.place.clone());
            if !feed.facts.is_empty() {
                buffered.put_facts(k, &feed.facts);
            }
        }
        for seen in &plan.seen_facts {
            buffered.put_seen(seen);
        }
        for suspended in &plan.suspensions {
            data.suspend(&suspended.suspension, suspended.since);
        }
        let imported = (plan.dead_letters.iter()).map(|letter| letter.id.0).max();
        data.last_letter = imported.unwrap_or_default();
        self.committed(state);
        Ok(plan.imported)
    }
}

impl Export for MemoryStore {
    fn backend(&self) -> &str {
        env!("CARGO_PKG_NAME")
    }

    /// The data as it stands under the lock: one moment.
    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        Ok(self.data().export())
    }
}

// The tests use the conformance suite's fixtures.
#[cfg(all(test, feature = "contract"))]
#[path = "memory.test.rs"]
mod tests;
