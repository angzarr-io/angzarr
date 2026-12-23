//! A real backend in memory: every port and every opt-in capability but
//! the runtime's operational state ([`crate::RuntimeStore`], which it
//! neither keeps nor offers, and refuses to import), held to the
//! conformance suite (ruling 13). Not a test toy: tests, games and
//! anything else that needs no durability use it as their store. It keeps
//! nothing past the process.
//!
//! `MemoryStore` is a handle: clones share one store (so two handles are
//! two clones), and every operation is atomic under one lock, held only
//! for the operation itself (never across an `.await`).
//!
//! - **A write** is checked whole, then lands under the lock at once: its
//!   stream's pages against the expected length and its snapshot, its
//!   positions, its reactor's state, its outbox entries and its dead
//!   letters, all or none.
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
//! - **Editions** are per-stream forks (14.32), and this is their
//!   reference backend: for what-if and AI experimentation, in games and
//!   elsewhere, create a stream in an edition, run steps there, read both
//!   timelines side by side, end the edition, and main is unchanged byte
//!   for byte. An edition stream keeps only its own rows (its fork
//!   and after); a read lays them over its parent's timeline below its
//!   fork sequence, the parent main or an edition read the same way
//!   (decision 14.142).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{
    Cover, EditionSummary, EventBook, EventMeta, EventPage, EventRef, Sequence, Snapshot,
};
use prost::Message;
use prost_types::Timestamp;

use crate::changes::{ChangeCursor, Changed, Changes, FeedCursors, StreamChange};
use crate::error::StoreError;
use crate::migrate::{plan_run, plan_undo, AppliedMigration, Backup, Migration, Migrations};
use crate::notify::{CommitNotify, CommitSignal, CommitWait, Follower, Touched};
use crate::store::{
    edition_ended, is_ended, is_fork, parent_of, Append, ChangeToken, DeadLetter, DeadLetterAt,
    DeadLetterKey, DeadLetterStore, Editions, EventStore, Export, ExportRow, FeedParkMark, Import,
    ImportRow, Imported, KeptLetter, LetterId, ListStreams, Mark, Outbox, OutboxEntry, ParkMark,
    Position, PositionStore, Processed, ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime,
    Replay, ReplayOutcome, SnapshotStore, Waiting, Watch, Write, Written,
};
use crate::stream::{cover, key, Key, PositionKey, Slice, StreamRef};
#[cfg(feature = "purge")]
use crate::tombstone;

fn main_key(k: &Key) -> Key {
    (k.0.clone(), None, k.2)
}

/// A dead letter's place: its stream, where on it, its component.
type LetterPlace = (Key, DeadLetterAt, String);

fn letter_place(letter: DeadLetterKey<'_>) -> LetterPlace {
    (key(letter.stream), letter.at, letter.component.to_string())
}

/// Whether a write of `owner`'s removing `ids` removes `kept`: one of the
/// ids, and `owner`'s letter.
fn removed_by(kept: &KeptLetter, owner: &str, ids: &[LetterId]) -> bool {
    ids.contains(&kept.id) && kept.letter.letter.source_component == owner
}

/// A position's place: the stream, then the handler.
type PositionPlace = (Key, String);

fn place(position: PositionKey<'_>) -> PositionPlace {
    (key(position.stream), position.handler.to_string())
}

/// The most pages a log's chunk grows to.
const CHUNK: usize = 64;

/// One stream's own pages, append-only, in chunks. A chunk is shared by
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

    fn first(&self) -> Option<&EventPage> {
        self.get(0)
    }

    /// Whether the stream has ended: its last page is its `EditionEnded`,
    /// or a purge's tombstone right after it (a purge keeps the end, and an
    /// ended stream takes nothing else; decision 14.144).
    fn is_ended(&self) -> bool {
        let back = |n: usize| self.len.checked_sub(n).and_then(|at| self.get(at));
        back(1).is_some_and(is_ended)
            || (back(1).is_some_and(closes) && back(2).is_some_and(is_ended))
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

    /// Push a page, or a hole where a purge removed one.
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

    #[cfg(feature = "purge")]
    /// Whether any event follows the last tombstone (or there is no
    /// tombstone and the log holds one).
    fn has_events_after_tombstone(&self) -> bool {
        let from = self.last_tombstone().map_or(0, |at| at + 1);
        self.range(from, self.len).any(|page| !kept(page))
    }

    #[cfg(feature = "purge")]
    /// The position of the last tombstone, if any.
    fn last_tombstone(&self) -> Option<usize> {
        self.chunks.iter().rev().find_map(|(start, pages)| {
            let at = pages
                .iter()
                .rposition(|page| page.as_ref().is_some_and(tombstone::is))?;
            Some(start + at)
        })
    }

    #[cfg(feature = "purge")]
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
                if *start + offset >= from && page.as_ref().is_some_and(|p| !kept(p)) {
                    *page = None;
                    removed += 1;
                }
            }
        }
        removed
    }
}

/// Whether `page` is a purge's tombstone.
#[cfg(feature = "purge")]
fn closes(page: &EventPage) -> bool {
    tombstone::is(page)
}

/// Whether `page` is a purge's tombstone: never, with no purge.
#[cfg(not(feature = "purge"))]
fn closes(_page: &EventPage) -> bool {
    false
}

/// Whether a purge keeps `page`: an edition stream's fork, what makes the
/// edition, and its end, what keeps it ended (decision 14.144).
#[cfg(feature = "purge")]
fn kept(page: &EventPage) -> bool {
    is_fork(page) || is_ended(page)
}

/// One layer of a stream as it reads: `key`'s own log, its first page at
/// sequence `base`, read up to (not including) sequence `to`.
#[derive(Clone)]
struct Layer<'d> {
    key: Key,
    log: &'d Log,
    base: usize,
    to: usize,
}

impl<'d> Layer<'d> {
    /// Its pages at sequences `from..to`, clipped to the layer.
    fn range(&self, from: usize, to: usize) -> impl Iterator<Item = &'d EventPage> {
        let (from, to) = (from.max(self.base), to.min(self.to));
        let (from, to) = (from - self.base, to.max(from) - self.base);
        self.log.range(from, to)
    }
}

/// A stream as it reads, borrowed (decision 14.142): its layers, oldest
/// first, each holding the sequences from the one before's `to` up to its
/// own. Main's stream is its own log; an edition stream with rows is its
/// parent's timeline below its fork, then its own log, the parent read the
/// same way back to main; one with none is main's.
#[derive(Clone)]
struct View<'d> {
    layers: Vec<Layer<'d>>,
}

impl<'d> View<'d> {
    fn len(&self) -> usize {
        self.layers.last().map_or(0, |layer| layer.to)
    }

    fn get(&self, at: usize) -> Option<&'d EventPage> {
        let layer = self.layers.iter().find(|layer| at < layer.to)?;
        layer.log.get(at.checked_sub(layer.base)?)
    }

    fn last(&self) -> Option<&'d EventPage> {
        self.len().checked_sub(1).and_then(|at| self.get(at))
    }

    /// The pages at positions `from..to` (`to` at most the length).
    fn range(&self, from: usize, to: usize) -> impl Iterator<Item = &'d EventPage> + '_ {
        self.layers
            .iter()
            .flat_map(move |layer| layer.range(from, to))
    }

    fn iter(&self) -> impl Iterator<Item = &'d EventPage> + '_ {
        self.range(0, self.len())
    }

    /// The timeline cut at `fork`: what a stream forked from it at `fork`
    /// reads below its fork.
    fn below(mut self, fork: usize) -> View<'d> {
        for layer in &mut self.layers {
            layer.to = layer.to.min(fork);
        }
        self.layers.retain(|layer| layer.to > layer.base);
        self
    }
}

/// The store's data. Each collection is copy-on-write behind its own
/// `Arc`, and so is each stream's log: while a read unit holds the data, a
/// write copies only the collections it changes, and of those only the
/// stream it appends to (never its pages: see [`Log`]).
#[derive(Clone, Default)]
struct Data {
    /// Each stream's OWN rows: main's whole log, an edition stream's from
    /// its fork on. Only a stream holding a row has a log here.
    streams: Arc<BTreeMap<Key, Arc<Log>>>,
    snapshots: Arc<BTreeMap<Key, Snapshot>>,
    positions: Arc<BTreeMap<PositionPlace, Position>>,
    /// Each reactor's state on each stream it reacts to, keyed as its
    /// position there is, with its version ([`crate::ReactorState`]).
    reactor_states: Arc<BTreeMap<PositionPlace, (u64, Snapshot)>>,
    /// Pending outbox entries, oldest write first (which keeps each
    /// stream's order; the contract promises none across streams).
    outbox: Arc<Vec<OutboxEntry>>,
    /// Dead letters by their key, ordered as [`DeadLetterKey`] orders
    /// them: by stream, then place, then component; each with its id and
    /// its replays.
    dead_letters: Arc<BTreeMap<LetterPlace, KeptLetter>>,
    /// The feeds the letters park (decision 14.173), by letter id: a
    /// letter parks its feed while it is kept here and no replay of it
    /// landed.
    feed_parks: Arc<BTreeMap<LetterId, FeedParked>>,
    /// The last letter id given: the next letter kept takes the one after,
    /// so no id is ever given twice, a removed letter's included.
    last_letter: u64,
    /// Commits of anything: the change token.
    commits: u64,
}

/// The feed a letter parks, for its owner, and the positions it parked it
/// at ([`crate::FeedPark`]).
#[derive(Clone)]
struct FeedParked {
    owner: String,
    feed: String,
    held: Option<Vec<u8>>,
    past: Option<Vec<u8>>,
}

impl Data {
    fn own(&self, k: &Key) -> &Log {
        self.streams.get(k).map_or(&EMPTY, |log| log.as_ref())
    }

    /// The stream as it reads: main's own log, or an edition stream's own
    /// rows over its parent's timeline below its fork sequence (decision
    /// 14.142), main's version while it has none.
    fn view(&self, k: &Key) -> View<'_> {
        let own = self.own(k);
        if k.1.is_none() {
            let to = own.len();
            return View {
                layers: vec![Layer {
                    key: k.clone(),
                    log: own,
                    base: 0,
                    to,
                }],
            };
        }
        let Some(first) = own.first() else {
            return self.view(&main_key(k));
        };
        let parent = self.view(&(k.0.clone(), parent_of(first).map(str::to_string), k.2));
        let fork = (first.plain_sequence() as usize).min(parent.len());
        let mut view = parent.below(fork);
        view.layers.push(Layer {
            key: k.clone(),
            log: own,
            base: fork,
            to: fork + own.len(),
        });
        view
    }

    /// The streams of edition `name` holding rows.
    fn edition_streams<'d>(&'d self, name: &'d str) -> impl Iterator<Item = &'d Key> + 'd {
        self.streams
            .iter()
            .filter(move |(k, own)| k.1.as_deref() == Some(name) && !own.is_empty())
            .map(|(k, _)| k)
    }

    /// Whether edition `name` exists: a fork of it remains.
    fn edition_exists(&self, name: &str) -> bool {
        self.edition_streams(name).next().is_some()
    }

    /// That a row about stream `k` makes no edition (only a fork does): it
    /// is refused `EditionNotFound` in an edition that does not exist,
    /// unless `k` holds a row of its own there or is `landing` one.
    fn edition_holds(&self, k: &Key, landing: Option<&Key>) -> Result<(), StoreError> {
        match &k.1 {
            Some(name)
                if self.own(k).is_empty() && landing != Some(k) && !self.edition_exists(name) =>
            {
                Err(StoreError::EditionNotFound { name: name.clone() })
            }
            _ => Ok(()),
        }
    }

    /// `owner`'s positions as `marks` say, one forgotten taking its state on
    /// the stream with it; then `reactor_state`, kept where it is keyed,
    /// one version past the one there (1 where none is).
    fn land_marks(
        &mut self,
        owner: &str,
        marks: &[Mark<'_>],
        reactor_state: Option<(PositionPlace, Snapshot)>,
    ) {
        for mark in marks {
            let at = (key(mark.stream), owner.to_string());
            if mark.forgets() && self.reactor_states.contains_key(&at) {
                Arc::make_mut(&mut self.reactor_states).remove(&at);
            }
            let position = Position {
                next: mark.next,
                waiting: (mark.waiting.as_ref()).map(|waiting| Waiting::of_code(waiting.code())),
            };
            Arc::make_mut(&mut self.positions).insert(at, position);
        }
        if let Some((at, kept)) = reactor_state {
            let version = self.state_version(&at) + 1;
            Arc::make_mut(&mut self.reactor_states).insert(at, (version, kept));
        }
    }

    /// The reactor's state `write` carries, where it is kept: its stream's
    /// edition holding ([`Data::edition_holds`]), and refused
    /// [`StoreError::ReactorStateMoved`] unless the state there is at the
    /// version the write expects.
    fn state_admitted(
        &self,
        write: &Write<'_>,
        landing: Option<&Key>,
    ) -> Result<Option<(PositionPlace, Snapshot)>, StoreError> {
        let Some(kept) = write.reactor_state else {
            return Ok(None);
        };
        let k = key(kept.stream);
        self.edition_holds(&k, landing)?;
        let at = (k, write.owner.to_string());
        let actual = self.state_version(&at);
        if actual != kept.expected {
            return Err(StoreError::reactor_state_moved(
                write.owner,
                kept.stream,
                kept.expected,
                actual,
            ));
        }
        Ok(Some((at, kept.state.clone())))
    }

    /// The version the reactor's state at `at` is at: 0 while none is kept.
    fn state_version(&self, at: &PositionPlace) -> u64 {
        (self.reactor_states.get(at)).map_or(0, |(version, _)| *version)
    }

    /// The dead letters about stream `k`, in key order.
    fn letters_of<'d>(&'d self, k: &'d Key) -> impl Iterator<Item = &'d KeptLetter> + 'd {
        self.dead_letters
            .iter()
            .filter(move |((stream, ..), _)| stream == k)
            .map(|(_, kept)| kept)
    }

    /// The letters in `owner`'s park mark on `stream`, by id.
    fn parking(&self, owner: &str, stream: &Cover) -> Vec<LetterId> {
        let mut letters: Vec<LetterId> = (self.dead_letters.values())
            .filter(|kept| kept.letter.letter.source_component == owner)
            .filter(|kept| kept.parks.as_ref() == Some(stream))
            .map(|kept| kept.id)
            .collect();
        letters.sort();
        letters
    }

    /// The kept letter of id `id`.
    fn letter_of_id(&self, id: LetterId) -> Option<(&LetterPlace, &KeptLetter)> {
        self.dead_letters.iter().find(|(_, kept)| kept.id == id)
    }

    /// Keep `letter` under `place` unless a letter is kept there already
    /// (keep-first, decision 14.162): a new one takes the next id.
    fn keep_letter(&mut self, place: LetterPlace, letter: DeadLetter) {
        if self.dead_letters.contains_key(&place) {
            return;
        }
        self.last_letter += 1;
        let kept = KeptLetter {
            id: LetterId(self.last_letter),
            letter,
            replays: Vec::new(),
            parks: None,
        };
        Arc::make_mut(&mut self.dead_letters).insert(place, kept);
    }

    /// `owner`'s parks, each by its letter as kept at its place in
    /// `places`: into its stream's mark, or its feed's.
    fn park(
        &mut self,
        owner: &str,
        places: &[LetterPlace],
        (streams, feeds): (&[crate::Park<'_>], &[crate::FeedPark<'_>]),
    ) {
        for park in streams {
            let kept = (places.get(park.letter))
                .and_then(|place| Arc::make_mut(&mut self.dead_letters).get_mut(place));
            if let Some(kept) = kept {
                kept.parks = Some(park.stream.to_cover());
            }
        }
        for park in feeds {
            let kept = (places.get(park.letter)).and_then(|place| self.dead_letters.get(place));
            if let Some(id) = kept.map(|kept| kept.id) {
                let parked = FeedParked {
                    owner: owner.to_string(),
                    feed: park.feed.to_string(),
                    held: park.held.map(<[u8]>::to_vec),
                    past: park.past.map(<[u8]>::to_vec),
                };
                Arc::make_mut(&mut self.feed_parks).insert(id, parked);
            }
        }
    }

    /// Whether `owner`'s letters of `ids` include one kept: what a write
    /// removing them removes.
    fn removes_any(&self, owner: &str, ids: &[LetterId]) -> bool {
        (self.dead_letters.values()).any(|kept| removed_by(kept, owner, ids))
    }

    /// `stream`'s head as read: 0 for one with no event.
    fn head_of(&self, stream: &Cover) -> u64 {
        StreamRef::try_from(stream)
            .map(|stream| self.view(&key(stream)).len() as u64)
            .unwrap_or_default()
    }

    /// Every row, as [`Export`] orders it: each stream holding any row,
    /// in key order, then the pending outbox.
    fn export(&self) -> Vec<ExportRow> {
        let mut streams: BTreeSet<&Key> = self
            .streams
            .iter()
            .filter(|(_, own)| !own.is_empty())
            .map(|(k, _)| k)
            .collect();
        streams.extend(self.snapshots.keys());
        // A stream holding only positions at 0 is listed, and gives no row.
        streams.extend(self.positions.keys().map(|(k, _)| k));
        streams.extend(self.reactor_states.keys().map(|(k, _)| k));
        streams.extend(self.dead_letters.keys().map(|(k, ..)| k));
        let mut rows: Vec<ExportRow> = streams
            .into_iter()
            .flat_map(|k| self.export_stream(k))
            .collect();
        rows.extend(self.outbox.iter().cloned().map(ExportRow::Outbox));
        rows
    }

    /// Stream `k`'s rows: its own pages, its snapshot, the positions on
    /// it by handler, the reactors' states on it by reactor, the letters about it in key order.
    fn export_stream(&self, k: &Key) -> Vec<ExportRow> {
        let stream = cover(k);
        let mut rows: Vec<ExportRow> = self
            .own(k)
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
        rows.extend(
            self.positions
                .iter()
                .filter(|((on, _), position)| on == k && position.says_anything())
                .map(|((_, handler), position)| ExportRow::Position {
                    stream: stream.clone(),
                    handler: handler.clone(),
                    position: position.clone(),
                }),
        );
        rows.extend(
            (self.reactor_states.iter())
                .filter(|((on, _), _)| on == k)
                .map(|((_, reactor), (_, state))| ExportRow::ReactorState {
                    stream: stream.clone(),
                    reactor: reactor.clone(),
                    stored: state.encode_to_vec(),
                }),
        );
        rows.extend(self.letters_of(k).map(|kept| ExportRow::DeadLetter {
            stream: stream.clone(),
            at: kept.letter.at,
            component: kept.letter.letter.source_component.clone(),
            stored: kept.letter.letter.encode_to_vec(),
            id: kept.id,
            replays: kept.replays.clone(),
            parks: kept.parks.clone(),
        }));
        rows
    }

    /// Remove every row of stream `k` a purge removes: its events (and
    /// so its command ids), its snapshot, and the reactors' states
    /// on it, never the positions on it (decision 14.68). The dead letters
    /// about it are the caller's ([`State::remove_letters`]).
    ///
    /// Each collection is changed only if it holds a row of `k`, so a purge
    /// copies no collection it leaves as it was.
    #[cfg(feature = "purge")]
    fn purge(&mut self, k: &Key) -> u64 {
        if self.snapshots.contains_key(k) {
            Arc::make_mut(&mut self.snapshots).remove(k);
        }
        if self.reactor_states.keys().any(|(on, _)| on == k) {
            Arc::make_mut(&mut self.reactor_states).retain(|(on, _), _| on != k);
        }
        let Some(log) = self.streams.get(k) else {
            return 0;
        };
        // A stream is kept, main's or an edition's: its events after the
        // last tombstone are deleted (an edition's fork and its end stay:
        // they make the edition and keep it ended) and a tombstone follows
        // them, if any were,
        // at the next sequence as the stream reads.
        if !log.has_events_after_tombstone() {
            return 0;
        }
        let head = self.view(k).len() as u64;
        let streams = Arc::make_mut(&mut self.streams);
        let log = Arc::make_mut(streams.get_mut(k).expect("held above"));
        let removed = log.empty_after_tombstone();
        log.push(tombstone::page(head));
        removed
    }
}

/// Refuse an append to a stream of `length` that does not expect that
/// length, or whose pages do not run on from it.
fn check_append(
    stream: StreamRef<'_>,
    length: u64,
    expected: u64,
    pages: &[EventPage],
) -> Result<(), StoreError> {
    if expected != length {
        return Err(StoreError::conflict(stream, expected, length));
    }
    check_run(stream, expected, pages)
}

/// Refuse pages whose sequences do not run on from `expected`.
fn check_run(stream: StreamRef<'_>, expected: u64, pages: &[EventPage]) -> Result<(), StoreError> {
    for (due, page) in (expected..).zip(pages) {
        if page.sequence != Some(Sequence::at(due)) {
            return Err(StoreError::discontinuous(
                stream,
                due,
                page.plain_sequence(),
            ));
        }
    }
    Ok(())
}

/// `view`, the whole of a stream, as a slice of `from <= sequence < to`:
/// only the pages in it are copied.
fn slice(view: &View<'_>, from: u64, to: Option<u64>) -> Slice {
    let len = view.len() as u64;
    let start = from.min(len) as usize;
    let end = to.unwrap_or(len).clamp(from.min(len), len) as usize;
    Slice {
        next_sequence: len,
        last_recorded_at: last_recorded_at(view),
        pages: view.range(start, end).cloned().collect(),
    }
}

fn last_recorded_at(view: &View<'_>) -> Option<Timestamp> {
    view.last()
        .and_then(|p| p.meta.as_ref())
        .and_then(|m| m.recorded_at)
}

/// The command (or fact) that caused `page`: its causation's command or
/// fact arm (decision 14.102), when it names a well-formed id. An event
/// cause names no input id: a process manager is deduplicated by its
/// position on the source stream (decision 14.136).
fn cause(page: &EventPage) -> Option<Uuid> {
    let id = match page.meta.as_ref()?.causation.as_ref()? {
        Causation::Command(cause) => cause.command_id.as_ref(),
        Causation::Fact(cause) => cause.fact_id.as_ref(),
        Causation::Event(_) => None,
    };
    Uuid::try_from(id?).ok()
}

fn covers_of(streams: &BTreeMap<Key, Arc<Log>>, aggregate: &str) -> Vec<Cover> {
    streams
        .iter()
        .filter(|(k, log)| k.0 == aggregate && !log.is_empty())
        .map(|(k, _)| cover(k))
        .collect()
}

/// Where each command's pages are on each stream's OWN log, by position,
/// in order: the dedup lookup's index. It covers exactly the pages of
/// [`Data::streams`] whose [`cause`] is known, and changes with them under
/// the store's lock. No read unit holds it (a unit looks up no command), so
/// it is never shared and never copied but by a backup.
type Commands = BTreeMap<Key, BTreeMap<Uuid, Vec<usize>>>;

/// The positions on `k`'s own log of command `id`'s pages.
fn positions_of<'c>(commands: &'c Commands, k: &Key, id: Uuid) -> &'c [usize] {
    commands
        .get(k)
        .and_then(|by_id| by_id.get(&id))
        .map_or(&[], Vec::as_slice)
}

/// The pages of `view` caused by `id`, in order: each layer's, as far as
/// the stream reads it.
fn find_in(commands: &Commands, view: &View<'_>, id: Uuid) -> Vec<EventPage> {
    view.layers
        .iter()
        .flat_map(|layer| {
            positions_of(commands, &layer.key, id)
                .iter()
                .take_while(|at| layer.base + **at < layer.to)
                .filter_map(|at| layer.log.get(*at))
        })
        .cloned()
        .collect()
}

/// What a write's stream part lands: its own rows to add.
struct Landing<'a> {
    key: Key,
    pages: &'a [EventPage],
}

/// Check a write's stream part against `data`, as 14.32's rules have it
/// (with 14.107's explicit forks): what lands (if anything), and the
/// stream's length after.
fn check_events<'a>(
    data: &Data,
    events: Append<'a>,
) -> Result<(Option<Landing<'a>>, u64), StoreError> {
    let Append {
        stream,
        expected,
        pages,
        snapshot: _,
    } = events;
    let k = key(stream);
    let length = data.view(&k).len() as u64;
    let landing = |key| Some(Landing { key, pages });
    if stream.edition.is_none() {
        if pages.iter().any(is_fork) {
            return Err(StoreError::EditionNameRequired);
        }
        check_append(stream, length, expected, pages)?;
        return Ok((landing(k), length + pages.len() as u64));
    }
    if pages.iter().skip(1).any(is_fork) {
        return Err(StoreError::edition_already_forked(stream));
    }
    if !data.own(&k).is_empty() {
        if pages.first().is_some_and(is_fork) {
            return Err(StoreError::edition_already_forked(stream));
        }
        if !pages.is_empty() && data.own(&k).is_ended() {
            return Err(StoreError::edition_ended(stream));
        }
        check_append(stream, length, expected, pages)?;
        return Ok((landing(k), length + pages.len() as u64));
    }
    // A stream with no row in the edition: only its fork lands first.
    match pages.first() {
        None => {
            check_append(stream, length, expected, pages)?;
            Ok((None, length))
        }
        Some(first) if is_fork(first) => {
            // 14.36: the fork is where it says, at or below its parent's
            // head; a parent edition must hold the stream (decision 14.142).
            let parent = parent_of(first);
            let parent_key = (k.0.clone(), parent.map(str::to_string), k.2);
            if let (Some(edition), true) = (parent, data.own(&parent_key).is_empty()) {
                return Err(StoreError::edition_not_forked(StreamRef {
                    edition: Some(edition),
                    ..stream
                }));
            }
            let length = data.view(&parent_key).len() as u64;
            if expected > length {
                return Err(StoreError::conflict(stream, expected, length));
            }
            check_run(stream, expected, pages)?;
            Ok((landing(k), expected + pages.len() as u64))
        }
        Some(_) => Err(StoreError::edition_not_forked(stream)),
    }
}

/// What the store's lock guards: the data, and the index of its commands.
#[derive(Clone, Default)]
struct State {
    data: Arc<Data>,
    commands: Commands,
    /// The streams recently written or purged, for [`Changes`].
    changes: ChangeLog,
    /// The streams the commit under way hands to the store's followers:
    /// taken as it ends ([`MemoryStore::committed`]).
    touched: Vec<Cover>,
    /// Each follower's place in the feed, by key ([`FeedCursors`]).
    cursors: std::collections::BTreeMap<String, ChangeCursor>,
}

/// How many touches of streams a store keeps for [`Changes`]; a cursor
/// older than that is an overflow.
const CHANGES_KEPT: usize = 65_536;

/// The streams touched, oldest first, bounded.
#[derive(Clone)]
struct ChangeLog {
    /// Which store's feed this is: a cursor of another's is an overflow.
    /// Each store has its own, a backup's copy included ([`feed_identity`]).
    identity: u64,
    /// The position of the first entry kept.
    oldest: u64,
    /// Each touch: the stream, and whether it was a purge.
    entries: std::collections::VecDeque<(Cover, bool)>,
}

/// A feed identity no other store in the process has: a new store's, or a
/// backup's copy's.
fn feed_identity() -> u64 {
    static STORES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    STORES.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

impl Default for ChangeLog {
    fn default() -> Self {
        ChangeLog {
            identity: feed_identity(),
            oldest: 0,
            entries: std::collections::VecDeque::new(),
        }
    }
}

impl ChangeLog {
    /// The position after the last entry.
    fn head(&self) -> u64 {
        self.oldest + self.entries.len() as u64
    }

    fn cursor(&self, position: u64) -> ChangeCursor {
        ChangeCursor::at(self.identity, position)
    }

    fn record(&mut self, stream: Cover, purged: bool) {
        self.entries.push_back((stream, purged));
        if self.entries.len() > CHANGES_KEPT {
            self.entries.pop_front();
            self.oldest += 1;
        }
    }

    /// The streams touched by the `limit` entries after `since` (each once,
    /// in the order first touched, purged if any touch was) and the cursor
    /// after them; `None` if `since` is not this feed's, or is older than
    /// what it keeps.
    fn since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Option<(Vec<(Cover, bool)>, ChangeCursor)> {
        let (identity, position) = since.parts()?;
        if identity != self.identity || position < self.oldest || position > self.head() {
            return None;
        }
        let skip = usize::try_from(position - self.oldest).unwrap_or(usize::MAX);
        let taken = self.entries.iter().skip(skip).take(limit.max(1));
        let mut streams: Vec<(Cover, bool)> = Vec::new();
        let mut at: std::collections::BTreeMap<Vec<u8>, usize> = std::collections::BTreeMap::new();
        let mut counted = 0;
        for (stream, purged) in taken {
            counted += 1;
            match at.entry(stream.encode_to_vec()) {
                std::collections::btree_map::Entry::Occupied(seen) => {
                    streams[*seen.get()].1 |= *purged
                }
                std::collections::btree_map::Entry::Vacant(vacant) => {
                    vacant.insert(streams.len());
                    streams.push((stream.clone(), *purged));
                }
            }
        }
        Some((streams, self.cursor(position + counted)))
    }
}

impl State {
    /// `stream` written, or purged: the change feed's, and the followers'.
    fn touch(&mut self, stream: Cover, purged: bool) {
        self.changes.record(stream.clone(), purged);
        self.touched.push(stream);
    }

    /// Remove the dead letters `gone` says, each out of its park mark
    /// ([`State::release`]). What was removed.
    fn remove_letters(
        &mut self,
        gone: impl Fn(&LetterPlace, &KeptLetter) -> bool,
    ) -> Vec<DeadLetter> {
        let letters = self.data.dead_letters.iter();
        let places: Vec<LetterPlace> = letters
            .filter(|(place, kept)| gone(place, kept))
            .map(|(place, _)| place.clone())
            .collect();
        if places.is_empty() {
            return Vec::new();
        }
        let data = Arc::make_mut(&mut self.data);
        let letters = Arc::make_mut(&mut data.dead_letters);
        let removed: Vec<KeptLetter> = places.iter().filter_map(|p| letters.remove(p)).collect();
        for kept in &removed {
            self.release(kept);
        }
        removed.into_iter().map(|kept| kept.letter).collect()
    }

    /// After `let_go` left its park mark: the stream it parked is the
    /// followers' to hear of, and its receiver's position there is left
    /// unfinished if it was the mark's last letter ([`PositionStore`]).
    fn release(&mut self, let_go: &KeptLetter) {
        let Some(stream) = &let_go.parks else {
            return;
        };
        self.touched.push(stream.clone());
        let owner = &let_go.letter.letter.source_component;
        if !self.data.parking(owner, stream).is_empty() {
            return;
        }
        if let Ok(parked) = StreamRef::try_from(stream) {
            let at = (key(parked), owner.clone());
            let data = Arc::make_mut(&mut self.data);
            let position = Arc::make_mut(&mut data.positions).entry(at).or_default();
            position.waiting = Some(Waiting::Unfinished);
        }
    }

    /// Land `pages` on `k`'s own log, and index their commands.
    fn land(&mut self, k: Key, pages: &[EventPage]) {
        self.touch(cover(&k), false);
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
            log.push(page.clone());
        }
    }

    /// Land an import's stream `k`: its own log from `base` (main's 0, an
    /// edition stream's fork), each page at its sequence and a hole where
    /// a purge left one; its commands indexed; one touch of the feed.
    fn land_imported(&mut self, k: Key, base: u64, pages: &[EventPage]) {
        self.touch(cover(&k), false);
        let data = Arc::make_mut(&mut self.data);
        let log = Arc::make_mut(
            Arc::make_mut(&mut data.streams)
                .entry(k.clone())
                .or_default(),
        );
        let by_id = self.commands.entry(k).or_default();
        for page in pages {
            while (log.len() as u64) + base < page.plain_sequence() {
                log.push_slot(None);
            }
            if let Some(id) = cause(page) {
                by_id.entry(id).or_default().push(log.len());
            }
            log.push(page.clone());
        }
    }

    /// Whether the store holds any row an import refuses to land over.
    fn holds_any_row(&self) -> bool {
        let data = &self.data;
        data.streams.values().any(|log| !log.is_empty())
            || !data.snapshots.is_empty()
            || data.positions.values().any(Position::says_anything)
            || !data.reactor_states.is_empty()
            || !data.outbox.is_empty()
            || !data.dead_letters.is_empty()
    }

    /// Purge stream `k` (see `Data::purge`), its commands with it.
    #[cfg(feature = "purge")]
    fn purge(&mut self, k: &Key) -> u64 {
        self.commands.remove(k);
        self.remove_letters(|(stream, ..), _| stream == k);
        let removed = Arc::make_mut(&mut self.data).purge(k);
        // A purge that removed no event lands nothing a follower reads.
        if removed > 0 {
            self.touch(cover(k), true);
        }
        removed
    }

    fn find_command(&self, k: &Key, id: Uuid) -> Vec<EventPage> {
        find_in(&self.commands, &self.data.view(k), id)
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
    /// handed to the followers at their heads, once the lock is let go.
    /// Every commit ends here.
    fn committed(&self, mut state: MutexGuard<'_, State>) {
        Arc::make_mut(&mut state.data).commits += 1;
        let streams = std::mem::take(&mut state.touched);
        let touched: Vec<Touched> = (streams.into_iter())
            .map(|stream| Touched {
                head: state.data.head_of(&stream),
                stream,
            })
            .filter(|touched| touched.head > 0)
            .collect();
        drop(state);
        self.signal.wrote(&touched);
    }

    /// `replay` recorded as the latest replay of the letter of id `id`
    /// (`DeadLetterStore::record_replay`), under one lock: unless
    /// `unlanded` and a replay of it has landed
    /// (`DeadLetterStore::record_unlanded_replay`).
    fn recorded(&self, id: LetterId, replay: &Replay, unlanded: bool) -> crate::Unlanded {
        let mut state = self.lock();
        let Some((place, kept)) = state.data.letter_of_id(id) else {
            return crate::Unlanded::NoLetter;
        };
        if unlanded && kept.replayed() {
            return crate::Unlanded::Landed;
        }
        let place = place.clone();
        let data = Arc::make_mut(&mut state.data);
        let mut let_go = None;
        if let Some(kept) = Arc::make_mut(&mut data.dead_letters).get_mut(&place) {
            let held = kept
                .replays
                .last()
                .is_some_and(|last| last.outcome == ReplayOutcome::Pending);
            if held {
                kept.replays.pop();
            }
            kept.replays.push(replay.clone());
            if replay.outcome.landed() {
                let_go = Some(kept.clone());
                kept.parks = None;
            }
        }
        if replay.outcome.landed() && data.feed_parks.contains_key(&id) {
            Arc::make_mut(&mut data.feed_parks).remove(&id);
        }
        if let Some(let_go) = let_go {
            state.release(&let_go);
        }
        self.committed(state);
        crate::Unlanded::Recorded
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
    /// It keeps an outbox ([`Outbox`]), and offers it.
    fn outbox(&self) -> Option<&dyn crate::DynOutbox> {
        Some(self)
    }

    /// [`MEMORY_STORE`]: it has no file to be found by.
    fn name(&self) -> &str {
        MEMORY_STORE
    }

    /// It keeps dead letters ([`DeadLetterStore`]), and offers their reads.
    fn letter_reads(&self) -> Option<&dyn crate::DynLetterReads> {
        Some(self)
    }

    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        write.foreign_row()?;
        let mut state = self.lock();
        // Check it all first: a refusal lands nothing.
        let (landing, next_sequence) = match write.events {
            Some(events) => {
                let (landing, length) = check_events(&state.data, events)?;
                (landing, Some(length))
            }
            None => (None, None),
        };
        let landing_key = landing.as_ref().map(|l| l.key.clone());
        let pending = |id: &Uuid| {
            (state.data.outbox.iter()).any(|kept| kept.origin == write.owner && kept.id == *id)
        };
        if let Some(id) = write.claimed.iter().find(|id| !pending(id)) {
            return Err(StoreError::NotPending {
                owner: write.owner.into(),
                id: *id,
            });
        }
        for mark in write.marks {
            let k = key(mark.stream);
            let at = (k.clone(), write.owner.to_string());
            let actual = (state.data.positions.get(&at)).map_or(0, |position| position.next);
            if actual != mark.expected {
                return Err(StoreError::position_moved(
                    write.owner,
                    mark.stream,
                    mark.expected,
                    actual,
                ));
            }
            state.data.edition_holds(&k, landing_key.as_ref())?;
        }
        let reactor_state = state.data.state_admitted(&write, landing_key.as_ref())?;
        let letters = write
            .dead_letters
            .iter()
            .map(|letter| Ok((letter_place(letter.key()?), letter.clone())))
            .collect::<Result<Vec<_>, StoreError>>()?;
        let lands_pages = landing.as_ref().is_some_and(|l| !l.pages.is_empty());
        let snapshot = (write.events).and_then(|e| Some((key(e.stream), e.snapshot?.clone())));
        if !lands_pages
            && snapshot.is_none()
            && reactor_state.is_none()
            && write.marks.is_empty()
            && write.outbox.is_empty()
            && write.cleared.is_empty()
            && write.claimed.is_empty()
            && letters.is_empty()
            && !state.data.removes_any(write.owner, write.removed_letters)
        {
            return Ok(Written { next_sequence });
        }
        if let Some(Landing { key: k, pages }) = landing {
            if !pages.is_empty() {
                state.land(k, pages);
            }
        }
        let data = Arc::make_mut(&mut state.data);
        if let Some((k, snapshot)) = snapshot {
            Arc::make_mut(&mut data.snapshots).insert(k, snapshot);
        }
        // Before the marks: a write's own mark is the last word on its stream.
        state.remove_letters(|_, kept| removed_by(kept, write.owner, write.removed_letters));
        let data = Arc::make_mut(&mut state.data);
        data.land_marks(write.owner, write.marks, reactor_state);
        // Keep-first (decision 14.162): a letter under a key already kept
        // leaves the kept one unchanged.
        let places: Vec<LetterPlace> = letters.iter().map(|(place, _)| place.clone()).collect();
        for (place, letter) in letters {
            data.keep_letter(place, letter);
        }
        data.park(write.owner, &places, (write.parks, write.feed_parks));
        let cleared = |kept: &OutboxEntry| {
            kept.origin == write.owner
                && (write.cleared.contains(&kept.id) || write.claimed.contains(&kept.id))
        };
        if data.outbox.iter().any(cleared) {
            Arc::make_mut(&mut data.outbox).retain(|kept| !cleared(kept));
        }
        for entry in write.outbox {
            if !data.outbox.iter().any(|kept| kept.id == entry.id) {
                Arc::make_mut(&mut data.outbox).push(entry.clone());
            }
        }
        self.committed(state);
        Ok(Written { next_sequence })
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        Ok(slice(&self.lock().data.view(&key(stream)), from, to))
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
}

impl SnapshotStore for MemoryStore {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        Ok(self.lock().data.snapshots.get(&key(stream)).cloned())
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<crate::ReactorState, StoreError> {
        let state = self.lock();
        let kept = state.data.reactor_states.get(&place(key)).cloned();
        Ok(
            kept.map_or_else(Default::default, |(version, state)| crate::ReactorState {
                version,
                state: Some(state),
            }),
        )
    }
}

impl PositionStore for MemoryStore {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        Ok(self
            .lock()
            .data
            .positions
            .get(&place(key))
            .cloned()
            .unwrap_or_default())
    }

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<LetterId>)>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        Ok((data.positions.iter())
            .filter(|((_, of), position)| of == handler && position.waiting.is_some())
            .map(|((k, _), position)| {
                let stream = cover(k);
                let letters = data.parking(handler, &stream);
                (stream, position.clone(), letters)
            })
            .collect())
    }
}

#[cfg(feature = "purge")]
impl crate::Purge for MemoryStore {
    /// Under the store's lock, so the head checked is the head purged
    /// (14.43).
    async fn purge(&self, stream: StreamRef<'_>, expected: u64) -> Result<u64, StoreError> {
        let k = key(stream);
        let mut state = self.lock();
        let head = state.data.view(&k).len() as u64;
        if head != expected {
            return Err(StoreError::conflict(stream, expected, head));
        }
        let deleted = state.purge(&k);
        self.committed(state);
        Ok(deleted)
    }
}

/// Without the `purge` feature purge is not enabled: the port refuses
/// ([`StoreError::PurgeNotEnabled`]) and touches nothing, and the code that
/// removes history is not compiled in.
#[cfg(not(feature = "purge"))]
impl crate::Purge for MemoryStore {
    async fn purge(&self, _stream: StreamRef<'_>, _expected: u64) -> Result<u64, StoreError> {
        Err(StoreError::PurgeNotEnabled)
    }
}

impl Editions for MemoryStore {
    async fn list_editions(&self) -> Result<Vec<EditionSummary>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        let mut editions: BTreeMap<String, EditionSummary> = BTreeMap::new();
        for (k, own) in data.streams.iter() {
            let (Some(name), Some(first)) = (&k.1, own.first()) else {
                continue;
            };
            let summary = editions
                .entry(name.clone())
                .or_insert_with(|| EditionSummary {
                    name: name.clone(),
                    ..EditionSummary::default()
                });
            summary.forks.push(EventRef {
                stream: Some(cover(k)),
                sequence: first.sequence,
            });
        }
        Ok(editions.into_values().collect())
    }

    /// Under the store's lock, so every stream is ended in one commit.
    async fn end_edition(&self, name: &str, meta: &EventMeta) -> Result<u64, StoreError> {
        if name.is_empty() {
            return Err(StoreError::EditionNameRequired);
        }
        let mut state = self.lock();
        let streams: Vec<Key> = state.data.edition_streams(name).cloned().collect();
        if streams.is_empty() {
            return Err(StoreError::EditionNotFound {
                name: name.to_string(),
            });
        }
        let open: Vec<Key> = (streams.into_iter())
            .filter(|k| !state.data.own(k).is_ended())
            .collect();
        for k in &open {
            let head = state.data.view(k).len() as u64;
            state.land(k.clone(), &[edition_ended(head, meta)]);
        }
        if !open.is_empty() {
            self.committed(state);
        }
        Ok(open.len() as u64)
    }
}

/// A read-only unit on a [`MemoryStore`]: the store's data as it stood at
/// begin, held, so nothing written after is seen through it.
pub struct MemoryRead {
    data: Arc<Data>,
}

impl MemoryRead {
    /// The stream's key, refusing one in an edition that does not exist.
    fn known(&self, stream: StreamRef<'_>) -> Result<Key, StoreError> {
        match stream.edition {
            Some(name) if !self.data.edition_exists(name) => {
                Err(StoreError::unknown_edition(stream))
            }
            _ => Ok(key(stream)),
        }
    }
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
        let k = self.known(stream)?;
        Ok(slice(&self.data.view(&k), from, to))
    }

    async fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> Result<Option<Snapshot>, StoreError> {
        let k = self.known(stream)?;
        Ok(self.data.snapshots.get(&k).cloned())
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

impl Changes for MemoryStore {
    /// The streams written or purged, kept for the last 65,536 touches.
    async fn changes_cursor(&self) -> Result<ChangeCursor, StoreError> {
        let state = self.lock();
        Ok(state.changes.cursor(state.changes.head()))
    }

    async fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> Result<Changed, StoreError> {
        let state = self.lock();
        let Some((touched, next)) = state.changes.since(since, limit) else {
            return Ok(Changed::Overflow {
                next: state.changes.cursor(state.changes.head()),
            });
        };
        let changes = (touched.into_iter())
            .map(|(stream, purged)| {
                let head = state.data.head_of(&stream);
                StreamChange {
                    stream,
                    head,
                    purged,
                }
            })
            .collect();
        Ok(Changed::Streams { changes, next })
    }
}

impl FeedCursors for MemoryStore {
    /// Kept beside the feed, in memory: as non-durable as the feed it
    /// names, gone with it.
    async fn feed_cursor(&self, key: &str) -> Result<Option<ChangeCursor>, StoreError> {
        Ok(self.lock().cursors.get(key).cloned())
    }

    async fn keep_feed_cursor(&self, key: &str, cursor: &ChangeCursor) -> Result<(), StoreError> {
        let mut state = self.lock();
        state.cursors.insert(key.to_string(), cursor.clone());
        Ok(())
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
        let mut copy = self.lock().clone();
        // Its feed keeps the touches under an identity of its own, so a
        // cursor of this store is an overflow on it, never a part of what
        // changed (the `changes` module).
        copy.changes.identity = feed_identity();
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
        until: &Timestamp,
    ) -> Result<Slice, StoreError> {
        let state = self.lock();
        let view = state.data.view(&key(stream));
        let by = |p: &EventPage| {
            p.meta
                .as_ref()
                .and_then(|m| m.recorded_at)
                .is_some_and(|at| (at.seconds, at.nanos) <= (until.seconds, until.nanos))
        };
        Ok(Slice {
            next_sequence: view.len() as u64,
            last_recorded_at: last_recorded_at(&view),
            pages: view.iter().take_while(|p| by(p)).cloned().collect(),
        })
    }
}

impl ReadByCorrelation for MemoryStore {
    async fn read_by_correlation(
        &self,
        aggregate: Option<&str>,
        edition: Option<&str>,
        correlation_id: Uuid,
    ) -> Result<Vec<EventBook>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        let of = |p: &EventPage| {
            p.meta
                .as_ref()
                .and_then(|m| m.correlation_id.as_ref())
                .is_some_and(|c| Uuid::try_from(c).ok() == Some(correlation_id))
        };
        // The timeline's streams: main's, or in an edition every stream as
        // it reads there (its own rows over its ancestors', or main's version).
        let streams: BTreeSet<Key> = data
            .streams
            .iter()
            .filter(|(k, own)| !own.is_empty() && aggregate.is_none_or(|d| k.0 == d))
            .filter(|(k, _)| k.1.is_none() || k.1.as_deref() == edition)
            .map(|(k, _)| (k.0.clone(), edition.map(str::to_string), k.2))
            .collect();
        Ok(streams
            .into_iter()
            .filter_map(|k| {
                let view = data.view(&k);
                let mine: Vec<EventPage> = view.iter().filter(|p| of(p)).cloned().collect();
                (!mine.is_empty()).then(|| EventBook {
                    cover: Some(cover(&k)),
                    pages: mine,
                    next_sequence: Some(Sequence::at(view.len() as u64)),
                    ..EventBook::default()
                })
            })
            .collect())
    }
}

impl ListStreams for MemoryStore {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        Ok(data
            .streams
            .iter()
            .filter(|(k, log)| !log.is_empty() && aggregate.is_none_or(|d| k.0 == d))
            .map(|(k, _)| (cover(k), data.view(k).len() as u64))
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
            .filter(|((_, of), position)| of == handler && position.next > 0)
            .map(|((k, _), position)| (cover(k), position.next))
            .collect())
    }
}

impl DeadLetterStore for MemoryStore {
    async fn dead_letters(&self, stream: StreamRef<'_>) -> Result<Vec<DeadLetter>, StoreError> {
        let k = key(stream);
        let state = self.lock();
        Ok(state
            .data
            .letters_of(&k)
            .map(|kept| kept.letter.clone())
            .collect())
    }

    async fn dead_letter(&self, key: DeadLetterKey<'_>) -> Result<Option<DeadLetter>, StoreError> {
        Ok(self
            .lock()
            .data
            .dead_letters
            .get(&letter_place(key))
            .map(|kept| kept.letter.clone()))
    }

    async fn dead_lettered(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        let state = self.lock();
        let data = &state.data;
        let streams: BTreeSet<&Key> = data
            .dead_letters
            .keys()
            .map(|(k, ..)| k)
            .filter(|k| k.0 == aggregate)
            .collect();
        Ok(streams.into_iter().map(cover).collect())
    }

    async fn drain_dead_letters(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Vec<DeadLetter>, StoreError> {
        let k = key(stream);
        let mut state = self.lock();
        let drained = state.remove_letters(|(s, ..), _| *s == k);
        if !drained.is_empty() {
            self.committed(state);
        }
        Ok(drained)
    }

    async fn remove_dead_letters(&self, keys: &[DeadLetterKey<'_>]) -> Result<u64, StoreError> {
        let places: BTreeSet<LetterPlace> = keys.iter().map(|k| letter_place(*k)).collect();
        let mut state = self.lock();
        let removed = state.remove_letters(|place, _| places.contains(place));
        if !removed.is_empty() {
            self.committed(state);
        }
        Ok(removed.len() as u64)
    }

    /// One moment: the unreplayed letters counted under the lock.
    async fn letter_counts(&self) -> Result<crate::LetterCounts, StoreError> {
        let state = self.lock();
        let letters = (state.data.dead_letters.values()).filter(|kept| !kept.replayed());
        Ok(crate::LetterCounts::tally(
            letters.map(|kept| &kept.letter.letter),
        ))
    }

    async fn kept_letters(
        &self,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<KeptLetter>, StoreError> {
        let state = self.lock();
        let mut kept: Vec<&KeptLetter> = (state.data.dead_letters.values())
            .filter(|kept| after.is_none_or(|after| kept.id > after))
            .collect();
        kept.sort_by_key(|kept| kept.id);
        Ok(kept.into_iter().take(limit).cloned().collect())
    }

    async fn kept_letter(&self, id: LetterId) -> Result<Option<KeptLetter>, StoreError> {
        let state = self.lock();
        Ok(state.data.letter_of_id(id).map(|(_, kept)| kept.clone()))
    }

    async fn record_replay(&self, id: LetterId, replay: &Replay) -> Result<bool, StoreError> {
        Ok(self.recorded(id, replay, false) != crate::Unlanded::NoLetter)
    }

    async fn record_unlanded_replay(
        &self,
        id: LetterId,
        replay: &Replay,
    ) -> Result<crate::Unlanded, StoreError> {
        Ok(self.recorded(id, replay, true))
    }

    async fn park_mark(
        &self,
        owner: &str,
        stream: StreamRef<'_>,
    ) -> Result<Vec<LetterId>, StoreError> {
        Ok(self.lock().data.parking(owner, &stream.to_cover()))
    }

    async fn park_marks(&self, owner: &str) -> Result<Vec<ParkMark>, StoreError> {
        let state = self.lock();
        let mut marks: BTreeMap<Key, ParkMark> = BTreeMap::new();
        let parking = (state.data.dead_letters.values())
            .filter(|kept| kept.letter.letter.source_component == owner);
        for kept in parking {
            let Some(stream) = &kept.parks else {
                continue;
            };
            let k = key(StreamRef::try_from(stream)?);
            let mark = marks.entry(k).or_insert_with(|| ParkMark {
                stream: stream.clone(),
                letters: Vec::new(),
            });
            mark.letters.push(kept.id);
        }
        Ok((marks.into_values())
            .map(|mut mark| {
                mark.letters.sort();
                mark
            })
            .collect())
    }

    async fn feed_park_marks(&self, owner: &str) -> Result<Vec<FeedParkMark>, StoreError> {
        let state = self.lock();
        let kept: BTreeSet<LetterId> = (state.data.dead_letters.values())
            .map(|kept| kept.id)
            .collect();
        let mut marks: BTreeMap<&str, FeedParkMark> = BTreeMap::new();
        let parking = (state.data.feed_parks.iter())
            .filter(|(id, parked)| parked.owner == owner && kept.contains(id));
        // By id, ascending: a mark's positions are its first letter's.
        for (id, parked) in parking {
            let mark = marks.entry(&parked.feed).or_insert_with(|| FeedParkMark {
                feed: parked.feed.clone(),
                held: parked.held.clone(),
                past: parked.past.clone(),
                letters: Vec::new(),
            });
            mark.letters.push(*id);
        }
        Ok(marks.into_values().collect())
    }
}

impl Outbox for MemoryStore {
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxEntry>, StoreError> {
        Ok(self
            .lock()
            .data
            .outbox
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        let mut state = self.lock();
        let before = state.data.outbox.len();
        let cleared = |p: &OutboxEntry| p.origin == owner && ids.contains(&p.id);
        if !state.data.outbox.iter().any(cleared) {
            return Ok(0);
        }
        let data = Arc::make_mut(&mut state.data);
        Arc::make_mut(&mut data.outbox).retain(|p| !cleared(p));
        let cleared = before - data.outbox.len();
        self.committed(state);
        Ok(cleared as u64)
    }
}

impl Import for MemoryStore {
    /// The rows judged whole ([`crate::import::plan`]), then landed under
    /// the store's lock at once: one commit. It keeps no runtime state, so
    /// a suspension is refused ([`StoreError::ImportUnkeptRow`]).
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let plan = crate::import::plan(rows)?;
        if !plan.suspensions.is_empty() {
            return Err(StoreError::ImportUnkeptRow {
                kind: "suspension".to_string(),
            });
        }
        let mut state = self.lock();
        if state.holds_any_row() {
            return Err(StoreError::ImportTargetNotEmpty);
        }
        if plan.is_empty() {
            return Ok(plan.imported);
        }
        for planned in &plan.streams {
            let k = key(StreamRef::try_from(&planned.stream)?);
            let base = match k.1 {
                None => 0,
                Some(_) => planned.pages[0].plain_sequence(),
            };
            state.land_imported(k, base, &planned.pages);
        }
        let data = Arc::make_mut(&mut state.data);
        let snapshots = Arc::make_mut(&mut data.snapshots);
        for (stream, snapshot) in &plan.snapshots {
            snapshots.insert(key(StreamRef::try_from(stream)?), snapshot.clone());
        }
        let positions = Arc::make_mut(&mut data.positions);
        for (stream, handler, position) in &plan.positions {
            let at = (key(StreamRef::try_from(stream)?), handler.clone());
            positions.insert(at, position.clone());
        }
        let states = Arc::make_mut(&mut data.reactor_states);
        for (stream, reactor, state) in &plan.reactor_states {
            let at = (key(StreamRef::try_from(stream)?), reactor.clone());
            states.insert(at, (1, state.clone()));
        }
        let letters = Arc::make_mut(&mut data.dead_letters);
        for kept in &plan.dead_letters {
            letters.insert(letter_place(kept.letter.key()?), kept.clone());
        }
        let imported = (plan.dead_letters.iter()).map(|kept| kept.id.0).max();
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
