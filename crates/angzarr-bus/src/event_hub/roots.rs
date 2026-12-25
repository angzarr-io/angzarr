//! [`Roots`]: the events that wait for a handler, and the messages of its
//! feeds that wait for an answer, stream by stream. Plain state: no lock, clock
//! or I/O. What runs next is the component's to know, not this.
//!
//! **The events are a help and never the truth.** Any of them may be dropped,
//! and what is given is the same: that a stream is owed is the component's to
//! remember, by its head, where it stands is the store's, and an event that is
//! not here is read. So they are kept up to a limit, dropped as the position
//! passes them, at the latest when the turn that handled them ends
//! ([`Roots::end`]), and let go when nobody is going to need them soon: behind
//! an event that is a dead letter, and of a stream its handler is paused on
//! ([`Roots::let_go`]). A stream at rest leaves nothing.
//!
//! It holds one rule for the messages, [`Answer::Done`]'s: the position past the
//! event is saved, or the letter of an event before it is. So while an instance has a
//! stream its messages wait, and how the turn ended says which are answered
//! ([`Roots::end`]). One that comes during the turn waits for the next, which
//! being told of the stream brings: the letter may be gone by then, and a
//! crash before the message's own event would leave nothing that brings it.
//!
//! A message that does not say its head ([`Notice::head`](super::Notice::head))
//! stands for all its stream has: it is answered by a turn that began after it
//! came and reached the end of the store.
//!
//! A caller that told of a stream itself ([`Hub::tell`](super::Hub::tell))
//! waits here too, and hears how each turn ended.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use angzarr_ports::{Page, Touched};
use futures_channel::oneshot;

use super::reader::Ended;
use super::{StreamKey, Turned};
use crate::component::Cancellation;

/// The bytes of events ([`Page::size`]) kept for a handler, of all its streams
/// together. An event that comes past it is dropped, and read from the store in
/// its turn.
const KEPT: usize = 1 << 20;

/// Where the ticket of a message that does not say its head is kept: after every
/// one that does.
const UNNUMBERED: u64 = u64::MAX;

/// One that told of a stream and waits to hear how its turns ended. Dropped,
/// it hears that the hub stopped.
pub(super) type Caller = oneshot::Sender<Turned>;

/// One stream.
struct Root<T> {
    /// Each message not answered, by the head it told of: the ticket of its
    /// last delivery.
    tickets: BTreeMap<u64, T>,
    /// Those that first came while an instance has the stream.
    since: BTreeMap<u64, T>,
    /// Each caller waiting to hear of the events below a head, and whether it came
    /// while an instance has the stream: its own notice brings another turn.
    callers: Vec<(u64, Caller, bool)>,
    /// The events that came and that the position, as it was last read, is not
    /// past, by sequence.
    pages: BTreeMap<u64, Arc<Page>>,
    /// The highest head an event was written to, as far as was told.
    told: u64,
    /// The same, as far as was told before the step's write began.
    before: u64,
    /// Closed once the turn's write has begun ([`Book::mark`](super::Book)).
    writing: Cancellation,
    /// Past the newest tombstone that was told of, which a step reads as its write
    /// begins ([`Book::mark`](super::Book)).
    deleted: Arc<AtomicU64>,
    /// An instance has it.
    running: bool,
}

impl<T> Root<T> {
    /// Whether a message or a caller waits.
    fn awaited(&self) -> bool {
        !self.tickets.is_empty() || !self.since.is_empty() || !self.callers.is_empty()
    }
}

/// See the module.
pub(super) struct Roots<T> {
    roots: HashMap<StreamKey, Root<T>>,
    /// The bytes of the pages kept.
    kept: usize,
}

impl<T> Roots<T> {
    pub(super) fn new() -> Roots<T> {
        Roots {
            roots: HashMap::new(),
            kept: 0,
        }
    }

    /// `stream` was told of: the events it brings are kept, as far as there is
    /// room. A purge's tombstone stands for every event before it, those that come
    /// after it too.
    pub(super) fn told(&mut self, stream: &StreamKey, touched: &Touched) {
        if touched.pages.is_empty() && !self.roots.contains_key(stream) {
            return;
        }
        let root = self.root(stream);
        if touched.from < touched.head {
            root.told = root.told.max(touched.head);
        }
        if !root.writing.is_closed() {
            root.before = root.told;
        }
        for page in &touched.pages {
            let sequence = page.plain_sequence();
            let deleted = &self.root(stream).deleted;
            if page.is_tombstone() {
                deleted.fetch_max(sequence + 1, Ordering::Relaxed);
                self.passed(stream, sequence);
            } else if sequence < deleted.load(Ordering::Relaxed) {
                continue;
            }
            if self.kept + page.size() <= KEPT {
                self.kept += page.size();
                let again = self.root(stream).pages.insert(sequence, Arc::clone(page));
                self.kept -= again.map_or(0, |page| page.size());
            }
        }
    }

    /// The events of `stream` below `position` are not to be given from here any
    /// more: the handler is past them, or nobody is told of them again, or the
    /// store has to say whether they are there.
    pub(super) fn passed(&mut self, stream: &StreamKey, position: u64) {
        let root = self.root(stream);
        let ahead = root.pages.split_off(&position);
        let passed = std::mem::replace(&mut root.pages, ahead);
        self.kept -= passed.values().map(|page| page.size()).sum::<usize>();
    }

    /// The handler stands at `position` of `stream`, and is to be given what
    /// follows: the first event that waits there, if one does, and whether
    /// somebody told of the stream who is to have it read to its end. An event a
    /// purge deleted is not missing: its tombstone stands for it.
    pub(super) fn waiting(&mut self, stream: &StreamKey, position: u64) -> (Option<u64>, bool) {
        self.passed(stream, position);
        let root = self.root(stream);
        let first = root.pages.first_key_value();
        let first = first.map(|(sequence, page)| match page.is_tombstone() {
            true => position,
            false => *sequence,
        });
        (first, root.tickets.contains_key(&UNNUMBERED))
    }

    /// The events of `stream` that wait from `next` on, each following the one
    /// before it, at most `most`. They are kept: an attempt may fail.
    pub(super) fn run(&mut self, stream: &StreamKey, mut next: u64, most: usize) -> Vec<Page> {
        let waiting = self.root(stream).pages.range(next..).take(most);
        let run = waiting.map_while(|(sequence, page)| {
            let follows = *sequence == next || page.is_tombstone();
            next = sequence + 1;
            follows.then(|| Page::clone(page))
        });
        run.collect()
    }

    /// Nothing that waits for `stream` is needed soon: its events are dropped, and
    /// are read if they are given after all. The highest head told of before the step's write began: one told of
    /// since is nobody's to let go.
    pub(super) fn let_go(&mut self, stream: &StreamKey) -> u64 {
        self.passed(stream, u64::MAX);
        self.root(stream).before
    }

    /// A message came: `stream` has events up to `head`. Its `ticket` is kept,
    /// in place of the one of an earlier delivery.
    pub(super) fn came(&mut self, stream: &StreamKey, head: u64, ticket: T) {
        let root = self.root(stream);
        let head = match head {
            0 => UNNUMBERED,
            head => head,
        };
        // One that waited when the turn began is the turn's, sent again or not;
        // which is not known of one that names no event.
        let again = head != UNNUMBERED && root.tickets.contains_key(&head);
        let tickets = match root.running && !again {
            true => &mut root.since,
            false => &mut root.tickets,
        };
        tickets.insert(head, ticket);
    }

    /// `caller` waits to hear of the events of `stream` below `head`.
    pub(super) fn called(&mut self, stream: &StreamKey, head: u64, caller: Caller) {
        let root = self.root(stream);
        root.callers.retain(|(_, caller, _)| !caller.is_canceled());
        root.callers.push((head, caller, root.running));
    }

    /// An instance has `stream` from now on.
    pub(super) fn begin(&mut self, stream: &StreamKey) {
        let root = self.root(stream);
        root.running = true;
        // Its own notice brings those that wait now this turn, and no other.
        root.callers
            .iter_mut()
            .for_each(|(.., since)| *since = false);
        let since = std::mem::take(&mut root.since);
        root.tickets.extend(since);
    }

    /// A step on `stream` begins. Its events go up to what is given at least: what
    /// was told of while the one before it was writing is before this one's write.
    /// Closed, what is given beside it says that the step's write has begun; the
    /// last says how far the stream is deleted.
    pub(super) fn steps(&mut self, stream: &StreamKey) -> (u64, Cancellation, Arc<AtomicU64>) {
        let root = self.root(stream);
        root.writing = Cancellation::default();
        root.before = root.told;
        (root.before, root.writing.clone(), Arc::clone(&root.deleted))
    }

    /// The turn on `stream` ended so. The tickets to answer now. What no later
    /// turn is to give is dropped: a stream at rest may never have another.
    pub(super) fn end(&mut self, stream: &StreamKey, how: &Ended) -> Vec<T> {
        if let Ended::At { next, .. } = how {
            self.passed(stream, *next);
        }
        let root = self.root(stream);
        let waiting = match how {
            Ended::At { next, end } => {
                let whole = root.tickets.remove(&UNNUMBERED);
                let since = std::mem::take(&mut root.since);
                root.tickets.extend(since);
                let mut waiting = root.tickets.split_off(&(next + 1));
                // Nobody looked, or there is more: it waits on.
                let ended = end.is_some_and(|end| *next >= end);
                match (whole, ended) {
                    (Some(whole), true) => root.tickets.extend([(UNNUMBERED, whole)]),
                    (Some(whole), false) => drop(waiting.entry(UNNUMBERED).or_insert(whole)),
                    (None, _) => {}
                }
                waiting
            }
            Ended::Stopped { .. } | Ended::Paused { .. } | Ended::Away { .. } => BTreeMap::new(),
        };
        let answered = std::mem::replace(&mut root.tickets, waiting);
        self.dropped(stream);
        answered.into_values().collect()
    }

    /// The turn on `stream` did not end: nobody knows what it did, and every
    /// message waits for the next.
    pub(super) fn dropped(&mut self, stream: &StreamKey) {
        let root = self.root(stream);
        root.running = false;
        root.writing = Cancellation::default();
        self.settle(stream);
    }

    /// The callers of `stream` that a turn which ended so answers, and what
    /// with. One whose events are not all handled waits for the next, and so does
    /// one that told, during the turn, of more than was let go with a failure.
    pub(super) fn heard(&mut self, stream: &StreamKey, how: &Ended) -> Vec<(Caller, Turned)> {
        let let_go = match how {
            Ended::Stopped { let_go, .. } => let_go.end,
            Ended::At { .. } | Ended::Paused { .. } | Ended::Away { .. } => u64::MAX,
        };
        let root = self.root(stream);
        let mut heard = Vec::new();
        for (head, caller, since) in std::mem::take(&mut root.callers) {
            match how.turned(head) {
                Turned::To { next } if next < head => root.callers.push((head, caller, false)),
                Turned::Stopped(_) if since && head > let_go => {
                    root.callers.push((head, caller, false));
                }
                turned => heard.push((caller, turned)),
            }
        }
        self.settle(stream);
        heard
    }

    /// A turn of `stream` stopped and let go of `let_go`, and nobody is told of
    /// those events again: any that came since go too, or they would stay for as
    /// long as the letter does. Whether a message or a caller waits for a turn.
    pub(super) fn stopped(&mut self, stream: &StreamKey, let_go: &Range<u64>) -> bool {
        self.passed(stream, let_go.end);
        self.settle(stream);
        self.roots.get(stream).is_some_and(Root::awaited)
    }

    /// Forget `stream` if nothing is kept of it.
    fn settle(&mut self, stream: &StreamKey) {
        let empty = self
            .roots
            .get(stream)
            .is_some_and(|root| !root.awaited() && root.pages.is_empty() && !root.running);
        if empty {
            self.roots.remove(stream);
        }
    }

    fn root(&mut self, stream: &StreamKey) -> &mut Root<T> {
        let root = self.roots.entry(stream.clone());
        root.or_insert_with(|| Root {
            tickets: BTreeMap::new(),
            since: BTreeMap::new(),
            callers: Vec::new(),
            pages: BTreeMap::new(),
            told: 0,
            before: 0,
            writing: Cancellation::default(),
            deleted: Arc::default(),
            running: false,
        })
    }
}

#[cfg(test)]
#[path = "roots.test.rs"]
mod tests;
