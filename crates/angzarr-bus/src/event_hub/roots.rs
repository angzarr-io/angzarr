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
//! ([`Roots::let_go`]). A stream at rest leaves nothing, but for one number where
//! its handler stands at an event it was handed ([`Roots::handing`]).
//!
//! **A save may be told of that never landed**: its caller left, and nobody knows how
//! it ended. It is remembered from its first event on ([`Roots::told`]) until the
//! handler is past it, or the store ends within it, which says that another save has
//! its place ([`Roots::goes_to`]).
//!
//! It holds one rule for the messages, [`Answer::Done`]'s: the position past the
//! event is saved, or the dead letter of an event before it is. So while an instance has a
//! stream its messages wait, and how the turn ended says which are answered
//! ([`Roots::end`]). One that comes during the turn waits for the next, which
//! being told of the stream brings: the dead letter may be gone by then, and a
//! crash before the message's own event would leave nothing that brings it.
//!
//! A message that does not say its head ([`Notice::head`](super::Notice::head))
//! stands for all its stream has: it is answered by a turn that began after it
//! came and reached the end of the store.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use angzarr_ports::{tombstone, Touched};
use angzarr_proto::v1::EventPage;

use super::reader::Ended;
use super::StreamKey;
use crate::component::Cancellation;

/// The bytes of events ([`EventPage::size`]) kept for a handler, of all its streams
/// together. An event that comes past it is dropped, and read from the store in
/// its turn.
const KEPT: usize = 1 << 20;

/// Where the ticket of a message that does not say its head is kept: after every
/// one that does.
const UNNUMBERED: u64 = u64::MAX;

/// One stream.
struct Root<T> {
    /// Each message not answered, by the head it told of: the ticket of its
    /// last delivery.
    tickets: BTreeMap<u64, T>,
    /// Those that first came while an instance has the stream.
    since: BTreeMap<u64, T>,
    /// The events that came and that the position, as it was last read, is not
    /// past, by sequence.
    pages: BTreeMap<u64, Arc<EventPage>>,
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
    /// Whether a message waits.
    fn awaited(&self) -> bool {
        !self.tickets.is_empty() || !self.since.is_empty()
    }
}

/// A save told of whose last events did not come: there was no room for them, or they
/// may not be stored.
struct Unseen {
    /// From its first event to its head.
    save: Range<u64>,
    /// The store was read since it was last told of, and has another in its place.
    failed: bool,
}

/// See the module.
pub(super) struct Roots<T> {
    roots: HashMap<StreamKey, Root<T>>,
    /// The bytes of the pages kept.
    kept: usize,
    /// One past the last event that the handler was handed of a stream, for as
    /// long as its position is not known to be past it ([`Roots::handing`]).
    handed: HashMap<StreamKey, u64>,
    /// Of each stream the one that goes furthest.
    unseen: HashMap<StreamKey, Unseen>,
}

impl<T> Roots<T> {
    pub(super) fn new() -> Roots<T> {
        Roots {
            roots: HashMap::new(),
            kept: 0,
            handed: HashMap::new(),
            unseen: HashMap::new(),
        }
    }

    /// `stream` was told of: the events it brings are kept, as far as there is
    /// room. A purge's tombstone stands for every event before it, those that come
    /// after it too.
    pub(super) fn told(&mut self, stream: &StreamKey, touched: &Touched) {
        self.claimed(stream, touched);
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
            if tombstone::is(page) {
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

    /// `touched` is remembered if the last of the events that it says were written did
    /// not come, unless one that goes further is.
    fn claimed(&mut self, stream: &StreamKey, touched: &Touched) {
        let Touched { from, head, .. } = *touched;
        let came = (touched.pages.last()).map_or(from, |page| page.plain_sequence() + 1);
        if came >= head {
            return;
        }
        let unseen = self.unseen.entry(stream.clone()).or_insert(Unseen {
            save: from..head,
            failed: false,
        });
        unseen.failed = false;
        if (unseen.save.end, from) < (head, unseen.save.start) {
            unseen.save = from..head;
        }
    }

    /// How far `stream` goes, which was `told` to go there and which a read found to
    /// `end`. A save lands whole or not at all, and is told of once it has ended: a
    /// store that ends within one has another in its place, and goes to `end`. One
    /// that ends where the save was to begin says nothing yet.
    pub(super) fn goes_to(&mut self, stream: &StreamKey, told: u64, end: u64) -> u64 {
        let Some(Unseen { save, failed }) = self.unseen.get_mut(stream) else {
            return told;
        };
        *failed = save.start < end && end < save.end && told <= save.end;
        if !*failed {
            return told;
        }
        let root = self.root(stream);
        // Saves told of since then came with their events.
        let last = root.pages.last_key_value();
        root.told = last.map_or(end, |(sequence, _)| end.max(sequence + 1));
        end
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
        self.stands(stream, position);
        let root = self.root(stream);
        let first = root.pages.first_key_value();
        let first = first.map(|(sequence, page)| match tombstone::is(page) {
            true => position,
            false => *sequence,
        });
        (first, root.tickets.contains_key(&UNNUMBERED))
    }

    /// The handler is about to be handed `events` of `stream`: whether it has been
    /// handed the first of them before. That is remembered for as long as it is
    /// not past them, though nothing else is kept of the stream: they may come
    /// again from anywhere. So it is one number for each stream that holds it
    /// up, a dead letter's among them.
    pub(super) fn handing(&mut self, stream: &StreamKey, events: Range<u64>) -> bool {
        let handed = self.handed.entry(stream.clone()).or_default();
        let before = events.start < *handed;
        *handed = events.end.max(*handed);
        before
    }

    /// The handler stands at `position` of `stream`: nothing that it was handed
    /// before it is given again, and a save that ends there has all landed.
    fn stands(&mut self, stream: &StreamKey, position: u64) {
        self.settled(stream, |unseen| unseen.save.end <= position);
        if self
            .handed
            .get(stream)
            .is_some_and(|handed| *handed <= position)
        {
            self.handed.remove(stream);
        }
    }

    /// The save told of on `stream` is forgotten if it `is` over.
    fn settled(&mut self, stream: &StreamKey, is: impl FnOnce(&Unseen) -> bool) {
        if self.unseen.get(stream).is_some_and(is) {
            self.unseen.remove(stream);
        }
    }

    /// The events of `stream` that wait from `next` on, each following the one
    /// before it, at most `most`. They are kept: an attempt may fail.
    pub(super) fn run(&mut self, stream: &StreamKey, mut next: u64, most: usize) -> Vec<EventPage> {
        let waiting = self.root(stream).pages.range(next..).take(most);
        let run = waiting.map_while(|(sequence, page)| {
            let follows = *sequence == next || tombstone::is(page);
            next = sequence + 1;
            follows.then(|| EventPage::clone(page))
        });
        run.collect()
    }

    /// Nothing that waits for `stream` is needed soon: its events are dropped, and
    /// are read if they are given after all. The highest head told of before the
    /// step's write began: one told of since is nobody's to let go.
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

    /// An instance has `stream` from now on.
    pub(super) fn begin(&mut self, stream: &StreamKey) {
        let root = self.root(stream);
        root.running = true;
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
        match how {
            Ended::At { next, end } => {
                self.passed(stream, *next);
                self.stands(stream, *next);
                self.settled(stream, |unseen| unseen.failed && *end == Some(*next));
            }
            Ended::Stopped { let_go, .. } => {
                self.settled(stream, |unseen| unseen.save.end <= let_go.end);
            }
            Ended::Paused { .. } => self.settled(stream, |_| true),
            Ended::Away { .. } => {}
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

    /// A turn of `stream` stopped and let go of `let_go`, and nobody is told of
    /// those events again: any that came since go too, or they would stay for as
    /// long as the dead letter does. Whether a message waits for a turn.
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
