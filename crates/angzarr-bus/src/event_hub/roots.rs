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
//! **The traces of the events** are kept as the events are, but for want of room: an
//! event that is read stands in the trace of the first that came after it
//! ([`Causes`]).
//!
//! It holds one rule for the messages, [`Answer::Done`]'s: the position past the
//! event is saved. So while an instance has a stream its messages wait, and how the
//! turn ended says which are done; a turn that handled nothing sends all of them
//! back ([`Roots::end`]). Of a stream that is held it remembers when the next try is due: a
//! message that comes sooner is given back at once, and keeps no place among those that
//! its feed may hold ([`Roots::pause`]). An event that is new has the stream tried at
//! once ([`Roots::wakes`]): one past all that was told of by the last try, in a message
//! that no copy was brought before ([`Notice::redelivered`]). Once this copy leaves its
//! broker, the messages of
//! no stream are kept but of one that an instance has ([`Roots::leave`]).
//!
//! [`Notice::redelivered`]: super::Notice::redelivered

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::trace::Causes;
use angzarr_ports::{tombstone, SignedDuration, StoredInstant as _, Timestamp, Touched};
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::EventPage;

use super::reader::{Ended, Why};
use super::traces::Trace;
use super::StreamKey;
use crate::component::Cancellation;
use crate::retry::Failures;

/// The bytes of events ([`EventPage::size`]) kept for a handler, of all its streams
/// together. An event that comes past it is dropped, and read from the store in
/// its turn.
const KEPT: usize = 1 << 20;

/// A stream that is held, for its next try. Lost with the process, it costs one try.
struct Pause {
    /// The furthest head that was told of by then: an event past it is new, unless its
    /// message was brought before.
    head: u64,
    /// Where the handler stood, if that is known: past it, the stream goes on.
    at: Option<u64>,
    /// The tries that failed, and when the next is due.
    failures: Failures,
    /// How long a broker is asked to wait meanwhile.
    later: SignedDuration,
    /// Where the last try crashed, or another copy is at work on it, a new event waits as
    /// well.
    why: Why,
    /// When the event at which it waits was recorded, if that is known.
    since: Option<Timestamp>,
    /// The furthest head that a broker's message told of while the stream waits. None is
    /// answered done before the handler is past it, so the broker has it, or another copy.
    brought: u64,
}

/// The messages of one event that wait for their answer: more than one of an event that is
/// on the broker twice, or whose message was brought again.
struct Messages<T> {
    tickets: Vec<T>,
    /// They are none too many, whatever becomes of the event: the handler was handed that
    /// while they waited, or this copy had asked for one again.
    needed: bool,
}

impl<T> Default for Messages<T> {
    fn default() -> Self {
        Messages {
            tickets: Vec::new(),
            needed: false,
        }
    }
}

/// What a turn's end says of the messages that it settles.
#[derive(Debug, PartialEq)]
pub(super) struct Settled<T> {
    /// The tickets to answer now.
    pub(super) answered: Vec<T>,
    /// The events, by sequence, of those that were not needed ([`Handler::skipped`]).
    ///
    /// [`Handler::skipped`]: super::Handler::skipped
    pub(super) skipped: Vec<u64>,
}

/// One stream.
struct Root<T> {
    /// The messages not answered, by the head they told of.
    tickets: BTreeMap<u64, Messages<T>>,
    /// The events that came and that the position, as it was last read, is not
    /// past, by sequence.
    pages: BTreeMap<u64, Arc<EventPage>>,
    /// The traces that the events came in, from where the handler stands on.
    causes: Causes,
    /// The highest head an event was written to, as far as was told.
    told: u64,
    /// The same, as far as was told before the step's write began.
    before: u64,
    /// How far it is owed, as the turn was told: past its end, perhaps.
    owed: u64,
    /// Closed once the turn's write has begun ([`Book::mark`](super::Book)).
    writing: Cancellation,
    /// Past the newest tombstone that was told of, which a step reads as its write
    /// begins ([`Book::mark`](super::Book)).
    deleted: Arc<AtomicU64>,
    /// An instance has it.
    running: bool,
    /// When the first event that the instance has in hand was recorded.
    in_hand: Option<Timestamp>,
}

impl<T> Root<T> {
    /// How far it was told of, by a message or otherwise.
    fn told_of(&self) -> u64 {
        let last = self.tickets.last_key_value();
        let last = last.map_or(0, |(head, _)| *head);
        last.max(self.told).max(self.owed)
    }

    /// Whether nothing is kept of it, and nobody has it.
    fn is_empty(&self) -> bool {
        let kept = self.tickets.is_empty() && self.pages.is_empty() && self.causes.is_empty();
        kept && !self.running
    }
}

/// When the event in `page` was recorded.
fn recorded(page: &EventPage) -> Option<Timestamp> {
    let recorded = page.meta.as_ref()?.recorded_at.as_ref()?;
    Some(recorded.nearest())
}

/// The messages given back, of each stream by the head they told of, with how many there were:
/// a broker brings them about when it was asked to, and what came of their events meanwhile
/// makes them no messages too many. They are kept in two lots, and the older is dropped as a
/// whole: to look at each would take longer with every stream that is held, under the lock
/// that all streams share.
#[derive(Default)]
struct GivenBack {
    lots: [HashMap<StreamKey, BTreeMap<u64, usize>>; 2],
    /// When the newer lot began.
    began: Duration,
}

impl GivenBack {
    fn add(&mut self, stream: &StreamKey, head: u64) {
        let heads = self.lots[0].entry(stream.clone()).or_default();
        *heads.entry(head).or_default() += 1;
    }

    /// Whether one of `stream` that told of `head` was given back, which it is no more.
    fn take(&mut self, stream: &StreamKey, head: u64) -> bool {
        self.lots.iter_mut().any(|lot| {
            let Some(heads) = lot.get_mut(stream) else {
                return false;
            };
            let Some(messages) = heads.get_mut(&head) else {
                return false;
            };
            *messages -= 1;
            if *messages == 0 {
                heads.remove(&head);
            }
            if heads.is_empty() {
                lot.remove(stream);
            }
            true
        })
    }

    /// The furthest head that one of `stream` told of; 0, if none was given back.
    fn last(&self, stream: &StreamKey) -> u64 {
        let heads = self.lots.iter().filter_map(|lot| lot.get(stream));
        let last = heads.filter_map(|heads| heads.last_key_value());
        last.map(|(head, _)| *head).max().unwrap_or(0)
    }

    /// Forgets those that were given back `long` before `now`, and twice that at the latest.
    /// One that comes later is taken for one too many.
    fn forgets(&mut self, now: Duration, long: Duration) {
        let old = now.saturating_sub(self.began);
        if old >= long {
            let newer = std::mem::take(&mut self.lots[0]);
            self.lots[1] = match old < long.saturating_mul(2) {
                true => newer,
                false => HashMap::new(),
            };
            self.began = now;
        }
    }
}

/// See the module.
pub(super) struct Roots<T> {
    roots: HashMap<StreamKey, Root<T>>,
    /// The bytes of the pages kept.
    kept: usize,
    /// One past the last event that the handler was handed of a stream, for as
    /// long as its position is not known to be past it ([`Roots::handing`]).
    handed: HashMap<StreamKey, u64>,
    /// Each stream that is held.
    pauses: HashMap<StreamKey, Pause>,
    /// The messages that were given back.
    given_back: GivenBack,
    /// A broker brings the events ([`Roots::is_a_brokers`]).
    brokered: bool,
    /// None is taken of the broker any more ([`Roots::leave`]): the streams whose
    /// messages went back to it, those that another copy is at, and those held here that the
    /// broker has all of.
    left: Option<HashSet<StreamKey>>,
}

impl<T> Roots<T> {
    pub(super) fn new() -> Roots<T> {
        Roots {
            roots: HashMap::new(),
            kept: 0,
            handed: HashMap::new(),
            pauses: HashMap::new(),
            given_back: GivenBack::default(),
            brokered: false,
            left: None,
        }
    }

    /// `stream` was told of: the events it brings are kept, as far as there is
    /// room. A delete's tombstone stands for every event before it, those that come
    /// after it too.
    pub(super) fn told(&mut self, stream: &StreamKey, touched: &Touched) {
        let brings = !(touched.pages.is_empty() && touched.causes.is_empty());
        if !brings && !self.roots.contains_key(stream) {
            return;
        }
        let root = self.root(stream);
        let waiting = root.pages.last_key_value();
        let waiting = waiting.map_or(0, |(sequence, _)| sequence + 1);
        root.causes.add_after(waiting, &touched.causes);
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
    /// follows: the first event that waits there, if one does. An event a
    /// delete removed is not missing: its tombstone stands for it.
    pub(super) fn waiting(&mut self, stream: &StreamKey, position: u64) -> Option<u64> {
        self.passed(stream, position);
        self.stands(stream, position);
        let first = self.root(stream).pages.first_key_value();
        first.map(|(sequence, page)| match tombstone::is(page) {
            true => position,
            false => *sequence,
        })
    }

    /// A broker brings the events from here on: its feed is attached, or a message of
    /// it came.
    pub(super) fn is_a_brokers(&mut self) {
        self.brokered = true;
    }

    /// The newest tombstone of `stream` that was told of, by its sequence.
    pub(super) fn deleted(&mut self, stream: &StreamKey) -> Option<u64> {
        self.root(stream)
            .deleted
            .load(Ordering::Relaxed)
            .checked_sub(1)
    }

    /// What follows on `stream` up to `end` is handled for who stands in `trace`, as far
    /// as nobody told of it in one of its own.
    pub(super) fn goes_on(&mut self, stream: &StreamKey, end: u64, trace: Trace) {
        if let Some(trace) = trace {
            let causes = &mut self.root(stream).causes;
            if causes.end_of(end.saturating_sub(1)) != Some(end) {
                causes.told(end, trace);
            }
        }
    }

    /// Whether a broker brings the events ([`Roots::is_a_brokers`]).
    pub(super) fn is_brokered(&self) -> bool {
        self.brokered
    }

    /// The handler is about to be handed `events` of `stream`: whether it may have been
    /// handed the first of them before. Of a broker's event that is always so: another
    /// copy may have had it, and nothing is remembered. What a hub with no broker handed
    /// is remembered for as long as it is not past them, though nothing else is kept of
    /// the stream: they may come again from anywhere. So it is one number for each
    /// stream that holds it up, a dead letter's among them.
    ///
    /// What messages wait for these, or for an event since `position` that a delete removed
    /// before them, are needed ones.
    pub(super) fn handing(
        &mut self,
        stream: &StreamKey,
        position: u64,
        events: Range<u64>,
    ) -> bool {
        if self.brokered {
            let heads = position.saturating_add(1)..=events.end;
            let tickets = self.root(stream).tickets.range_mut(heads);
            tickets.for_each(|(_, waits)| waits.needed = true);
            return true;
        }
        let handed = self.handed.entry(stream.clone()).or_default();
        let before = events.start < *handed;
        *handed = events.end.max(*handed);
        before
    }

    /// The handler stands at `position` of `stream`: nothing that it was handed
    /// before it is given again.
    fn stands(&mut self, stream: &StreamKey, position: u64) {
        if self
            .handed
            .get(stream)
            .is_some_and(|handed| *handed <= position)
        {
            self.handed.remove(stream);
        }
        if let Some(root) = self.roots.get_mut(stream) {
            root.causes.passed(position);
        }
    }

    /// The traces of `stream`'s events from `position` on, as far as any is known.
    pub(super) fn causes(&self, stream: &StreamKey) -> Causes {
        let root = self.roots.get(stream);
        root.map(|root| root.causes.clone()).unwrap_or_default()
    }

    /// The event of `stream` at `sequence`, if it waits here.
    pub(super) fn kept(&self, stream: &StreamKey, sequence: u64) -> Option<Arc<EventPage>> {
        self.roots.get(stream)?.pages.get(&sequence).cloned()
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
        let root = self.root(stream);
        root.causes.passed(root.before);
        root.before
    }

    /// A broker's message came: `stream` has events up to `head`; `redelivered`, that is
    /// nothing new.
    /// Its `ticket` is kept beside any that came before it for the same event: whether that
    /// is one message too many, for it was not asked for again.
    pub(super) fn came(
        &mut self,
        stream: &StreamKey,
        (head, redelivered): (u64, bool),
        ticket: T,
    ) -> bool {
        self.is_a_brokers();
        let asked_for = self.is_back(stream, head);
        let waits = self.root(stream).tickets.entry(head).or_default();
        let is_another = !waits.tickets.is_empty();
        waits.tickets.push(ticket);
        waits.needed |= asked_for;
        self.brings(stream, head);
        if redelivered {
            self.knows(stream, head);
        }
        is_another && !asked_for
    }

    /// One message of `stream` that told of `head` is given back.
    pub(super) fn gives_back(&mut self, stream: &StreamKey, head: u64) {
        self.given_back.add(stream, head);
        self.brings(stream, head);
        self.knows(stream, head);
    }

    /// An event of `stream`, if that is held, is no new one up to `head`.
    fn knows(&mut self, stream: &StreamKey, head: u64) {
        if let Some(pause) = self.pauses.get_mut(stream) {
            pause.head = pause.head.max(head);
        }
    }

    /// The broker has a message of `stream` that told of `head`, or this copy has.
    fn brings(&mut self, stream: &StreamKey, head: u64) {
        if let Some(pause) = self.pauses.get_mut(stream) {
            pause.brought = pause.brought.max(head);
        }
    }

    /// Whether a broker brought what `stream`, which waits, is owed up to `head`, and
    /// brings it again to whoever is there.
    pub(super) fn is_brought(&self, stream: &StreamKey, head: u64) -> bool {
        let paused = self.pauses.get(stream).map_or(0, |pause| pause.brought);
        let tickets = self.roots.get(stream).map(|root| &root.tickets);
        let last = tickets.and_then(BTreeMap::last_key_value);
        head <= last.map_or(0, |(head, _)| *head).max(paused)
    }

    /// Whether a message of `stream` that told of `head` was given back, which it is no
    /// more.
    pub(super) fn is_back(&mut self, stream: &StreamKey, head: u64) -> bool {
        self.given_back.take(stream, head)
    }

    /// This copy takes no message any more, and begins with none that waits: the
    /// tickets of those, for another copy. And the streams that are held here, and that
    /// another copy has, or the broker: this one waits no longer. How far each is owed is
    /// the component's to say, as it hands it ([`Roots::is_left`]).
    pub(super) fn leave(&mut self) -> (Vec<T>, Vec<StreamKey>) {
        self.left.get_or_insert_default();
        let is_anothers = |stream: &&StreamKey| {
            let pause = &self.pauses[*stream];
            pause.why == Why::Elsewhere || pause.brought > 0
        };
        let runs = |stream: &StreamKey| self.roots.get(stream).is_some_and(|root| root.running);
        let held: Vec<StreamKey> = (self.pauses.keys().filter(is_anothers))
            .filter(|stream| !runs(stream))
            .cloned()
            .collect();
        for stream in &held {
            self.leaves_to_another(stream);
        }
        let streams: Vec<StreamKey> = self.roots.keys().cloned().collect();
        let tickets = streams.iter().flat_map(|stream| self.unbegun(stream));
        (tickets.collect(), held)
    }

    /// Another copy is at work on `stream`, or is to be brought it: whether it is left to
    /// that, as it is once this one leaves.
    pub(super) fn leaves_to_another(&mut self, stream: &StreamKey) -> bool {
        let left = self.left.as_mut();
        left.map(|left| left.insert(stream.clone())).is_some()
    }

    /// Whether `stream`, owed up to `head`, is not this copy's to hand any more. One that is
    /// held for a failure, and owed further than the broker brought it, is taken back: nobody
    /// else is told of the rest.
    pub(super) fn is_left(&mut self, stream: &StreamKey, head: u64) -> bool {
        let fails = (self.pauses.get(stream)).is_some_and(|pause| pause.why != Why::Elsewhere);
        if fails && !self.is_brought(stream, head) {
            if let Some(left) = &mut self.left {
                left.remove(stream);
            }
        }
        self.has_left(stream)
    }

    /// Whether this copy leaves its broker ([`Roots::leave`]).
    pub(super) fn leaves(&self) -> bool {
        self.left.is_some()
    }

    /// Whether what `stream` is owed went back to the broker, which brings all of it to
    /// another copy, or one is at it already.
    pub(super) fn has_left(&self, stream: &StreamKey) -> bool {
        (self.left.as_ref()).is_some_and(|left| left.contains(stream))
    }

    /// If this copy leaves and no instance has `stream`: the tickets that wait there, and
    /// the stream is left with them.
    pub(super) fn unbegun(&mut self, stream: &StreamKey) -> Vec<T> {
        let waits = |root: &Root<T>| !root.running && !root.tickets.is_empty();
        let waits = self.roots.get(stream).is_some_and(waits);
        let Some(left) = self.left.as_mut().filter(|_| waits) else {
            return Vec::new();
        };
        left.insert(stream.clone());
        self.passed(stream, u64::MAX);
        let root = self.root(stream);
        root.causes = Causes::default();
        let tickets = std::mem::take(&mut root.tickets);
        self.settle(stream);
        tickets.into_values().flat_map(|one| one.tickets).collect()
    }

    /// Whether a broker's message of `stream`, which has events up to `head`, is given back
    /// at `now`, and for how long: the stream waits for its next try, and this has it tried
    /// no sooner, being `redelivered` or told of before ([`Roots::wakes`]).
    pub(super) fn waits(
        &self,
        stream: &StreamKey,
        (head, redelivered): (u64, bool),
        now: Duration,
    ) -> Option<SignedDuration> {
        let pause = self
            .pauses
            .get(stream)
            .filter(|pause| pause.failures.due > now)?;
        (redelivered || !self.wakes(stream, head)).then_some(pause.later)
    }

    /// Whether `stream` is held, and to be tried at once for an event that was told of up to
    /// `head`: it is new, and the last try neither crashed nor found another copy there.
    pub(super) fn wakes(&self, stream: &StreamKey, head: u64) -> bool {
        let is_new =
            |pause: &Pause| matches!(pause.why, Why::Away | Why::NeedAway) && head > pause.head;
        self.pauses.get(stream).is_some_and(is_new)
    }

    /// The tries of `stream` that failed in a row, now that the handler stands `at`: none,
    /// where it has got on since.
    pub(super) fn failures(&self, stream: &StreamKey, at: Option<u64>) -> Failures {
        let stands = |pause: &&Pause| at.is_none() || pause.at.is_none() || pause.at == at;
        let pause = self.pauses.get(stream).filter(stands);
        pause.map_or_else(Failures::default, |pause| pause.failures)
    }

    /// A turn on `stream` ended so at `now`: held, if what it needs is away. A turn that
    /// handled nothing, a caller's whose event was handled before, changes nothing.
    fn rests(&mut self, stream: &StreamKey, how: &Ended, now: Duration) {
        let before = self.pauses.remove(stream);
        // Nothing was handed where even the position could not be read.
        let since = (self.roots.get(stream).and_then(|root| root.in_hand))
            .or_else(|| before.as_ref().and_then(|pause| pause.since));
        let pause = match how {
            Ended::Away {
                at,
                failures,
                after,
                later,
                why,
                ..
            } => {
                let back = self.given_back.last(stream);
                let (head, brought) = before.map_or((0, back), |it| (it.head, it.brought));
                let told = self.roots.get(stream).map_or(0, Root::told_of);
                Some(Pause {
                    head: head.max(told),
                    at: *at,
                    failures: Failures {
                        row: *failures,
                        due: now.saturating_add(TimeLimit::from(*after).into()),
                    },
                    later: *later,
                    why: *why,
                    since,
                    brought,
                })
            }
            Ended::At { next, .. } => before.filter(|pause| pause.at.is_some_and(|at| *next <= at)),
            Ended::Stopped { .. } | Ended::Paused { .. } => None,
        };
        if let Some(pause) = pause {
            self.pauses.insert(stream.clone(), pause);
        }
    }

    /// An instance has `stream` from now on, as it is owed up to `head`.
    pub(super) fn begin(&mut self, stream: &StreamKey, head: u64) {
        let root = self.root(stream);
        (root.running, root.owed) = (true, head);
    }

    /// A step on `stream` begins. Its events go up to what is given at least: what
    /// was told of while the one before it was writing is before this one's write, and so
    /// is a message that came then.
    /// Closed, what is given beside it says that the step's write has begun; the
    /// last says how far the stream is deleted.
    pub(super) fn steps(&mut self, stream: &StreamKey) -> (u64, Cancellation, Arc<AtomicU64>) {
        let root = self.root(stream);
        root.writing = Cancellation::default();
        root.before = root.told;
        (root.before, root.writing.clone(), Arc::clone(&root.deleted))
    }

    /// The turn on `stream` ended so at `now`. What of its messages is settled, those that
    /// are not done to come again `later`. What no later turn is to give is dropped:
    /// a stream at rest may never have another.
    pub(super) fn end(
        &mut self,
        stream: &StreamKey,
        how: &Ended,
        now: Duration,
        later: Duration,
    ) -> Settled<T> {
        self.given_back.forgets(now, later.saturating_mul(2));
        self.rests(stream, how, now);
        if let Ended::At { next, .. } = how {
            self.passed(stream, *next);
            self.stands(stream, *next);
        }
        let root = self.root(stream);
        if matches!(how, Ended::Paused { .. }) {
            // Once it is resumed the stream's next event has it read.
            root.causes = Causes::default();
        }
        let waiting = match how {
            Ended::At { next, .. } => root.tickets.split_off(&(next + 1)),
            Ended::Stopped { .. } | Ended::Paused { .. } | Ended::Away { .. } => BTreeMap::new(),
        };
        let settled = std::mem::replace(&mut root.tickets, waiting);
        self.dropped(stream);
        let skipped = match how {
            Ended::At { .. } => (settled.iter())
                .filter(|(_, message)| !message.needed)
                .map(|(head, _)| head.saturating_sub(1))
                .collect(),
            _ => {
                let each = (settled.iter())
                    .flat_map(|(head, one)| std::iter::repeat_n(*head, one.tickets.len()));
                each.for_each(|head| self.gives_back(stream, head));
                Vec::new()
            }
        };
        let answered = settled.into_values().flat_map(|one| one.tickets).collect();
        Settled { answered, skipped }
    }

    /// The handler is handed `page` of `stream`, and what follows it.
    pub(super) fn has_in_hand(&mut self, stream: &StreamKey, page: Option<&EventPage>) {
        self.root(stream).in_hand = page.and_then(recorded);
    }

    /// Of the events that a broker brought and that are not handled, those of the streams
    /// that are held among them, when the oldest was recorded. None, where no broker brings
    /// them: what waits then is in the store. Of an event that was dropped for want of room
    /// nothing is known until its turn comes.
    pub(super) fn oldest(&self) -> Option<Timestamp> {
        let first = |root: &Root<T>| root.pages.values().next().and_then(|page| recorded(page));
        let here = self.roots.values();
        let here = here.flat_map(|root| [root.in_hand, first(root)]);
        let held = self.pauses.values().map(|pause| pause.since);
        let all = here.chain(held).flatten();
        all.min().filter(|_| self.brokered)
    }

    /// The turn on `stream` did not end: nobody knows what it did, and every
    /// message waits for the next.
    pub(super) fn dropped(&mut self, stream: &StreamKey) {
        let root = self.root(stream);
        root.running = false;
        root.in_hand = None;
        root.writing = Cancellation::default();
        self.settle(stream);
    }

    /// A turn of `stream` stopped and let go of `let_go`, and nobody is told of
    /// those events again: any that came since go too, or they would stay for as
    /// long as the dead letter does. Whether a message waits for a turn.
    pub(super) fn stopped(&mut self, stream: &StreamKey, let_go: &Range<u64>) -> bool {
        self.passed(stream, let_go.end);
        self.root(stream).causes.passed(let_go.end);
        self.settle(stream);
        self.roots
            .get(stream)
            .is_some_and(|root| !root.tickets.is_empty())
    }

    /// Forget `stream` if nothing is kept of it.
    fn settle(&mut self, stream: &StreamKey) {
        let empty = self.roots.get(stream).is_some_and(Root::is_empty);
        if empty {
            self.roots.remove(stream);
        }
    }

    fn root(&mut self, stream: &StreamKey) -> &mut Root<T> {
        let root = self.roots.entry(stream.clone());
        root.or_insert_with(|| Root {
            tickets: BTreeMap::new(),
            pages: BTreeMap::new(),
            causes: Causes::default(),
            told: 0,
            owed: 0,
            before: 0,
            writing: Cancellation::default(),
            deleted: Arc::default(),
            running: false,
            in_hand: None,
        })
    }
}

#[cfg(test)]
#[path = "roots.test.rs"]
mod tests;
