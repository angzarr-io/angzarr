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
//! back ([`Roots::end`]). After such a turn it remembers when the next try is due: a
//! message that comes sooner is given back at once, and keeps no place among those that
//! its feed may hold ([`Roots::pause`]), unless it tells of an event that is new: one past
//! all that a turn here let go of, in a message that no copy was brought before
//! ([`Notice::redelivered`]). What else tells of the stream meanwhile makes no turn either
//! ([`Roots::is_early`]). Once this copy leaves its broker, the messages of
//! no stream are kept but of one that an instance has ([`Roots::leave`]).
//!
//! [`Notice::redelivered`]: super::Notice::redelivered

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::trace::Causes;
use angzarr_ports::{tombstone, StoredInstant as _, Timestamp, Touched};
use angzarr_proto::v1::EventPage;

use super::reader::Ended;
use super::traces::Trace;
use super::StreamKey;
use crate::component::Cancellation;

/// The bytes of events ([`EventPage::size`]) kept for a handler, of all its streams
/// together. An event that comes past it is dropped, and read from the store in
/// its turn.
const KEPT: usize = 1 << 20;

/// A stream that a broker keeps the events of, and that waits for its next try. Lost
/// with the process, it costs one try.
struct Pause {
    /// The furthest head let go by a turn that stopped, or told of by a message that had
    /// waited by then ([`Root::waited`]): an event past it is new, unless its message was
    /// brought before.
    head: u64,
    /// Where the handler stood, if that is known: past it, the stream goes on.
    at: Option<u64>,
    /// When the next try is due, by [`Time::steady`](angzarr_ports::Time::steady), and
    /// how long that was from when it was set.
    due: Duration,
    delay: Duration,
    /// What the handler needs is away, and the hub itself tries again when it is due.
    held: bool,
    /// Another copy is at work on it.
    elsewhere: bool,
    /// When the event at which it waits was recorded, if that is known.
    since: Option<Timestamp>,
    /// The furthest head that a broker's message told of while the stream waits. None is
    /// answered done before the handler is past it, so the broker has it, or another copy.
    brought: u64,
}

/// How a message is answered that comes while its stream waits for its next try.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Early {
    /// How long until then.
    pub(super) left: Duration,
    /// The stream is held: it is told of the event all the same, for that try.
    pub(super) held: bool,
}

impl Pause {
    /// What is left of it at `now`, the handler being at `next`. A turn that handled
    /// nothing, a caller's whose event was handled before, changes nothing.
    fn gone_on(self, next: u64, now: Duration) -> Option<Pause> {
        if self.at.is_some_and(|at| next <= at) {
            return Some(self);
        }
        let due = self.due.min(now);
        (next < self.head).then_some(Pause { due, ..self }.no_longer_held())
    }

    /// Nobody tries the stream again by himself when it is due.
    fn no_longer_held(self) -> Pause {
        Pause {
            held: false,
            elsewhere: false,
            ..self
        }
    }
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
    /// The furthest head told of by a message that is nothing new behind the turn: it was
    /// here before the last step's write began, or was brought again.
    waited: u64,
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

/// See the module.
pub(super) struct Roots<T> {
    roots: HashMap<StreamKey, Root<T>>,
    /// The bytes of the pages kept.
    kept: usize,
    /// One past the last event that the handler was handed of a stream, for as
    /// long as its position is not known to be past it ([`Roots::handing`]).
    handed: HashMap<StreamKey, u64>,
    /// Each stream that waits for its next try, or was let go further than it has come.
    pauses: HashMap<StreamKey, Pause>,
    /// The heads of the messages that were given back, each with how many there were and
    /// until when they are remembered: a broker brings them about when it was asked to, and
    /// what came of their events meanwhile makes them no messages too many. One that comes
    /// later is taken for one.
    given_back: HashMap<StreamKey, BTreeMap<u64, (usize, Duration)>>,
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
            given_back: HashMap::new(),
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

    /// A broker's message came: `stream` has events up to `head`; it may be `redelivered`.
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
        let root = self.root(stream);
        if redelivered || !root.writing.is_closed() {
            root.waited = root.waited.max(head);
        }
        let waits = root.tickets.entry(head).or_default();
        let is_another = !waits.tickets.is_empty();
        waits.tickets.push(ticket);
        waits.needed |= asked_for;
        self.brings(stream, head);
        is_another && !asked_for
    }

    /// One message of `stream` that told of `head` is given back, and remembered `until`
    /// then.
    pub(super) fn gives_back(&mut self, stream: &StreamKey, head: u64, until: Duration) {
        let given_back = self.given_back.entry(stream.clone()).or_default();
        let (messages, last) = given_back.entry(head).or_default();
        (*messages, *last) = (*messages + 1, until);
        self.brings(stream, head);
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
        let Some(heads) = self.given_back.get_mut(stream) else {
            return false;
        };
        let Some((messages, _)) = heads.get_mut(&head) else {
            return false;
        };
        *messages -= 1;
        if *messages == 0 {
            heads.remove(&head);
        }
        true
    }

    /// Forgets what was given back and has not come by `now`.
    fn forgets(&mut self, now: Duration) {
        self.given_back.retain(|_, heads| {
            heads.retain(|_, (_, until)| *until > now);
            !heads.is_empty()
        });
    }

    /// This copy takes no message any more, and begins with none that waits: the
    /// tickets of those, for another copy. And the streams that are held here, and that
    /// another copy has, or the broker: this one waits no longer. How far each is owed is
    /// the component's to say, as it hands it ([`Roots::is_left`]).
    pub(super) fn leave(&mut self) -> (Vec<T>, Vec<StreamKey>) {
        self.left.get_or_insert_default();
        let is_anothers = |stream: &&StreamKey| {
            let pause = &self.pauses[*stream];
            pause.elsewhere || (pause.held && pause.brought > 0)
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
        let fails = |pause: &Pause| pause.held && !pause.elsewhere;
        let fails = self.pauses.get(stream).is_some_and(fails);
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

    /// Whether a broker's message of `stream`, which has events up to `head`, is given
    /// back at `now`, and how: the stream is held, or it stopped and this is nothing new
    /// ([`Pause`]), being `redelivered` or of an event let go. Never for longer than the
    /// delay, whatever the clock says.
    pub(super) fn pause(
        &self,
        stream: &StreamKey,
        (head, redelivered): (u64, bool),
        now: Duration,
    ) -> Option<Early> {
        let pause = self.pauses.get(stream)?;
        let (left, held) = (pause.due.saturating_sub(now).min(pause.delay), pause.held);
        let waits = held || redelivered || head <= pause.head;
        (waits && !left.is_zero()).then_some(Early { left, held })
    }

    /// Whether a turn of `stream`, which was told of up to `head`, would come before its next
    /// try is due, for nothing new: a message's teller can come once the turn that settled the
    /// message has ended, and a save's once a message told of its event. What was told
    /// of so is let go then. Not while a message waits, which only a turn answers, nor of a
    /// stream that is held, which the hub itself tries again. Not asked for whoever knows of
    /// no event ([`Behind::unknown`](crate::component::Behind)): only a turn finds out
    /// whether something is there.
    pub(super) fn is_early(&mut self, stream: &StreamKey, head: u64, now: Duration) -> bool {
        let waits = |root: &Root<T>| !root.tickets.is_empty();
        let early = self.pause(stream, (head, false), now);
        let early = early.is_some_and(|early| !early.held);
        if !early || self.roots.get(stream).is_some_and(waits) {
            return false;
        }
        self.passed(stream, head);
        self.root(stream).causes.passed(head);
        true
    }

    /// A turn on `stream` ended so at `now`: when the next try is due, `later` if it
    /// stopped. Once the stream goes on nothing is waited for, and what was let go of
    /// it is still nothing new.
    fn rests(&mut self, stream: &StreamKey, how: &Ended, now: Duration, later: Duration) {
        // One that nobody asked for a whole delay after it was due: another copy has it. The
        // hub itself asks for one that is held, once it has room.
        (self.pauses).retain(|_, pause| pause.held || pause.due.saturating_add(pause.delay) > now);
        let before = self.pauses.remove(stream);
        let waited = self.roots.get(stream).map_or(0, |root| root.waited);
        let head = before.as_ref().map_or(0, |pause| pause.head).max(waited);
        let brought = before.as_ref().map_or(0, |pause| pause.brought);
        let elsewhere = matches!(
            how,
            Ended::Away {
                elsewhere: true,
                ..
            }
        );
        // Nothing was handed where even the position could not be read.
        let since = (self.roots.get(stream).and_then(|root| root.in_hand))
            .or_else(|| before.as_ref().and_then(|pause| pause.since));
        let waits = |head, at, delay, held| Pause {
            head,
            at,
            due: now.saturating_add(delay),
            delay,
            held,
            elsewhere,
            since,
            brought,
        };
        let pause = match how {
            Ended::Stopped { let_go, .. } => {
                let head = head.max(let_go.end);
                Some(waits(head, Some(let_go.start), later, false))
            }
            Ended::Away { at, .. } => Some(waits(head, *at, how.again_after(later), true)),
            Ended::Paused { .. } => before.map(Pause::no_longer_held),
            Ended::At { next, .. } => before.and_then(|pause| pause.gone_on(*next, now)),
        };
        pause.into_iter().for_each(|pause| {
            self.pauses.insert(stream.clone(), pause);
        });
    }

    /// An instance has `stream` from now on.
    pub(super) fn begin(&mut self, stream: &StreamKey) {
        self.root(stream).running = true;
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
        let last = root.tickets.last_key_value();
        root.waited = root.waited.max(last.map_or(0, |(head, _)| *head));
        (root.before, root.writing.clone(), Arc::clone(&root.deleted))
    }

    /// The turn on `stream` ended so at `now`, and if it stopped, its next try is
    /// `later`. What of its messages is settled. What no later turn is to give is dropped:
    /// a stream at rest may never have another.
    pub(super) fn end(
        &mut self,
        stream: &StreamKey,
        how: &Ended,
        now: Duration,
        later: Duration,
    ) -> Settled<T> {
        if self.brokered {
            self.forgets(now);
            self.rests(stream, how, now, later);
        }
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
                let until = now
                    .saturating_add(how.again_after(later))
                    .saturating_add(later);
                let each = (settled.iter())
                    .flat_map(|(head, one)| std::iter::repeat_n(*head, one.tickets.len()));
                each.for_each(|head| self.gives_back(stream, head, until));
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
        let held = self.pauses.values().filter(|pause| pause.held);
        let all = here.chain(held.map(|pause| pause.since)).flatten();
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
            before: 0,
            waited: 0,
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
