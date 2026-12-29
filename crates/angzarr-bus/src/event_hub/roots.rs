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
//! it ended. It is remembered from its first event on ([`Roots::told`]), so that a store
//! that ends within it shows that it failed ([`Roots::goes_to`]), and is forgotten once
//! the handler is past where it was to end. Not sooner, though it is known to have
//! failed or the stream is let go: another that is told of while a turn ends may have
//! been taken into it, and the stream is owed that one from then on. So it is one more
//! entry that can stay on a stream at rest, until the stream has grown that far.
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
//! its feed may hold ([`Roots::pause`]).

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::trace::Causes;
use angzarr_ports::{tombstone, Touched};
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
    /// The furthest head let go by a turn that stopped: an event past it is new.
    head: u64,
    /// Where the handler stood, if that is known: past it, the stream goes on.
    at: Option<u64>,
    /// When the next try is due, by [`Time::steady`](angzarr_ports::Time::steady), and
    /// how long that was from when it was set.
    due: Duration,
    delay: Duration,
    /// What the handler needs is away, and the hub itself tries again when it is due.
    held: bool,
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
        (next < self.head).then_some(Pause { due, ..self })
    }
}

/// A message that waits for its answer.
struct Ticket<T> {
    ticket: T,
    /// It is no message too many, whatever becomes of its event: the handler was handed
    /// that while it waited, or this copy had asked for it again.
    needed: bool,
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
    /// Each message not answered, by the head it told of: its last delivery.
    tickets: BTreeMap<u64, Ticket<T>>,
    /// The events that came and that the position, as it was last read, is not
    /// past, by sequence.
    pages: BTreeMap<u64, Arc<EventPage>>,
    /// The traces that the events came in, from where the handler stands on.
    causes: Causes,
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
    /// Whether nothing is kept of it, and nobody has it.
    fn is_empty(&self) -> bool {
        let kept = self.tickets.is_empty() && self.pages.is_empty() && self.causes.is_empty();
        kept && !self.running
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
    /// Of each stream, the furthest that a save was to go whose last events did not
    /// come (there was no room for them, or they may not be stored), from its first
    /// event on.
    unseen: HashMap<StreamKey, Range<u64>>,
    /// Each stream that waits for its next try, or was let go further than it has come.
    pauses: HashMap<StreamKey, Pause>,
    /// The heads of the messages that were given back, each until when it is remembered:
    /// a broker brings them about when it was asked to, and what came of their events
    /// meanwhile makes them no messages too many. One that comes later is taken for one.
    given_back: HashMap<StreamKey, BTreeMap<u64, Duration>>,
    /// A broker brings the events ([`Roots::came`]).
    brokered: bool,
}

impl<T> Roots<T> {
    pub(super) fn new() -> Roots<T> {
        Roots {
            roots: HashMap::new(),
            kept: 0,
            handed: HashMap::new(),
            unseen: HashMap::new(),
            pauses: HashMap::new(),
            given_back: HashMap::new(),
            brokered: false,
        }
    }

    /// `stream` was told of: the events it brings are kept, as far as there is
    /// room. A purge's tombstone stands for every event before it, those that come
    /// after it too.
    pub(super) fn told(&mut self, stream: &StreamKey, touched: &Touched) {
        self.claimed(stream, touched);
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

    /// `touched` is remembered if the last of the events that it says were written did
    /// not come, unless one that goes further is. Nothing ends within a single event.
    fn claimed(&mut self, stream: &StreamKey, touched: &Touched) {
        let Touched { from, head, .. } = *touched;
        let came = (touched.pages.last()).map_or(from, |page| page.plain_sequence() + 1);
        if came >= head || head - from < 2 {
            return;
        }
        let unseen = self.unseen.entry(stream.clone()).or_insert(from..head);
        if (unseen.end, from) < (head, unseen.start) {
            *unseen = from..head;
        }
    }

    /// How far `stream` goes, which was `told` to go there and which a read found to
    /// `end`. Within what is remembered, the store's end is the stream's: the store is
    /// the authority on what it holds, and only its own commits are told of without
    /// their events, each once it has ended ([`CommitNotify::follow`]). So all that
    /// landed of it when it was told of is in a read that begins then. One told of
    /// after the read began has a turn of its own. What is remembered need be no single
    /// save: a follower tells of several as one, whose range a true end can lie
    /// within only if the last of them failed. A store that ends where the range
    /// begins says no more than one that cannot answer for now.
    ///
    /// [`CommitNotify::follow`]: angzarr_ports::CommitNotify::follow
    pub(super) fn goes_to(&mut self, stream: &StreamKey, told: u64, end: u64) -> u64 {
        let within = |save: &Range<u64>| save.start < end && end < save.end;
        let failed = (self.unseen.get(stream)).is_some_and(|save| within(save) && told <= save.end);
        if !failed {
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
    /// follows: the first event that waits there, if one does. An event a
    /// purge deleted is not missing: its tombstone stands for it.
    pub(super) fn waiting(&mut self, stream: &StreamKey, position: u64) -> Option<u64> {
        self.passed(stream, position);
        self.stands(stream, position);
        let first = self.root(stream).pages.first_key_value();
        first.map(|(sequence, page)| match tombstone::is(page) {
            true => position,
            false => *sequence,
        })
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

    /// Whether a broker brings the events ([`Roots::came`]).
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
    /// What messages wait for these, or for an event since `position` that a purge deleted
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
    /// before it is given again, and no save up to there is waited for.
    fn stands(&mut self, stream: &StreamKey, position: u64) {
        if self
            .unseen
            .get(stream)
            .is_some_and(|save| save.end <= position)
        {
            self.unseen.remove(stream);
        }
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

    /// A broker's message came: `stream` has events up to `head`. Its `ticket` is
    /// kept, in place of the one of an earlier delivery: whether that is one message too
    /// many, for it was not asked for again.
    pub(super) fn came(&mut self, stream: &StreamKey, head: u64, ticket: T) -> bool {
        self.brokered = true;
        let asked_for = self.is_back(stream, head);
        let tickets = &mut self.root(stream).tickets;
        let before = tickets.remove(&head);
        let needed = asked_for || before.as_ref().is_some_and(|before| before.needed);
        tickets.insert(head, Ticket { ticket, needed });
        before.is_some() && !asked_for
    }

    /// The message of `stream` that told of `head` is given back, and remembered `until`
    /// then.
    pub(super) fn gives_back(&mut self, stream: &StreamKey, head: u64, until: Duration) {
        let given_back = self.given_back.entry(stream.clone()).or_default();
        given_back.insert(head, until);
    }

    /// Whether the message of `stream` that told of `head` was given back, which it is no
    /// more.
    pub(super) fn is_back(&mut self, stream: &StreamKey, head: u64) -> bool {
        let given_back = self.given_back.get_mut(stream);
        given_back.is_some_and(|heads| heads.remove(&head).is_some())
    }

    /// Forgets what was given back and has not come by `now`.
    fn forgets(&mut self, now: Duration) {
        self.given_back.retain(|_, heads| {
            heads.retain(|_, until| *until > now);
            !heads.is_empty()
        });
    }

    /// Whether a broker's message of `stream`, which has events up to `head`, is given
    /// back at `now`, and how: the stream is held, or it stopped and this is nothing new
    /// ([`Pause`]). Never for longer than the delay, whatever the clock says.
    pub(super) fn pause(&self, stream: &StreamKey, head: u64, now: Duration) -> Option<Early> {
        let pause = self.pauses.get(stream)?;
        let (left, held) = (pause.due.saturating_sub(now).min(pause.delay), pause.held);
        let waits = held || head <= pause.head;
        (waits && !left.is_zero()).then_some(Early { left, held })
    }

    /// A turn on `stream` ended so at `now`: when the next try is due, `later` if it
    /// stopped. Once the stream goes on nothing is waited for, and what was let go of
    /// it is still nothing new.
    fn rests(&mut self, stream: &StreamKey, how: &Ended, now: Duration, later: Duration) {
        // One that nobody asked for a whole delay after it was due: another copy has it.
        (self.pauses).retain(|_, pause| pause.due.saturating_add(pause.delay) > now);
        let before = self.pauses.remove(stream);
        let head = before.as_ref().map_or(0, |pause| pause.head);
        let waits = |head, at, delay, held| Pause {
            head,
            at,
            due: now.saturating_add(delay),
            delay,
            held,
        };
        let pause = match how {
            Ended::Stopped { let_go, .. } => {
                let head = head.max(let_go.end);
                Some(waits(head, Some(let_go.start), later, false))
            }
            Ended::Away { at, .. } => Some(waits(head, *at, how.again_after(later), true)),
            Ended::Paused { .. } => before,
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
    /// was told of while the one before it was writing is before this one's write.
    /// Closed, what is given beside it says that the step's write has begun; the
    /// last says how far the stream is deleted.
    pub(super) fn steps(&mut self, stream: &StreamKey) -> (u64, Cancellation, Arc<AtomicU64>) {
        let root = self.root(stream);
        root.writing = Cancellation::default();
        root.before = root.told;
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
                (settled.keys()).for_each(|head| self.gives_back(stream, *head, until));
                Vec::new()
            }
        };
        let answered = settled.into_values().map(|one| one.ticket).collect();
        Settled { answered, skipped }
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
            writing: Cancellation::default(),
            deleted: Arc::default(),
            running: false,
        })
    }
}

#[cfg(test)]
#[path = "roots.test.rs"]
mod tests;
