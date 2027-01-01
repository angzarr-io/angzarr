//! [`Lanes`]: what waits for one component, stream by stream. Plain state
//! with one owner: no lock, no waker, no clock and no I/O, so every rule of
//! what runs next is here and is tested with no executor. How long a hold
//! lasts is its owner's to measure, which says when it is over
//! ([`Lanes::over`]).
//!
//! A stream's lane holds at most one book owed, whatever it was told of and
//! how often, and the calls made to it, in the order they were made. One
//! thing of a stream runs at a time. Streams take their turns: the one
//! waiting longest goes first, and one with more to do goes to the back. A
//! stream with a call waiting goes before all that have none, and those with
//! one in the order their calls were made ([`Turn`]).

use std::collections::{BTreeMap, HashMap, VecDeque};

use angzarr_ports::Touched;
use angzarr_proto::v1::Cover;

use super::{Behind, Hold, Outcome};

/// What an instance is given: a stream's next book, or one call.
#[derive(Debug, PartialEq)]
pub(super) enum Work<C> {
    /// Read the stream from the component's position, and hand one book.
    Book(Behind),
    /// Answer the call, made to a stream that is behind so: at 0, if it was
    /// not told of.
    Call { behind: Behind, call: C },
}

/// A book owed on a stream.
struct Owed {
    head: u64,
    /// As of [`Behind::look`].
    look: bool,
    /// As of [`Behind::unknown`].
    unknown: bool,
    /// The failure its next attempt follows.
    hold: Option<Hold>,
    /// It does not run before the hold is over.
    held: bool,
    /// It was told of what no hold is to keep waiting.
    at_once: bool,
}

impl Owed {
    /// Owed to `head`, held by nothing.
    fn to(head: u64) -> Owed {
        Owed {
            head,
            look: false,
            unknown: false,
            hold: None,
            held: false,
            at_once: false,
        }
    }

    /// This on `stream`, as the component reads it.
    fn behind(&self, stream: &Cover) -> Behind {
        Behind {
            stream: stream.clone(),
            head: self.head,
            look: self.look,
            unknown: self.unknown,
            hold: self.hold.clone(),
        }
    }
}

/// `before`, with what it was told of `since`: one entry at the higher
/// head, to be looked at if either was, held as `before` was.
fn merged(before: Option<Owed>, since: Option<Owed>) -> Option<Owed> {
    match (before, since) {
        (Some(before), Some(since)) => Some(Owed {
            head: before.head.max(since.head),
            look: before.look || since.look,
            unknown: before.unknown || since.unknown,
            held: before.held && !since.at_once,
            at_once: before.at_once || since.at_once,
            ..before
        }),
        (before, since) => before.or(since),
    }
}

/// The place of a stream among those that may run, by a number that grows:
/// the first runs next.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Turn {
    /// A call waits there, the first of them made then. A book that goes
    /// before the call goes in its place.
    Called(u64),
    /// Nobody waits: the stream may run since then.
    Behind(u64),
}

/// One stream's lane.
struct Lane<C> {
    /// Each call that waits, and when it was made.
    calls: VecDeque<(u64, C)>,
    owed: Option<Owed>,
    /// Set while an instance has the stream: the book that was owed when it
    /// was given, if one was. What it is told of since is in `owed`.
    running: Option<Option<Owed>>,
    /// Since when it may run, while it may.
    since: Option<u64>,
    /// Its place among the ready streams, while it is one.
    turn: Option<Turn>,
    /// A call ran last, so a book that may run goes before the next call.
    book_next: bool,
}

impl<C> Default for Lane<C> {
    fn default() -> Self {
        Lane {
            calls: VecDeque::new(),
            owed: None,
            running: None,
            since: None,
            turn: None,
            book_next: false,
        }
    }
}

impl<C> Lane<C> {
    /// Whether its book may run now: owed, not held, and books still run.
    fn book_may_run(&self, closed: bool) -> bool {
        !closed && self.owed.as_ref().is_some_and(|owed| !owed.held)
    }

    fn may_run(&self, closed: bool) -> bool {
        self.running.is_none() && (!self.calls.is_empty() || self.book_may_run(closed))
    }

    fn is_empty(&self) -> bool {
        self.running.is_none() && self.calls.is_empty() && self.owed.is_none()
    }

    /// Its place among the ready streams, asked at `now`; none, it may not run.
    fn place(&mut self, now: u64, closed: bool) -> Option<Turn> {
        if !self.may_run(closed) {
            self.since = None;
            return None;
        }
        let since = *self.since.get_or_insert(now);
        let called = self.calls.front().map(|(made, _)| Turn::Called(*made));
        Some(called.unwrap_or(Turn::Behind(since)))
    }

    /// Its next call, unless its book goes first.
    fn next_call(&mut self, closed: bool) -> Option<C> {
        if self.book_next && self.book_may_run(closed) {
            return None;
        }
        self.calls.pop_front().map(|(_, call)| call)
    }
}

/// What waits for one component. See the module.
pub(super) struct Lanes<C> {
    lanes: HashMap<Cover, Lane<C>>,
    /// The streams that may run now, the next first.
    ready: BTreeMap<Turn, Cover>,
    /// How many calls wait, of all streams.
    waiting: usize,
    /// The last turn given.
    turns: u64,
    /// No book is given any more ([`Lanes::close`]).
    closed: bool,
}

impl<C> Lanes<C> {
    /// Nothing waits.
    pub(super) fn new() -> Lanes<C> {
        Lanes {
            lanes: HashMap::new(),
            ready: BTreeMap::new(),
            waiting: 0,
            turns: 0,
            closed: false,
        }
    }

    /// A stream was written: merged into its lane, the highest head kept. It
    /// ends a hold if `at_once`.
    pub(super) fn notice(&mut self, touched: Touched, at_once: bool) {
        let Touched {
            stream, from, head, ..
        } = touched;
        let lane = self.lanes.entry(stream.clone()).or_default();
        let told = Owed {
            look: from == head,
            unknown: head == 0,
            at_once,
            ..Owed::to(head)
        };
        lane.owed = merged(lane.owed.take(), Some(told));
        self.settle(&stream);
    }

    /// `call` made to `stream`, after the calls already waiting there, which
    /// `owes` it to be told of up to there, if it does. A hold does not keep
    /// it: it is tried at once.
    pub(super) fn call(&mut self, stream: Cover, owes: Option<u64>, call: C) {
        let lane = self.lanes.entry(stream.clone()).or_default();
        lane.owed = merged(lane.owed.take(), owes.map(Owed::to));
        self.turns += 1;
        lane.calls.push_back((self.turns, call));
        self.waiting += 1;
        self.settle(&stream);
    }

    /// The waiting calls of `stream` that `left` says nobody waits for,
    /// taken out.
    pub(super) fn withdraw(&mut self, stream: &Cover, left: fn(&C) -> bool) {
        if let Some(lane) = self.lanes.get_mut(stream) {
            let waited = lane.calls.len();
            lane.calls.retain(|(_, call)| !left(call));
            self.waiting -= waited - lane.calls.len();
        }
        self.settle(stream);
    }

    /// Each waiting call of `stream` given to `sift`, which gives back those
    /// that go on waiting.
    pub(super) fn sift(&mut self, stream: &Cover, mut sift: impl FnMut(C) -> Option<C>) {
        let Some(lane) = self.lanes.get_mut(stream) else {
            return;
        };
        let waited = lane.calls.len();
        let calls = std::mem::take(&mut lane.calls).into_iter();
        lane.calls = calls
            .filter_map(|(made, call)| Some((made, sift(call)?)))
            .collect();
        self.waiting -= waited - lane.calls.len();
        self.settle(stream);
    }

    /// How many calls wait to start.
    pub(super) fn waiting(&self) -> usize {
        self.waiting
    }

    /// Whether nothing waits, runs or is held.
    pub(super) fn is_empty(&self) -> bool {
        self.lanes.is_empty()
    }

    /// The last turn given: it grows with whatever is told, given or done.
    pub(super) fn turns(&self) -> u64 {
        self.turns
    }

    /// Whether an instance has `stream`.
    pub(super) fn is_taken(&self, stream: &Cover) -> bool {
        let lane = self.lanes.get(stream);
        lane.is_some_and(|lane| lane.running.is_some())
    }

    /// Whether something of `stream` waits, runs or is held.
    pub(super) fn has(&self, stream: &Cover) -> bool {
        self.lanes.contains_key(stream)
    }

    /// How many calls will start, one more made to `stream` among them, on the
    /// instances that had the streams which have `ended`: one each, of those whose
    /// stream nothing else runs on.
    pub(super) fn starting(&self, stream: &Cover, ended: &[&Cover]) -> usize {
        let called = |turn: &&Turn| matches!(turn, Turn::Called(_));
        let ready = self.ready.keys().take(ended.len()).filter(called).count();
        let waits = |stream: &Cover| self.lanes.get(stream).is_some_and(|l| !l.calls.is_empty());
        let next = ended.iter().filter(|stream| waits(stream)).count();
        let free = !self.is_taken(stream) || ended.contains(&stream);
        let one_more = usize::from(free && !waits(stream));
        ended.len().min(ready + next + one_more)
    }

    /// What runs next, if anything may. Its stream is taken until it is
    /// [`finished`](Self::finished) or [`abandoned`](Self::abandoned).
    pub(super) fn next(&mut self) -> Option<Work<C>> {
        let (_, stream) = self.ready.pop_first()?;
        let lane = self.lanes.get_mut(&stream)?;
        lane.turn = None;
        lane.since = None;
        let call = lane.next_call(self.closed);
        lane.book_next = call.is_some();
        let owed = lane.owed.take();
        let behind = owed.as_ref().map(|owed| owed.behind(&stream));
        lane.running = Some(owed);
        let Some(call) = call else {
            return behind.map(Work::Book);
        };
        self.waiting -= 1;
        let behind = behind.unwrap_or_else(|| Owed::to(0).behind(&stream));
        Some(Work::Call { behind, call })
    }

    /// What `stream` was given came to `how`. What it was told of since then
    /// is worth another turn: who told of it may have left something that the
    /// step, near its end, did not see. Only events that a stopped step let go of
    /// are not ([`Outcome::Stopped`]), unless one of those who told knew of no event
    /// ([`Behind::unknown`]). What no hold is to keep waiting ([`Lanes::notice`]) has it
    /// run again at once, though it is to be held.
    pub(super) fn finished(&mut self, stream: &Cover, how: Outcome) {
        let Some((before, since)) = self.back(stream) else {
            return;
        };
        let owed = match how {
            Outcome::At { next, end } if next < end => merged(Some(Owed::to(end)), since),
            Outcome::At { .. } | Outcome::Parked => since,
            Outcome::Stopped { let_go, .. } => {
                since.filter(|owed| owed.unknown || owed.head > let_go.end)
            }
            Outcome::Held { error, .. } => {
                let failures = failures(before.as_ref()).saturating_add(1);
                let held = !since.as_ref().is_some_and(|owed| owed.at_once);
                let looks = Owed {
                    look: true,
                    ..Owed::to(0)
                };
                Some(Owed {
                    hold: Some(Hold { failures, error }),
                    held,
                    at_once: false,
                    ..merged(before, since).unwrap_or(looks)
                })
            }
        };
        self.owe(stream, owed);
    }

    /// What `stream` was given ended with no outcome (its caller left, or
    /// its instance was dropped): what is owed there is as it was.
    pub(super) fn abandoned(&mut self, stream: &Cover) {
        if let Some((before, since)) = self.back(stream) {
            self.owe(stream, merged(before, since));
        }
    }

    /// The hold on `stream` is over: its book may run again. An instance may
    /// have the stream, for a call; if that leaves it as it was, it runs then.
    pub(super) fn over(&mut self, stream: &Cover) {
        let Some(lane) = self.lanes.get_mut(stream) else {
            return;
        };
        let given = lane.running.as_mut().and_then(Option::as_mut);
        if let Some(owed) = given.or(lane.owed.as_mut()) {
            owed.held = false;
        }
        self.settle(stream);
    }

    /// Give no book from now on: only the calls already waiting.
    pub(super) fn close(&mut self) {
        self.closed = true;
        let ready: Vec<Cover> = self.ready.values().cloned().collect();
        for stream in ready {
            self.settle(&stream);
        }
    }

    /// Every book owed, given to an instance or not, in no order.
    pub(super) fn unhandled(&mut self) -> Vec<Behind> {
        let lanes = std::mem::take(&mut self.lanes).into_iter();
        let owed = lanes.filter_map(|(stream, lane)| {
            let owed = merged(lane.running.flatten(), lane.owed)?;
            Some(owed.behind(&stream))
        });
        owed.collect()
    }

    /// `stream` taken back from its instance: what was owed when it was
    /// given, and since.
    fn back(&mut self, stream: &Cover) -> Option<(Option<Owed>, Option<Owed>)> {
        let lane = self.lanes.get_mut(stream)?;
        let before = lane.running.take()?;
        Some((before, lane.owed.take()))
    }

    /// `owed` on `stream`, back from its instance.
    fn owe(&mut self, stream: &Cover, owed: Option<Owed>) {
        if let Some(lane) = self.lanes.get_mut(stream) {
            lane.owed = owed;
        }
        self.settle(stream);
    }

    /// `stream` among the ready if it may run and not if it may not, and
    /// forgotten if nothing waits there.
    fn settle(&mut self, stream: &Cover) {
        self.turns += 1;
        let Some(lane) = self.lanes.get_mut(stream) else {
            return;
        };
        let place = lane.place(self.turns, self.closed);
        let before = std::mem::replace(&mut lane.turn, place);
        if before != place {
            before.and_then(|before| self.ready.remove(&before));
            place.map(|place| self.ready.insert(place, stream.clone()));
        }
        if lane.is_empty() {
            self.lanes.remove(stream);
        }
    }
}

/// How often what was owed `before` has failed in a row.
fn failures(before: Option<&Owed>) -> u32 {
    let hold = before.and_then(|owed| owed.hold.as_ref());
    hold.map_or(0, |hold| hold.failures)
}

#[cfg(test)]
#[path = "lanes.test.rs"]
mod tests;
