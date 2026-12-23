//! [`Lanes`]: what waits for one component, stream by stream. Plain state
//! with one owner: no lock, no waker, no clock and no I/O, so every rule of
//! what runs next is here and is tested with no executor.
//!
//! A stream's lane holds at most one book owed, whatever it was told of and
//! how often, and the calls made to it, in the order they were made. One
//! thing of a stream runs at a time. Streams take their turns: the one
//! waiting longest goes first, and one with more to do goes to the back.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::Duration;

use angzarr_ports::{Touched, UnixTime};
use angzarr_proto::v1::Cover;

use super::{Behind, Hold, Outcome};

/// What an instance is given: a stream's next book, or one call.
#[derive(Debug, PartialEq)]
pub(super) enum Work<C> {
    /// Read the stream from the component's position, and hand one book.
    Book(Behind),
    /// Answer the call.
    Call { stream: Cover, call: C },
}

/// Where a hold is among the holds: when it ends, then a turn that tells
/// apart those that end together.
type Until = (UnixTime, u64);

/// A book owed on a stream.
struct Owed {
    head: u64,
    /// The failure its next attempt follows.
    hold: Option<Hold>,
    /// Set while it is held: it does not run before.
    until: Option<Until>,
}

impl Owed {
    /// Owed to `head`, held by nothing.
    fn to(head: u64) -> Owed {
        Owed {
            head,
            hold: None,
            until: None,
        }
    }

    /// This on `stream`, as the component reads it.
    fn behind(&self, stream: &Cover) -> Behind {
        Behind {
            stream: stream.clone(),
            head: self.head,
            hold: self.hold.clone(),
        }
    }
}

/// `before`, with what it was told of `since`: one entry at the higher
/// head, held as `before` was.
fn merged(before: Option<Owed>, since: Option<Owed>) -> Option<Owed> {
    match (before, since) {
        (Some(before), Some(since)) => Some(Owed {
            head: before.head.max(since.head),
            ..before
        }),
        (before, since) => before.or(since),
    }
}

/// One stream's lane.
struct Lane<C> {
    calls: VecDeque<C>,
    owed: Option<Owed>,
    /// Set while an instance has the stream: the book that was owed when it
    /// was given, if one was. What it is told of since is in `owed`.
    running: Option<Option<Owed>>,
    /// Its place among the ready streams, while it is one.
    turn: Option<u64>,
    /// A call ran last, so a book that may run goes before the next call.
    book_next: bool,
}

impl<C> Default for Lane<C> {
    fn default() -> Self {
        Lane {
            calls: VecDeque::new(),
            owed: None,
            running: None,
            turn: None,
            book_next: false,
        }
    }
}

impl<C> Lane<C> {
    /// Whether its book may run now: owed, not held, and books still run.
    fn book_may_run(&self, closed: bool) -> bool {
        !closed && self.owed.as_ref().is_some_and(|owed| owed.until.is_none())
    }

    fn may_run(&self, closed: bool) -> bool {
        self.running.is_none() && (!self.calls.is_empty() || self.book_may_run(closed))
    }

    fn is_empty(&self) -> bool {
        self.running.is_none() && self.calls.is_empty() && self.owed.is_none()
    }

    /// Its next call, unless its book goes first.
    fn next_call(&mut self, closed: bool) -> Option<C> {
        if self.book_next && self.book_may_run(closed) {
            return None;
        }
        self.calls.pop_front()
    }
}

/// What waits for one component. See the module.
pub(super) struct Lanes<C> {
    lanes: HashMap<Cover, Lane<C>>,
    /// The streams that may run now, the longest waiting first.
    ready: BTreeMap<u64, Cover>,
    /// The streams held, the first to end first.
    holds: BTreeMap<Until, Cover>,
    /// The next turn to give.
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
            holds: BTreeMap::new(),
            turns: 0,
            closed: false,
        }
    }

    /// A stream was written: merged into its lane, the highest head kept. It
    /// ends no hold.
    pub(super) fn notice(&mut self, touched: Touched) {
        let Touched { stream, head } = touched;
        let lane = self.lanes.entry(stream.clone()).or_default();
        lane.owed = merged(lane.owed.take(), Some(Owed::to(head)));
        self.settle(&stream);
    }

    /// `call` made to `stream`, after the calls already waiting there. A
    /// hold does not keep it: it is tried at once.
    pub(super) fn call(&mut self, stream: Cover, call: C) {
        let lane = self.lanes.entry(stream.clone()).or_default();
        lane.calls.push_back(call);
        self.settle(&stream);
    }

    /// The waiting calls of `stream` that `left` says nobody waits for,
    /// taken out.
    pub(super) fn withdraw(&mut self, stream: &Cover, left: fn(&C) -> bool) {
        if let Some(lane) = self.lanes.get_mut(stream) {
            lane.calls.retain(|call| !left(call));
        }
        self.settle(stream);
    }

    /// What runs next, if anything may at `now`. Its stream is taken until
    /// it is [`finished`](Self::finished) or [`abandoned`](Self::abandoned).
    pub(super) fn next(&mut self, now: UnixTime) -> Option<Work<C>> {
        self.end_holds(now);
        let (_, stream) = self.ready.pop_first()?;
        let lane = self.lanes.get_mut(&stream)?;
        lane.turn = None;
        let call = lane.next_call(self.closed);
        lane.book_next = call.is_some();
        let owed = lane.owed.take();
        let behind = owed.as_ref().map(|owed| owed.behind(&stream));
        if let Some(until) = owed.as_ref().and_then(|owed| owed.until) {
            self.holds.remove(&until);
        }
        lane.running = Some(owed);
        match call {
            Some(call) => Some(Work::Call { stream, call }),
            None => behind.map(Work::Book),
        }
    }

    /// What `stream` was given came to `how`, at `now`.
    pub(super) fn finished(&mut self, stream: &Cover, how: Outcome, now: UnixTime) {
        let Some((before, since)) = self.back(stream) else {
            return;
        };
        let owed = match how {
            Outcome::At(next) => merged(before, since)
                .filter(|owed| owed.head > next)
                .map(|owed| Owed::to(owed.head)),
            Outcome::Held {
                after,
                error,
                marked,
            } => {
                let hold = Hold {
                    failures: failures(before.as_ref()).saturating_add(1),
                    error,
                    marked,
                };
                Some(Owed {
                    head: merged(before, since).map_or(0, |owed| owed.head),
                    hold: Some(hold),
                    until: Some(self.until(now, after)),
                })
            }
            // What it was told of meanwhile may be the park's own end, so it
            // is looked at again.
            Outcome::Parked => since,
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

    /// When the first hold ends.
    pub(super) fn wake_at(&self) -> Option<UnixTime> {
        let first = self.holds.first_key_value().map(|((at, _), _)| *at);
        first.filter(|_| !self.closed)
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

    /// `owed` on `stream`, in its place among the holds if it is held.
    fn owe(&mut self, stream: &Cover, owed: Option<Owed>) {
        if let Some(until) = owed.as_ref().and_then(|owed| owed.until) {
            self.holds.insert(until, stream.clone());
        }
        if let Some(lane) = self.lanes.get_mut(stream) {
            lane.owed = owed;
        }
        self.settle(stream);
    }

    /// The holds that end by `now`, ended.
    fn end_holds(&mut self, now: UnixTime) {
        while let Some(first) = self.holds.first_entry() {
            if first.key().0 > now {
                return;
            }
            let stream = first.remove();
            let owed = self.lanes.get_mut(&stream).and_then(|l| l.owed.as_mut());
            if let Some(owed) = owed {
                owed.until = None;
            }
            self.settle(&stream);
        }
    }

    /// A hold of `after` from `now`; one past what the clock counts ends
    /// with the clock.
    fn until(&mut self, now: UnixTime, after: Duration) -> Until {
        let last = UnixTime::from_since_epoch(Duration::MAX);
        (now.checked_add(after).unwrap_or(last), self.turn())
    }

    fn turn(&mut self) -> u64 {
        self.turns += 1;
        self.turns
    }

    /// `stream` among the ready if it may run and not if it may not, and
    /// forgotten if nothing waits there.
    fn settle(&mut self, stream: &Cover) {
        let turn = self.turn();
        let Some(lane) = self.lanes.get_mut(stream) else {
            return;
        };
        if !lane.may_run(self.closed) {
            if let Some(turn) = lane.turn.take() {
                self.ready.remove(&turn);
            }
        } else if lane.turn.is_none() {
            lane.turn = Some(turn);
            self.ready.insert(turn, stream.clone());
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
