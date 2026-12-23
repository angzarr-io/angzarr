//! [`Lanes`]: what waits for one component, stream by stream. Plain state
//! with one owner: no lock, no waker, no clock and no I/O, so every rule of
//! what runs next is here and is tested with no executor.
//!
//! A stream's lane holds at most one book owed, whatever it was told of and
//! how often, and the calls made to it, in the order they were made. One
//! thing of a stream runs at a time. Streams take their turns: the one
//! waiting longest goes first, and one with more to do goes to the back.

use std::collections::{BTreeMap, HashMap, VecDeque};

use angzarr_ports::{Touched, UnixTime};
use angzarr_proto::v1::Cover;

use super::{Behind, Outcome};

/// What an instance is given: a stream's next book, or one call.
#[derive(Debug, PartialEq)]
pub(super) enum Work<C> {
    /// Read the stream from the component's position, and hand one book.
    Book(Behind),
    /// Answer the call.
    Call { stream: Cover, call: C },
}

/// What waits for one component. See the module.
pub(super) struct Lanes<C> {
    lanes: HashMap<Cover, VecDeque<C>>,
    ready: BTreeMap<u64, Cover>,
}

impl<C> Lanes<C> {
    /// Nothing waits.
    pub(super) fn new() -> Lanes<C> {
        let lanes: Lanes<C> = Lanes {
            lanes: HashMap::new(),
            ready: BTreeMap::new(),
        };
        let _ = (&lanes.lanes, &lanes.ready);
        unimplemented!("Lanes::new")
    }

    /// A stream was written: merged into its lane, the highest head kept. It
    /// ends no hold.
    pub(super) fn notice(&mut self, touched: Touched) {
        let _ = touched;
        unimplemented!("Lanes::notice")
    }

    /// `call` made to `stream`, after the calls already waiting there. A
    /// hold does not keep it: it is tried at once.
    pub(super) fn call(&mut self, stream: Cover, call: C) {
        let _ = (stream, call);
        unimplemented!("Lanes::call")
    }

    /// The waiting calls of `stream` that `left` says nobody waits for,
    /// taken out.
    pub(super) fn withdraw(&mut self, stream: &Cover, left: fn(&C) -> bool) {
        let _ = (stream, left);
        unimplemented!("Lanes::withdraw")
    }

    /// What runs next, if anything may at `now`. Its stream is taken until
    /// it is [`finished`](Self::finished) or [`abandoned`](Self::abandoned).
    pub(super) fn next(&mut self, now: UnixTime) -> Option<Work<C>> {
        let _ = now;
        unimplemented!("Lanes::next")
    }

    /// What `stream` was given came to `how`, at `now`.
    pub(super) fn finished(&mut self, stream: &Cover, how: Outcome, now: UnixTime) {
        let _ = (stream, how, now);
        unimplemented!("Lanes::finished")
    }

    /// What `stream` was given ended with no outcome (its caller left, or
    /// its instance was dropped): what is owed there is as it was.
    pub(super) fn abandoned(&mut self, stream: &Cover) {
        let _ = stream;
        unimplemented!("Lanes::abandoned")
    }

    /// When the first hold ends.
    pub(super) fn wake_at(&self) -> Option<UnixTime> {
        unimplemented!("Lanes::wake_at")
    }

    /// Give no book from now on: only the calls already waiting.
    pub(super) fn close(&mut self) {
        unimplemented!("Lanes::close")
    }

    /// Every book owed, given to an instance or not, in no order.
    pub(super) fn unhandled(&mut self) -> Vec<Behind> {
        unimplemented!("Lanes::unhandled")
    }
}

#[cfg(test)]
#[path = "lanes.test.rs"]
mod tests;
