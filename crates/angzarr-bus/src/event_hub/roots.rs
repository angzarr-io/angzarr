//! [`Roots`]: the messages of a handler's feeds that wait for an answer,
//! stream by stream. Plain state: no lock, clock or I/O. What runs next is
//! the component's to know, not this.
//!
//! It holds one rule, [`Answer::Done`]'s: the position past the event is
//! saved, or the stream's mark is, and no step can be about to remove that
//! mark having read before the event was there. So while an instance has a
//! stream its messages wait; at the step's end, how it left the stream says
//! which are answered ([`Roots::end`]); and until the next step begins, a
//! message of a stream left marked is answered as it comes.
//!
//! A caller that told of a stream itself ([`Hub::tell`](super::Hub::tell))
//! waits here too, and hears how each turn ended.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use angzarr_proto::v1::{event_page, EventPage};
use futures_channel::oneshot;

use super::{Answer, StreamKey, Turned};
use crate::component::Outcome;

/// The bytes of events kept for a handler, of all its streams together. Past
/// it a message's event is dropped, and read from the store in its turn.
const KEPT: usize = 1 << 20;

/// How a step left its stream, in the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Left {
    /// The position is this, and no mark stands.
    At(u64),
    /// The mark stands. `more`: the hub goes on with the stream by itself;
    /// if not, a release does, and the stream is forgotten here.
    Marked { more: bool },
    /// Neither could be saved: tried again after this.
    Unsaved(Duration),
    /// Another copy of the handler moved the position: the next step says.
    Moved,
    /// Nothing there was touched: a mark that stood stands. Where none did,
    /// the messages wait for a turn that says.
    AsItWas,
}

/// One that told of a stream and waits to hear how its turns ended. Dropped,
/// it hears that the hub stopped.
pub(super) type Caller = oneshot::Sender<Turned>;

/// One stream.
struct Root<T> {
    /// Each message not answered, by the head it told of: the ticket of its
    /// last delivery.
    tickets: BTreeMap<u64, T>,
    /// Each caller waiting to hear of the events below a head.
    callers: Vec<(u64, Caller)>,
    /// The first event a message carried since the last step began.
    page: Option<EventPage>,
    /// Its mark stood when an instance last let it go.
    marked: bool,
    /// An instance has it, and may be about to remove the mark.
    running: bool,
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

    /// A message came: `stream` has events up to `head`. Its `ticket` is given
    /// back if it is answered done now, and is kept if not, in place of the one
    /// of an earlier delivery.
    pub(super) fn came(
        &mut self,
        stream: &StreamKey,
        head: u64,
        page: Option<EventPage>,
        ticket: Option<T>,
    ) -> Option<T> {
        let root = self.roots.get(stream);
        if root.is_some_and(|root| root.marked && !root.running) {
            return ticket;
        }
        let page = page.filter(|page| self.kept + size(page) <= KEPT);
        if page.is_none() && ticket.is_none() {
            return None;
        }
        let root = self.root(stream);
        root.tickets.extend(ticket.map(|ticket| (head, ticket)));
        if root.page.is_none() {
            let added = page.as_ref().map_or(0, size);
            root.page = page;
            self.kept += added;
        }
        None
    }

    /// `caller` waits to hear of the events of `stream` below `head`.
    pub(super) fn called(&mut self, stream: &StreamKey, head: u64, caller: Caller) {
        let root = self.root(stream);
        root.callers.retain(|(_, caller)| !caller.is_canceled());
        root.callers.push((head, caller));
    }

    /// An instance has `stream` from now on. The event a message carried, if
    /// one is kept.
    pub(super) fn begin(&mut self, stream: &StreamKey) -> Option<EventPage> {
        let root = self.root(stream);
        root.running = true;
        let page = root.page.take();
        self.kept -= page.as_ref().map_or(0, size);
        page
    }

    /// The turn on `stream` has ended and left it so. The tickets to answer
    /// now ([`Left::answer`] says what).
    pub(super) fn end(&mut self, stream: &StreamKey, left: Left) -> Vec<T> {
        let root = self.root(stream);
        root.running = false;
        root.marked = match left {
            Left::Marked { more } => more,
            Left::AsItWas => root.marked,
            Left::At(_) | Left::Unsaved(_) | Left::Moved => false,
        };
        let waiting = match left {
            Left::At(next) => root.tickets.split_off(&(next + 1)),
            Left::AsItWas if root.marked => BTreeMap::new(),
            Left::Moved | Left::AsItWas => std::mem::take(&mut root.tickets),
            Left::Marked { .. } | Left::Unsaved(_) => BTreeMap::new(),
        };
        let answered = std::mem::replace(&mut root.tickets, waiting);
        self.settle(stream);
        answered.into_values().collect()
    }

    /// The callers of `stream` that a turn which ended so answers, and what
    /// with. One whose events are not all handled waits for the next.
    pub(super) fn heard(&mut self, stream: &StreamKey, how: &Outcome) -> Vec<(Caller, Turned)> {
        let turned = match how {
            Outcome::At { next, .. } => Turned::To { next: *next },
            Outcome::Held { error, .. } => Turned::Held(error.clone()),
            Outcome::Parked => Turned::Paused,
        };
        let callers = std::mem::take(&mut self.root(stream).callers);
        let (heard, waiting) = callers.into_iter().partition(|(head, _)| match how {
            Outcome::At { next, .. } => head <= next,
            Outcome::Held { .. } | Outcome::Parked => true,
        });
        self.root(stream).callers = waiting;
        self.settle(stream);
        let heard: Vec<(u64, Caller)> = heard;
        let heard = heard.into_iter();
        heard.map(|(_, caller)| (caller, turned.clone())).collect()
    }

    /// Forget `stream` if nothing is kept of it.
    fn settle(&mut self, stream: &StreamKey) {
        let empty = self.roots.get(stream).is_some_and(|root| {
            let waits = !root.tickets.is_empty() || !root.callers.is_empty();
            !waits && root.page.is_none() && !root.marked && !root.running
        });
        if empty {
            self.roots.remove(stream);
        }
    }

    /// Every message still waiting: its stream, the head it told of, and its
    /// ticket. Every caller hears that the hub stopped.
    pub(super) fn into_waiting(self) -> Vec<(StreamKey, u64, T)> {
        let roots = self.roots.into_iter();
        let waiting = roots.flat_map(|(stream, root)| {
            let tickets = root.tickets.into_iter();
            tickets.map(move |(head, ticket)| (stream.clone(), head, ticket))
        });
        waiting.collect()
    }

    fn root(&mut self, stream: &StreamKey) -> &mut Root<T> {
        let root = self.roots.entry(stream.clone());
        root.or_insert_with(|| Root {
            tickets: BTreeMap::new(),
            callers: Vec::new(),
            page: None,
            marked: false,
            running: false,
        })
    }
}

impl Left {
    /// What the messages it settles are answered.
    pub(super) fn answer(self) -> Answer {
        match self {
            Left::Unsaved(after) => Answer::Again(after),
            Left::At(_) | Left::Marked { .. } | Left::Moved | Left::AsItWas => Answer::Done,
        }
    }
}

/// About how much memory `page` holds: its event's bytes.
fn size(page: &EventPage) -> usize {
    match &page.body {
        Some(event_page::Body::Event(any)) => any.type_url.len() + any.value.len(),
        _ => 0,
    }
}

#[cfg(test)]
#[path = "roots.test.rs"]
mod tests;
