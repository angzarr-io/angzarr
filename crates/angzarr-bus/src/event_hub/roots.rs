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

use std::collections::HashMap;
use std::time::Duration;

use angzarr_proto::v1::{event_page, EventPage};

use super::{Answer, StreamKey};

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
    /// Nothing there was touched.
    AsItWas,
}

/// One stream.
struct Root<T> {
    /// Each message not answered: the head it told of, and its ticket.
    tickets: Vec<(u64, T)>,
    /// The first event a message carried since the last step began.
    page: Option<EventPage>,
    /// Its mark stands, and will until an instance has the stream: never set
    /// while one does.
    marked: bool,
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
    /// back if it is answered done now, and is kept if not.
    pub(super) fn came(
        &mut self,
        stream: &StreamKey,
        head: u64,
        page: Option<EventPage>,
        ticket: Option<T>,
    ) -> Option<T> {
        if self.roots.get(stream).is_some_and(|root| root.marked) {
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

    /// An instance has `stream` from now on. The event a message carried, if
    /// one is kept.
    pub(super) fn begin(&mut self, stream: &StreamKey) -> Option<EventPage> {
        let root = self.root(stream);
        root.marked = false;
        let page = root.page.take();
        self.kept -= page.as_ref().map_or(0, size);
        page
    }

    /// The step on `stream` has ended and left it so. The tickets to answer
    /// now ([`Left::answer`] says what).
    pub(super) fn end(&mut self, stream: &StreamKey, left: Left) -> Vec<T> {
        let root = self.root(stream);
        root.marked = left == Left::Marked { more: true };
        let tickets = std::mem::take(&mut root.tickets);
        let (answered, waiting) = tickets.into_iter().partition(|(head, _)| match left {
            Left::At(next) => *head <= next,
            Left::Marked { .. } | Left::Unsaved(_) => true,
            Left::Moved | Left::AsItWas => false,
        });
        root.tickets = waiting;
        if root.tickets.is_empty() && root.page.is_none() && !root.marked {
            self.roots.remove(stream);
        }
        let answered: Vec<(u64, T)> = answered;
        answered.into_iter().map(|(_, ticket)| ticket).collect()
    }

    /// Every message still waiting: its stream, the head it told of, and its
    /// ticket. Nothing is kept of any.
    pub(super) fn take(&mut self) -> Vec<(StreamKey, u64, T)> {
        self.kept = 0;
        let roots = self.roots.drain();
        let waiting = roots.flat_map(|(stream, root)| {
            let tickets = root.tickets.into_iter();
            tickets.map(move |(head, ticket)| (stream.clone(), head, ticket))
        });
        waiting.collect()
    }

    fn root(&mut self, stream: &StreamKey) -> &mut Root<T> {
        let root = self.roots.entry(stream.clone());
        root.or_insert_with(|| Root {
            tickets: Vec::new(),
            page: None,
            marked: false,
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
