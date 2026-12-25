//! [`Roots`]: the messages of a handler's feeds that wait for an answer,
//! stream by stream. Plain state: no lock, clock or I/O. What runs next is
//! the component's to know, not this.
//!
//! It holds one rule, [`Answer::Done`]'s: the position past the event is
//! saved, or the letter of an event before it is. So while an instance has a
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

use angzarr_proto::v1::{event_page, EventPage};
use futures_channel::oneshot;

use super::reader::Ended;
use super::{StreamKey, Turned};

/// The bytes of events kept for a handler, of all its streams together. Past
/// it a message's event is dropped, and read from the store in its turn.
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
    /// Each caller waiting to hear of the events below a head.
    callers: Vec<(u64, Caller)>,
    /// The first event a message carried since the last step began.
    page: Option<EventPage>,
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

    /// A message came: `stream` has events up to `head`. Its `ticket` is kept,
    /// in place of the one of an earlier delivery.
    pub(super) fn came(
        &mut self,
        stream: &StreamKey,
        head: u64,
        page: Option<EventPage>,
        ticket: Option<T>,
    ) {
        let page = page.filter(|page| self.kept + size(page) <= KEPT);
        if page.is_none() && ticket.is_none() {
            return;
        }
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
        tickets.extend(ticket.map(|ticket| (head, ticket)));
        if root.page.is_none() {
            let added = page.as_ref().map_or(0, size);
            root.page = page;
            self.kept += added;
        }
    }

    /// `caller` waits to hear of the events of `stream` below `head`.
    pub(super) fn called(&mut self, stream: &StreamKey, head: u64, caller: Caller) {
        let root = self.root(stream);
        root.callers.retain(|(_, caller)| !caller.is_canceled());
        root.callers.push((head, caller));
    }

    /// An instance has `stream` from now on. The event a message carried, if
    /// one is kept and stands for all that is owed: who told of the stream and
    /// did not say its head, or waits for it, has it read to its end.
    pub(super) fn begin(&mut self, stream: &StreamKey) -> Option<EventPage> {
        let root = self.root(stream);
        root.running = true;
        let since = std::mem::take(&mut root.since);
        root.tickets.extend(since);
        let page = root.page.take();
        let whole = root.tickets.contains_key(&UNNUMBERED) || !root.callers.is_empty();
        self.kept -= page.as_ref().map_or(0, size);
        page.filter(|_| !whole)
    }

    /// The turn on `stream` ended so. The tickets to answer now.
    pub(super) fn end(&mut self, stream: &StreamKey, how: &Ended) -> Vec<T> {
        let root = self.root(stream);
        let waiting = match how {
            Ended::At { next, more } => {
                let whole = root.tickets.remove(&UNNUMBERED);
                let since = std::mem::take(&mut root.since);
                root.tickets.extend(since);
                let mut waiting = root.tickets.split_off(&(next + 1));
                match (whole, more) {
                    (Some(whole), false) => root.tickets.extend([(UNNUMBERED, whole)]),
                    (Some(whole), true) => drop(waiting.entry(UNNUMBERED).or_insert(whole)),
                    (None, _) => {}
                }
                waiting
            }
            Ended::Stopped { .. } | Ended::Paused | Ended::Away { .. } => BTreeMap::new(),
        };
        let answered = std::mem::replace(&mut root.tickets, waiting);
        self.dropped(stream);
        answered.into_values().collect()
    }

    /// The turn on `stream` did not end: nobody knows what it did, and every
    /// message waits for the next.
    pub(super) fn dropped(&mut self, stream: &StreamKey) {
        self.root(stream).running = false;
        self.settle(stream);
    }

    /// The callers of `stream` that a turn which ended so answers, and what
    /// with. One whose events are not all handled waits for the next.
    pub(super) fn heard(&mut self, stream: &StreamKey, how: &Ended) -> Vec<(Caller, Turned)> {
        let turned = how.turned();
        let callers = std::mem::take(&mut self.root(stream).callers);
        let (heard, waiting) = callers.into_iter().partition(|(head, _)| match how {
            Ended::At { next, .. } => head <= next,
            Ended::Stopped { .. } | Ended::Paused | Ended::Away { .. } => true,
        });
        self.root(stream).callers = waiting;
        self.settle(stream);
        let heard: Vec<(u64, Caller)> = heard;
        let heard = heard.into_iter();
        heard.map(|(_, caller)| (caller, turned.clone())).collect()
    }

    /// Whether a message or a caller of `stream` waits for a turn.
    pub(super) fn awaited(&self, stream: &StreamKey) -> bool {
        self.roots.get(stream).is_some_and(Root::awaited)
    }

    /// Forget `stream` if nothing is kept of it.
    fn settle(&mut self, stream: &StreamKey) {
        let empty = (self.roots.get(stream))
            .is_some_and(|root| !root.awaited() && root.page.is_none() && !root.running);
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
            page: None,
            running: false,
        })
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
