//! [`Mail`]: what the publisher knows of each stream that has something for the broker.
//! Plain state: no lock, clock or I/O.
//!
//! The entries in the store are the truth, and this is a help: the events that came with
//! their saves, so that they are not read, and whether the store has to be asked which
//! events wait. A stream on which nothing waits leaves nothing here.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::trace::{Causes, TraceContext};
use angzarr_ports::{tombstone, Touched, WAITING_PAGE};
use angzarr_proto::v1::EventPage;
use angzarr_proto::CodedError;

use crate::event_hub::opening::STREAMS;
use crate::event_hub::StreamKey;
use crate::PublishFault;

/// The bytes of events ([`EventPage::size`]) that are kept, of all streams together. One that
/// comes past it is read from the store in its turn.
const KEPT: usize = 1 << 20;

/// An event that the broker did not take, and why.
pub(super) type Refused = (u64, CodedError);

/// The events of a turn.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Page {
    pub(super) events: Vec<u64>,
    /// The store named them, which had been asked for so often by then.
    named_at: Option<u64>,
}

impl Page {
    /// Whether more may wait behind these.
    fn is_full(&self) -> bool {
        self.events.len() >= WAITING_PAGE
    }
}

/// What became of them.
#[derive(Default)]
pub(super) struct Sent {
    pub(super) taken: Vec<u64>,
    /// The first that was refused.
    pub(super) refused: Option<Refused>,
    /// The broker was to have one of them.
    pub(super) tried: bool,
}

/// Where a turn left its stream.
#[derive(Debug, PartialEq)]
pub(super) enum Left {
    /// The sweep is not over.
    More,
    /// Nothing is left that it knew of.
    Nothing,
    /// The sweep is over, and this was the first refused in it.
    Refused(Refused),
}

/// The sweeps of a stream that failed.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Failing {
    /// So many in a row, each after a pause.
    pub(super) failures: u32,
    /// How long the pause still is.
    pub(super) left: Duration,
}

/// One stream.
#[derive(Default)]
struct Waits {
    /// The events that wait, as far as they are kept.
    pages: BTreeMap<u64, Arc<EventPage>>,
    causes: Causes,
    /// How often the store was to be asked what waits, and up to which of these it was.
    /// More of the first: the pages may not be all that waits.
    ask: u64,
    asked: u64,
    /// A write whose answer was lost may still be landing, as the store was to be asked for
    /// so often.
    unsure: Option<u64>,
    /// The first sequence that no delete told of here took.
    deleted: u64,
    /// Where the sweep goes on.
    at: u64,
    /// The first event refused in the sweep.
    refused: Option<Refused>,
    /// One that was refused in the sweep could not be kept.
    lacks: bool,
    /// How many sweeps failed in a row, and when the pause after the last is over.
    failures: u32,
    due: Duration,
}

impl Waits {
    fn is_over(&self) -> bool {
        self.pages.is_empty() && self.ask == self.asked && self.at == 0
    }
}

/// See the module.
#[derive(Default)]
pub(super) struct Mail {
    streams: HashMap<StreamKey, Waits>,
    /// The bytes of the pages kept.
    kept: usize,
    /// The streams whose last turn that tried the broker found it away, none of any stream
    /// having found it there since. **Each has a turn to come that nothing else has to happen
    /// for**: its next sweep after the pause, or, while it has more to send, the turn that
    /// whoever takes it up gives it. That turn tries the broker, or takes the stream out of
    /// here ([`Mail::end`]). So whoever waits for the broker to be there is told in the end.
    away: HashSet<StreamKey>,
    /// Those whose next event the broker had no room for as it was last to have it. Each has its
    /// next sweep after the pause.
    full: HashSet<StreamKey>,
}

impl Mail {
    /// `stream` was told of. The events that came along are kept, as far as there is room; if
    /// these and those kept before are not all that `touched` says, the store is to be asked. A
    /// delete stands for every event before it.
    pub(super) fn told(&mut self, stream: &StreamKey, touched: &Touched) {
        let waits = self.streams.entry(stream.clone()).or_default();
        let kept = waits.pages.last_key_value();
        let kept = kept.map_or(0, |(sequence, _)| sequence + 1);
        waits.causes.add_after(kept, &touched.causes);
        for page in &touched.pages {
            let sequence = page.plain_sequence();
            if tombstone::is(page) {
                self.deleted(stream, sequence);
            }
            self.keep(stream, page);
        }
        let waits = self.waits(stream);
        let all = touched.head.saturating_sub(touched.from);
        let known = match all {
            0 => 0,
            _ => waits.pages.range(touched.from..touched.head).count() as u64,
        };
        if all == 0 || known < all {
            waits.ask += 1;
        }
        if touched.head == 0 {
            waits.unsure = Some(waits.ask);
        }
    }

    /// Everything before the event at `sequence`, a delete's tombstone, is gone.
    fn deleted(&mut self, stream: &StreamKey, sequence: u64) {
        let waits = self.waits(stream);
        waits.deleted = waits.deleted.max(sequence);
        let before: Vec<u64> = waits.pages.range(..sequence).map(|(at, _)| *at).collect();
        self.forget(stream, &before);
    }

    /// Keep `page`, if there is room: whether there was. One that was deleted needs none.
    fn keep(&mut self, stream: &StreamKey, page: &Arc<EventPage>) -> bool {
        let (sequence, size) = (page.plain_sequence(), page.size());
        let room = self.kept + size <= KEPT;
        let waits = self.waits(stream);
        if sequence < waits.deleted || waits.pages.contains_key(&sequence) {
            return true;
        }
        if room {
            waits.pages.insert(sequence, Arc::clone(page));
            self.kept += size;
        }
        room
    }

    fn forget(&mut self, stream: &StreamKey, events: &[u64]) {
        let pages = &mut self.waits(stream).pages;
        let gone = events.iter().filter_map(|sequence| pages.remove(sequence));
        let bytes: usize = gone.map(|page| page.size()).sum();
        self.kept -= bytes;
    }

    /// The next page of the sweep of `stream`, where the pages kept are all that waits; if
    /// they may not be, where the store is to be asked from.
    pub(super) fn page(&mut self, stream: &StreamKey) -> Result<Page, Ask> {
        let waits = self.waits(stream);
        let kept = waits.pages.range(waits.at..).map(|(sequence, _)| *sequence);
        if waits.ask == waits.asked {
            let events = kept.take(WAITING_PAGE).collect();
            return Ok(Page {
                events,
                named_at: None,
            });
        }
        Err(Ask {
            from: waits.at,
            ask: waits.ask,
            unsure: waits.unsure,
            kept: kept.collect(),
        })
    }

    /// The write that `asked` was unsure of has ended.
    pub(super) fn ended(&mut self, stream: &StreamKey, asked: &Ask) {
        let unsure = &mut self.waits(stream).unsure;
        unsure.take_if(|unsure| Some(*unsure) == asked.unsure);
    }

    /// The store answered `asked` with `events`: what was kept by then, and is not among
    /// them, another copy has sent, or a delete took.
    pub(super) fn answered(&mut self, stream: &StreamKey, asked: Ask, events: Vec<u64>) -> Page {
        let page = Page {
            events,
            named_at: Some(asked.ask),
        };
        let last = page.events.last().copied().filter(|_| page.is_full());
        let gone =
            |kept: &u64| !page.events.contains(kept) && last.is_none_or(|last| *kept <= last);
        let gone: Vec<u64> = asked.kept.into_iter().filter(gone).collect();
        self.forget(stream, &gone);
        page
    }

    /// Those of `events` that are not kept.
    pub(super) fn missing(&mut self, stream: &StreamKey, events: &[u64]) -> Vec<u64> {
        let pages = &self.waits(stream).pages;
        let missing = events.iter().filter(|event| !pages.contains_key(event));
        missing.copied().collect()
    }

    /// The event of `stream` at `sequence`, kept or `read`, and its trace, to be sent now;
    /// none, if it is deleted.
    pub(super) fn due(
        &mut self,
        stream: &StreamKey,
        sequence: u64,
        read: Option<&Arc<EventPage>>,
    ) -> Option<(Arc<EventPage>, Option<Arc<TraceContext>>)> {
        let waits = self.waits(stream);
        let page = waits.pages.get(&sequence).or(read)?;
        let sends = sequence >= waits.deleted || tombstone::is(page);
        sends.then(|| (Arc::clone(page), waits.causes.of(sequence).cloned()))
    }

    /// The broker did not take `page`; none, the store has lost it. It is kept for the next
    /// sweep.
    pub(super) fn refused(&mut self, stream: &StreamKey, page: Option<&Arc<EventPage>>) {
        let kept = page.is_some_and(|page| self.keep(stream, page));
        self.waits(stream).lacks |= !kept;
    }

    /// The broker was to have an event of `stream`, and did not take it for `fault`; none, it
    /// did. One that is full or refuses the event is there.
    pub(super) fn found(&mut self, stream: &StreamKey, fault: Option<PublishFault>) {
        self.full.remove(stream);
        match fault {
            Some(PublishFault::Away) => drop(self.away.insert(stream.clone())),
            Some(PublishFault::Full) => {
                self.away.clear();
                self.full.insert(stream.clone());
            }
            Some(PublishFault::Refused) | None => self.away.clear(),
        }
    }

    /// Whether the broker had no room for the next event of `stream`.
    pub(super) fn is_full(&self, stream: &StreamKey) -> bool {
        self.full.contains(stream)
    }

    /// The entries of `taken` are gone.
    pub(super) fn gone(&mut self, stream: &StreamKey, taken: &[u64]) {
        self.forget(stream, taken);
        let waits = self.waits(stream);
        let next = waits.pages.first_key_value().map(|(sequence, _)| *sequence);
        let next = next.or_else(|| taken.last().map(|last| last + 1));
        waits.causes.passed(next.unwrap_or(0));
    }

    /// The turn on `stream` that had `page` is over, and came to `sent`.
    pub(super) fn end(&mut self, stream: &StreamKey, page: &Page, sent: Sent) -> Left {
        if !sent.tried {
            self.away.remove(stream);
            self.full.remove(stream);
        }
        let nothing = sent.taken.is_empty() && self.away.contains(stream);
        let ends = nothing || self.is_full(stream);
        let waits = self.waits(stream);
        waits.refused = waits.refused.take().or(sent.refused);
        match page.events.last() {
            Some(last) if page.is_full() && !ends => {
                waits.at = last + 1;
                return Left::More;
            }
            _ => waits.at = 0,
        }
        let refused = waits.refused.take();
        if refused.is_none() {
            (waits.failures, waits.due) = (0, Duration::ZERO);
        }
        // What is behind the page was not looked at, and what is not kept has to be named.
        let lacks = std::mem::take(&mut waits.lacks) || page.is_full();
        if let Some(ask) = page.named_at.filter(|_| !lacks) {
            waits.asked = ask;
        }
        if waits.is_over() {
            self.streams.remove(stream);
        }
        refused.map_or(Left::Nothing, Left::Refused)
    }

    /// A sweep of `stream` failed at `now`, after which one that failed so many times in a row
    /// waits for as long as `pause` says. One that a new event began before a pause was over
    /// is no further failure, and leaves the pause its end: else many saves in a short outage
    /// would have the stream wait long after it. The next sweep asks the store what waits:
    /// by then another copy may have sent it, or deleted the stream.
    pub(super) fn failed(
        &mut self,
        stream: &StreamKey,
        now: Duration,
        pause: impl FnOnce(u32) -> Duration,
    ) -> Failing {
        let waits = self.waits(stream);
        // What is kept is as old as the pause will be.
        waits.ask += 1;
        if waits.due <= now {
            waits.due = now.saturating_add(pause(waits.failures));
            waits.failures = waits.failures.saturating_add(1);
        }
        Failing {
            failures: waits.failures,
            left: waits.due.saturating_sub(now),
        }
    }

    /// Whether the last sweep of `stream` failed.
    pub(super) fn is_held(&self, stream: &StreamKey) -> bool {
        let waits = self.streams.get(stream);
        waits.is_some_and(|waits| waits.failures > 0)
    }

    /// Whether something of `stream` waits here: it is being swept, or is to be.
    pub(super) fn has(&self, stream: &StreamKey) -> bool {
        self.streams.contains_key(stream)
    }

    /// Whether the broker is away, as far as anybody knows here.
    pub(super) fn is_away(&self) -> bool {
        !self.away.is_empty()
    }

    /// Whether there is a use in more streams: the broker is not away, and fewer of them than a
    /// start has in hand wait for room there. So those of one handler whose queue is full hold no
    /// start up, unless they are that many.
    pub(super) fn has_use_for_more(&self) -> bool {
        !self.is_away() && self.full.len() < STREAMS
    }

    fn waits(&mut self, stream: &StreamKey) -> &mut Waits {
        self.streams.entry(stream.clone()).or_default()
    }
}

/// What the store is to be asked: which events of a stream wait.
pub(super) struct Ask {
    pub(super) from: u64,
    ask: u64,
    /// Which write may still be landing.
    pub(super) unsure: Option<u64>,
    /// Those that are kept here.
    kept: Vec<u64>,
}

#[cfg(test)]
#[path = "mail.test.rs"]
mod tests;
