//! [`Events`]: a stream's events as they come and, where some are missing, as
//! they are read from the store, a book at a time.

use std::sync::Arc;

use angzarr_ports::{tombstone, Arg, Cause, EventRead, StoreError};
use angzarr_proto::payload;
use angzarr_proto::v1::{reason_args, EventPage};

use super::{Missed, StreamKey, MISSING};

/// How many events are read at once, and so the most a book holds: one turn
/// of a stream that is far behind, before the others have theirs.
pub(super) const PAGE: u64 = 64;

/// The events of a store, as its handlers read them. What one reading brings is
/// decoded once, by the first who looks at it, for every attempt that is given it.
///
/// The store is the authoritative one of its streams: the file the events were
/// committed to, or the process that committed them. The hub rests on it: an
/// event it was told of, by a commit or by a [`Feed`](super::Feed), shows in a
/// read that begins afterwards. Where one does not, and nothing later shows
/// either, no loss is proved: its commit failed once its caller had left, or the store
/// is not the authority after all but a copy that lags, which nothing here can tell.
/// Its stream is held until the store has it, or until the store ends past the first
/// event of what was committed and short of its last: that shows that the commit
/// failed, and is asked only of the store's own commits, never of a feed's messages. An event that is
/// absent though a later one is there is lost, and the store damaged.
pub struct Events<S> {
    store: Arc<S>,
}

/// What there is of a stream from a handler's position on.
pub(super) enum Read {
    /// Nothing: the position is the stream's end.
    End,
    /// These events, and how far the stream goes as far as was read.
    Book(Pages, u64),
}

/// Consecutive events of a stream.
pub(super) struct Pages {
    pub(super) pages: Vec<EventPage>,
    /// One past the last of them; none, where they were to begin.
    pub(super) next: u64,
    /// The first of them was read from the store.
    pub(super) read: bool,
    /// The steps begun for the first of them, if it was known to be missing.
    pub(super) missed: Missed,
}

impl Pages {
    /// None yet, from `next` on.
    pub(super) fn from(next: u64) -> Pages {
        Pages {
            pages: Vec::new(),
            next,
            read: false,
            missed: Missed::default(),
        }
    }

    /// The events `came`, which run on from these, added to them.
    pub(super) fn add(&mut self, came: impl IntoIterator<Item = EventPage>) {
        for page in came {
            self.next = page.plain_sequence() + 1;
            self.pages.push(page);
        }
    }
}

impl<S> Events<S> {
    /// The events of `store`.
    pub fn new(store: Arc<S>) -> Events<S> {
        Events { store }
    }
}

impl<S: EventRead> Events<S> {
    /// `stream`'s next events from the position `from`, at most `most`. `goes_to`
    /// says how far the stream goes as the hub was told, given where the store has
    /// its end: an end before that is no end yet.
    ///
    /// # Errors
    ///
    /// The store's own, and two for an event at `from` that it does not hold, which
    /// no read of it says: [`StoreError::Damaged`] where the stream goes on past it
    /// in the store, and [`StoreError::Unavailable`], as of a store that cannot
    /// answer for now, where only who told of it says so.
    pub(super) async fn book(
        &self,
        stream: &StreamKey,
        from: u64,
        most: u64,
        goes_to: impl FnOnce(u64) -> u64,
    ) -> Result<Read, StoreError> {
        let mut at = from;
        let mut span = most;
        loop {
            let to = at.saturating_add(span);
            let read = self.store.read(stream.at(), at, Some(to)).await?;
            let end = read.next_sequence;
            if let Some(first) = read.pages.first() {
                let cut = first.plain_sequence().saturating_add(most);
                let run = run_from(from, read.pages);
                let run = run.take_while(|page| page.plain_sequence() < cut);
                let mut book = Pages::from(from);
                book.add(run.map(payload::shared));
                book.read = true;
                return match book.pages.is_empty() {
                    true => Err(lost(stream, from)),
                    false => Ok(Read::Book(book, end)),
                };
            }
            if end <= to {
                // A purge leaves its tombstone, so an end past `from` with
                // nothing before it is events lost.
                if from < end {
                    return Err(lost(stream, from));
                }
                return match from < goes_to(end) {
                    true => Err(StoreError::transient(missing(stream, from))),
                    false => Ok(Read::End),
                };
            }
            // No event here and one further on: a purge deleted these.
            (at, span) = (to, PAGE);
        }
    }
}

/// The store lost the event of `stream` at `sequence`: it has a later one.
fn lost(stream: &StreamKey, sequence: u64) -> StoreError {
    StoreError::Damaged {
        cause: missing(stream, sequence),
    }
}

/// The store does not hold the event of `stream` at `sequence`.
fn missing(stream: &StreamKey, sequence: u64) -> Cause {
    let sequence = (reason_args::SEQUENCE, Arg::Uint(sequence));
    let stream = (reason_args::STREAM, Arg::Str(stream.text()));
    Cause::new(MISSING, [sequence, stream])
}

/// `pages` of a stream, from `start` on, as far as each follows the one before
/// it. A purge deletes events and leaves a gap below its tombstone; any other
/// gap is an event lost.
fn run_from(start: u64, pages: Vec<EventPage>) -> impl Iterator<Item = EventPage> {
    let mut expected = start;
    pages.into_iter().take_while(move |page| {
        let sequence = page.plain_sequence();
        let follows = sequence == expected || (sequence > expected && tombstone::is(page));
        expected = sequence + 1;
        follows
    })
}

#[cfg(test)]
#[path = "events.test.rs"]
mod tests;
