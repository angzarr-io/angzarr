//! [`Events`]: a stream's events, read from the store a book at a time.

use std::sync::Arc;

use angzarr_ports::{is_ended, is_fork, tombstone, Codec, EventRead, Page, StoreError};
use angzarr_proto::v1::EventPage;

use super::StreamKey;
use crate::DecodeOnce;

/// How many events are read at once, and so the most a book holds: one turn
/// of a stream that is far behind, before the others have theirs.
const PAGE: u64 = 64;

/// The store's events, each decoded once whichever handler reads it: one for
/// each store read, shared by its handlers. The store is read every time all
/// the same, so an event a purge deleted is never handed from memory.
///
/// The store is the authoritative one of its streams: the file the events were
/// committed to, or the process that committed them. The hub rests on it. Every
/// event the hub was told of, by a commit or by a [`Feed`](super::Feed), shows
/// in a read that begins afterwards. On a copy that lags, the end of what can
/// be read is not the stream's: a message answered under a mark, whose event is
/// not there yet when the mark goes, would be lost.
pub struct Events<S> {
    store: Arc<S>,
    decoder: DecodeOnce<Arc<dyn Codec>>,
}

/// What a stream has from a handler's position on.
pub(super) enum Read {
    /// Nothing: the position is the stream's end.
    End,
    /// The event at this sequence should be there, and is not.
    Missing(u64),
    /// These.
    Book(Pages),
}

/// Consecutive events of a stream.
pub(super) struct Pages {
    /// The events handed: none where the only ones were a fork.
    pub(super) pages: Vec<Page>,
    /// One past the last event read, handed or not.
    pub(super) next: u64,
    /// The stream's end, as far as was read or told: a store can be behind
    /// what told of the event.
    pub(super) end: u64,
}

impl<S> Events<S> {
    /// The events of `store`, decoded by the application's `codec`; one it
    /// does not decode is carried as its bytes.
    pub fn new(store: Arc<S>, codec: Arc<dyn Codec>) -> Events<S> {
        Events {
            store,
            decoder: DecodeOnce::new(codec),
        }
    }
}

impl<S: EventRead> Events<S> {
    /// `stream`'s next book from the position `from`: one event unless
    /// `many`, with every part of it where the store's reader splits it. It was `told` that the stream has events up to there, so an
    /// end before it is a miss.
    pub(super) async fn book(
        &self,
        stream: &StreamKey,
        from: u64,
        many: bool,
        told: u64,
    ) -> Result<Read, StoreError> {
        let Some(start) = self.own_from(stream, from).await? else {
            return Ok(ended(from, told));
        };
        let most = if many { PAGE } else { 1 };
        let mut at = start;
        let mut span = most;
        loop {
            let to = at.saturating_add(span);
            let read = self.store.read(stream.at(), at, Some(to)).await?;
            let end = read.next_sequence;
            if let Some(first) = read.pages.first() {
                // Cut between two sequences: the parts of one are one event.
                let cut = first.plain_sequence().saturating_add(most);
                let run = run_from(start, read.pages, end);
                let run = run.take_while(|page| page.plain_sequence() < cut);
                return Ok(self.found(stream, start, run, told.max(end)));
            }
            if end <= to {
                // A purge leaves its tombstone, so an end past `start` with
                // nothing before it is events lost.
                return Ok(ended(start, told.max(end)));
            }
            // No event here and one further on: a purge deleted these.
            (at, span) = (to, PAGE);
        }
    }

    /// The event a message of `stream` carried, as the book it is; `told` as of
    /// [`Events::book`].
    pub(super) fn carried(&self, stream: &StreamKey, page: EventPage, told: u64) -> Read {
        let from = page.plain_sequence();
        self.found(stream, from, std::iter::once(page), told.max(from + 1))
    }

    /// `pages`, the first at `start` or past a purge's gap, as a book.
    fn found(
        &self,
        stream: &StreamKey,
        start: u64,
        pages: impl Iterator<Item = EventPage>,
        end: u64,
    ) -> Read {
        let mut next = start;
        let mut handed = Vec::new();
        for page in pages {
            next = page.plain_sequence() + 1;
            if !is_fork(&page) {
                handed.push(self.decoder.page(stream.cover(), page));
            }
        }
        if next == start {
            return Read::Missing(start);
        }
        Read::Book(Pages {
            pages: handed,
            next,
            end,
        })
    }

    /// Where `stream`'s own events begin, for a handler at `from`: an
    /// edition's stream reads its parent's events below its fork, which are
    /// the parent's and never handed as the edition's. Its own fork is the
    /// last of them, for one forked from an edition reads that one's too. None
    /// where it has no fork, and so nothing of its own.
    async fn own_from(&self, stream: &StreamKey, from: u64) -> Result<Option<u64>, StoreError> {
        if from > 0 || stream.at().edition.is_none() {
            return Ok(Some(from));
        }
        let mut fork = None;
        let mut at = 0;
        loop {
            let to = at + PAGE;
            let read = self.store.read(stream.at(), at, Some(to)).await?;
            let last = read.pages.iter().rfind(|page| is_fork(page));
            fork = last.map(EventPage::plain_sequence).or(fork);
            if read.next_sequence <= to {
                return Ok(fork);
            }
            at = to;
        }
    }
}

/// Nothing at `from`: the end, unless there is `told` to be more.
fn ended(from: u64, told: u64) -> Read {
    if from < told {
        return Read::Missing(from);
    }
    Read::End
}

/// `pages` of a stream whose head is `end`, from `start` on, as far as each
/// follows the one before it. A purge deletes events and leaves a gap below
/// its tombstone; of an ended edition it leaves the `EditionEnded` too, which
/// only a tombstone can follow. Any other gap is an event lost.
///
/// The parts an event was split in (upcasting.md, section 7) are at one
/// sequence, and one follows the other.
fn run_from(start: u64, pages: Vec<EventPage>, end: u64) -> impl Iterator<Item = EventPage> {
    let mut expected = start;
    pages.into_iter().take_while(move |page| {
        let sequence = page.plain_sequence();
        let purged = || tombstone::is(page) || (is_ended(page) && sequence + 1 < end);
        let part = page.sequence.is_some_and(|at| at.sub > 0);
        let of_the_last = part && sequence + 1 == expected;
        let follows = of_the_last || sequence == expected || (sequence > expected && purged());
        expected = sequence + 1;
        follows
    })
}

#[cfg(all(test, feature = "purge"))]
#[path = "events.test.rs"]
mod tests;
