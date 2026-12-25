//! [`Events`]: a stream's events, read from the store a book at a time.

use std::sync::Arc;

use angzarr_ports::{tombstone, Codec, EventRead, Page, StoreError};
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
/// be read is not the stream's: an event told of is held for as missing until
/// the copy has it.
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
    /// The events handed, at least one.
    pub(super) pages: Vec<Page>,
    /// One past the last event handed.
    pub(super) next: u64,
    /// The stream's end, as far as was read or told: a store can be behind
    /// what told of the event.
    pub(super) end: u64,
    /// The stream's end as far as was read.
    pub(super) seen: u64,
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
    /// `many`. It was `told` that the stream has events up to there, so an
    /// end before it is a miss.
    pub(super) async fn book(
        &self,
        stream: &StreamKey,
        from: u64,
        many: bool,
        told: u64,
    ) -> Result<Read, StoreError> {
        let most = if many { PAGE } else { 1 };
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
                return Ok(self.found(stream, from, run, (told, end)));
            }
            if end <= to {
                // A purge leaves its tombstone, so an end past `from` with
                // nothing before it is events lost.
                return Ok(ended(from, told.max(end)));
            }
            // No event here and one further on: a purge deleted these.
            (at, span) = (to, PAGE);
        }
    }

    /// The event a message of `stream` carried, as the book it is; `told` as of
    /// [`Events::book`].
    pub(super) fn carried(&self, stream: &StreamKey, page: EventPage, told: u64) -> Read {
        let from = page.plain_sequence();
        self.found(stream, from, std::iter::once(page), (told, from + 1))
    }

    /// `pages`, the first at `start` or past a purge's gap, as a book of a
    /// stream `told` and `seen` to have events up to there.
    fn found(
        &self,
        stream: &StreamKey,
        start: u64,
        pages: impl Iterator<Item = EventPage>,
        (told, seen): (u64, u64),
    ) -> Read {
        let mut next = start;
        let mut handed = Vec::new();
        for page in pages {
            next = page.plain_sequence() + 1;
            handed.push(self.decoder.page(stream.cover(), page));
        }
        if next == start {
            return Read::Missing(start);
        }
        Read::Book(Pages {
            pages: handed,
            next,
            end: told.max(seen),
            seen,
        })
    }
}

/// Nothing at `from`: the end, unless there is `told` to be more.
fn ended(from: u64, told: u64) -> Read {
    if from < told {
        return Read::Missing(from);
    }
    Read::End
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

#[cfg(all(test, feature = "purge"))]
#[path = "events.test.rs"]
mod tests;
