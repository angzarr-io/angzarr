//! [`Reads`]: the read engine.

use std::sync::Arc;

use angzarr_coordinator_base::UpcastPages;
use angzarr_ports::dyn_store::DynReadUntilTime;
use angzarr_ports::{EventRead, ListStreams, StreamRef};
use angzarr_proto::uuid::Uuid as StreamUuid;
use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence};

use crate::{Invalid, Limits, ReadError, Select};

/// What the engine needs of a store, and no write: every
/// [`EventStore`](angzarr_ports::EventStore) with the opt-in reads is one,
/// and so is a handle that can only read.
pub trait ReadPorts: EventRead + ListStreams {}

impl<T: EventRead + ListStreams> ReadPorts for T {}

/// A query (`Query`, without its transport): the cover names the stream
/// (aggregate and root required), `select` which of its pages.
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub cover: Cover,
    pub select: Select,
}

/// The read engine over a store's read ports.
pub struct Reads<S> {
    store: S,
    limits: Limits,
    upcast: Option<Arc<dyn UpcastPages>>,
    time: Option<Arc<dyn DynReadUntilTime>>,
}

impl<S: ReadPorts> Reads<S> {
    /// An engine over `store`: default [`Limits`], no upcaster, no time
    /// port.
    pub fn new(store: S) -> Reads<S> {
        Reads {
            store,
            limits: Limits::DEFAULT,
            upcast: None,
            time: None,
        }
    }

    /// Books of at most `limits`.
    pub fn with_limits(mut self, limits: Limits) -> Reads<S> {
        self.limits = limits;
        self
    }

    /// Every page answered passes `upcast` first.
    pub fn with_upcast(mut self, upcast: Arc<dyn UpcastPages>) -> Reads<S> {
        self.upcast = Some(upcast);
        self
    }

    /// `AsOfTime` of a stream is read by `port`, not by reading the stream
    /// and cutting it.
    pub fn with_time(mut self, port: Arc<dyn DynReadUntilTime>) -> Reads<S> {
        self.time = Some(port);
        self
    }

    /// The store the engine reads: for a frontend that also asks it what
    /// the engine does not (a follower's change token or commit push).
    pub fn store(&self) -> &S {
        &self.store
    }

    /// GetEvents: the books `query` selects, each within the limits. All carry
    /// the one next sequence: the one after the last event selected (C-2121),
    /// whatever more the stream has. There is at least one: when the stream
    /// holds nothing selected it is empty, and its next sequence is the
    /// stream's head, 0 for an absent stream.
    pub async fn events(&self, query: &Query) -> Result<Vec<EventBook>, ReadError> {
        Ok(self.books(self.stream(query).await?))
    }

    /// The books of `pages`, events that a commit wrote to `stream`, whose head
    /// is then `head`: as [`events`](Self::events) answers them, with no read of
    /// the store.
    pub async fn written(
        &self,
        stream: &Cover,
        pages: Vec<EventPage>,
        head: u64,
    ) -> Result<Vec<EventBook>, ReadError> {
        Ok(self.books(Stream {
            next_sequence: next_after(&pages, head),
            pages: self.upcast(&stream.aggregate, pages).await?,
            cover: stream.clone(),
        }))
    }

    /// GetEventBook: the one book `query` selects. A read that needs more
    /// than one book is RESOURCE_EXHAUSTED (a unary answer cannot chunk).
    pub async fn event_book(&self, query: &Query) -> Result<EventBook, ReadError> {
        let stream = self.stream(query).await?;
        let pages = stream.pages.len() as u64;
        let mut books = self.books(stream);
        if books.len() > 1 {
            return Err(Invalid::TooLarge {
                books: books.len() as u64,
                pages,
                max_pages: self.limits.max_pages as u64,
                max_bytes: self.limits.max_bytes as u64,
            }
            .into());
        }
        Ok(books.remove(0))
    }

    /// ListStreams: one cover per stream, of every
    /// aggregate or of `aggregate` alone (decision 14.128), each with its
    /// head, the sequence its next event takes (decision 14.166).
    pub async fn list_streams(
        &self,
        aggregate: Option<&str>,
    ) -> Result<Vec<(Cover, u64)>, ReadError> {
        Ok(ListStreams::list_streams(&self.store, aggregate).await?)
    }

    /// The stream `query` names, validated, as its selection reads it, and
    /// upcast.
    async fn stream(&self, query: &Query) -> Result<Stream, ReadError> {
        let cover = &query.cover;
        if cover.aggregate.is_empty() {
            return Err(Invalid::NoAggregate.into());
        }
        let root = cover.root.as_ref().ok_or(Invalid::NoTarget)?;
        let root = StreamUuid::try_from(root).map_err(|_| Invalid::BadRoot)?;
        Invalid::known_edition(cover)?;
        let stream = StreamRef::main(&cover.aggregate, root);
        let select = &query.select;
        let cover = stream.to_cover();
        let slice = match (select, &self.time) {
            (Select::AsOfTime(time), Some(port)) => port.read_until_time(stream, *time).await?,
            _ => {
                let (from, to) = select.bounds();
                EventRead::read(&self.store, stream, from, to).await?
            }
        };
        let mut pages = slice.pages;
        pages.retain(|page| select.keeps(page));
        Ok(Stream {
            next_sequence: next_after(&pages, slice.next_sequence),
            pages: self.upcast(stream.aggregate, pages).await?,
            cover,
        })
    }

    /// `pages` of `aggregate`, through the upcaster when there is one (and
    /// there is a page).
    async fn upcast(
        &self,
        aggregate: &str,
        pages: Vec<EventPage>,
    ) -> Result<Vec<EventPage>, ReadError> {
        match &self.upcast {
            Some(upcast) if !pages.is_empty() => Ok(upcast.upcast_pages(aggregate, pages).await?),
            _ => Ok(pages),
        }
    }

    /// `stream`'s books: its pages cut within the limits, one empty book
    /// when there is none.
    fn books(&self, stream: Stream) -> Vec<EventBook> {
        let Stream {
            cover,
            pages,
            next_sequence,
        } = stream;
        let chunks = self.limits.chunks(pages);
        if chunks.is_empty() {
            return vec![EventBook {
                cover: Some(cover),
                next_sequence: Some(Sequence::at(next_sequence)),
                ..EventBook::default()
            }];
        }
        chunks
            .into_iter()
            .map(|pages| EventBook {
                cover: Some(cover.clone()),
                pages,
                next_sequence: Some(Sequence::at(next_sequence)),
                ..EventBook::default()
            })
            .collect()
    }
}

/// The next sequence of an answer of `pages`, as stored, of a stream whose head
/// is `head`: the one after the last of them, or, with none, the head.
fn next_after(pages: &[EventPage], head: u64) -> u64 {
    pages.last().map_or(head, |last| last.plain_sequence() + 1)
}

/// One stream as read, or as written: its pages as selected and upcast, and the
/// answer's next sequence ([`next_after`]).
struct Stream {
    cover: Cover,
    pages: Vec<EventPage>,
    next_sequence: u64,
}

#[cfg(test)]
#[path = "reads.test.rs"]
mod tests;
