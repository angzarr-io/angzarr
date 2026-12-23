//! [`Reads`]: the read engine.

use std::sync::Arc;

use angzarr_coordinator_base::UpcastPages;
use angzarr_ports::dyn_store::DynReadUntilTime;
use angzarr_ports::{
    EditionKnown, EventRead, ListStreams, ReadByCorrelation, StoreError, StreamRef,
};
use angzarr_proto::uuid::Uuid as StreamUuid;
use angzarr_proto::v1::{Cover, EventBook, EventPage, Sequence, Uuid};

use crate::{Invalid, Limits, ReadError, Select};

/// What the engine needs of a store, and no write: every
/// [`EventStore`](angzarr_ports::EventStore) with the opt-in reads is one,
/// and so is a handle that can only read.
pub trait ReadPorts: EventRead + ReadByCorrelation + ListStreams + EditionKnown {}

impl<T: EventRead + ReadByCorrelation + ListStreams + EditionKnown> ReadPorts for T {}

/// A query (`Query`, without its transport): the cover selects the stream
/// (aggregate required; root, or a correlation, or both), `select` which of its
/// pages, and `correlation` keeps only the pages of that correlation. A
/// correlation is the wire's `Uuid`, so a malformed one is reachable.
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub cover: Cover,
    pub select: Select,
    pub correlation: Option<Uuid>,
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

    /// GetEvents: the books `query` selects, each within the limits. A
    /// stream (a cover with a root) answers at least one book, empty at the
    /// head when it holds nothing selected, and empty at 0 when it is
    /// absent; an aggregate and a correlation answer one stream's books per
    /// matching stream, none when none match.
    pub async fn events(&self, query: &Query) -> Result<Vec<EventBook>, ReadError> {
        Ok(self.books(self.streams(query).await?))
    }

    /// GetEventBook: the one book `query` selects. A read that needs more
    /// than one book is RESOURCE_EXHAUSTED (a unary answer cannot chunk), an
    /// aggregate and correlation answered by several streams is refused, and
    /// by none is the empty book under the query's cover.
    pub async fn event_book(&self, query: &Query) -> Result<EventBook, ReadError> {
        let mut streams = self.streams(query).await?;
        match streams.len() {
            0 => Ok(empty_book(query.cover.clone(), 0)),
            1 => {
                let pages = streams[0].pages.len() as u64;
                let mut books = self.books(std::mem::take(&mut streams));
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
            streams => Err(Invalid::ManyStreams {
                streams: streams as u64,
            }
            .into()),
        }
    }

    /// GetCorrelatedEvents: one book per stream holding pages of
    /// `correlation`, in every aggregate, on `edition`'s timeline, each within
    /// the limits; none when the correlation has no events.
    pub async fn correlated(
        &self,
        correlation: Option<&Uuid>,
        edition: Option<&str>,
    ) -> Result<Vec<EventBook>, ReadError> {
        let correlation = correlation_id(correlation)?;
        let streams = self.by_correlation(None, edition, correlation).await?;
        Ok(self.books(streams))
    }

    /// ListStreams: one cover per stream, every edition's, of every
    /// aggregate or of `aggregate` alone (decision 14.128), each with its
    /// head, the sequence its next event takes (decision 14.166).
    pub async fn list_streams(
        &self,
        aggregate: Option<&str>,
    ) -> Result<Vec<(Cover, u64)>, ReadError> {
        Ok(ListStreams::list_streams(&self.store, aggregate).await?)
    }

    /// The streams `query` selects, validated and upcast.
    async fn streams(&self, query: &Query) -> Result<Vec<Stream>, ReadError> {
        let cover = &query.cover;
        if cover.aggregate.is_empty() {
            return Err(Invalid::NoAggregate.into());
        }
        let root = match &cover.root {
            Some(root) => Some(StreamUuid::try_from(root).map_err(|_| Invalid::BadRoot)?),
            None => None,
        };
        if cover.edition.as_deref() == Some("") {
            return Err(Invalid::EmptyEdition.into());
        }
        let correlation = query
            .correlation
            .as_ref()
            .map(|id| correlation_id(Some(id)))
            .transpose()?;
        match (root, correlation) {
            (Some(root), correlation) => {
                let stream = StreamRef {
                    aggregate: &cover.aggregate,
                    edition: cover.edition.as_deref(),
                    root,
                };
                Ok(vec![self.stream(stream, &query.select, correlation).await?])
            }
            (None, Some(correlation)) => {
                let streams = self
                    .by_correlation(
                        Some(&cover.aggregate),
                        cover.edition.as_deref(),
                        correlation,
                    )
                    .await?;
                Ok(streams
                    .into_iter()
                    .filter_map(|mut stream| {
                        stream.pages.retain(|page| query.select.keeps(page));
                        (!stream.pages.is_empty()).then_some(stream)
                    })
                    .collect())
            }
            (None, None) => Err(Invalid::NoTarget.into()),
        }
    }

    /// One stream, as the selection reads it (and `correlation` keeps its
    /// pages).
    async fn stream(
        &self,
        stream: StreamRef<'_>,
        select: &Select,
        correlation: Option<StreamUuid>,
    ) -> Result<Stream, ReadError> {
        let cover = stream.to_cover();
        self.known(stream.edition, &cover).await?;
        let slice = match (select, &self.time) {
            (Select::AsOfTime(time), Some(port)) => port.read_until_time(stream, time).await?,
            _ => {
                let (from, to) = select.bounds();
                EventRead::read(&self.store, stream, from, to).await?
            }
        };
        let mut pages = slice.pages;
        pages.retain(|page| select.keeps(page));
        if let Some(correlation) = correlation {
            pages.retain(|page| in_correlation(page, correlation));
        }
        Ok(Stream {
            pages: self.upcast(stream.aggregate, pages).await?,
            cover,
            next_sequence: slice.next_sequence,
        })
    }

    /// The streams holding pages of `correlation` (of `aggregate`, when
    /// given), upcast.
    async fn by_correlation(
        &self,
        aggregate: Option<&str>,
        edition: Option<&str>,
        correlation: StreamUuid,
    ) -> Result<Vec<Stream>, ReadError> {
        if edition == Some("") {
            return Err(Invalid::EmptyEdition.into());
        }
        let asked = Cover {
            aggregate: aggregate.unwrap_or_default().to_string(),
            root: None,
            edition: edition.map(str::to_string),
        };
        self.known(edition, &asked).await?;
        let books =
            ReadByCorrelation::read_by_correlation(&self.store, aggregate, edition, correlation)
                .await?;
        let mut streams = Vec::new();
        for book in books {
            let cover = book.cover.unwrap_or_default();
            let pages = self.upcast(&cover.aggregate, book.pages).await?;
            streams.push(Stream {
                cover,
                pages,
                next_sequence: book.next_sequence.map_or(0, |at| at.sequence),
            });
        }
        Ok(streams)
    }

    /// An edition no fork of exists is NOT_FOUND; main is never asked.
    async fn known(&self, edition: Option<&str>, asked: &Cover) -> Result<(), ReadError> {
        match edition {
            Some(name) if !EditionKnown::edition_known(&self.store, name).await? => {
                Err(StoreError::unknown_edition(asked.clone()).into())
            }
            _ => Ok(()),
        }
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

    /// Every stream's books: its pages cut within the limits, an empty
    /// stream one empty book at its head.
    fn books(&self, streams: Vec<Stream>) -> Vec<EventBook> {
        streams
            .into_iter()
            .flat_map(|stream| {
                let Stream {
                    cover,
                    pages,
                    next_sequence,
                } = stream;
                let chunks = self.limits.chunks(pages);
                if chunks.is_empty() {
                    return vec![empty_book(cover, next_sequence)];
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
            })
            .collect()
    }
}

/// One stream as read: its pages as selected and upcast, and its head.
struct Stream {
    cover: Cover,
    pages: Vec<EventPage>,
    next_sequence: u64,
}

fn empty_book(cover: Cover, next_sequence: u64) -> EventBook {
    EventBook {
        cover: Some(cover),
        pages: Vec::new(),
        next_sequence: Some(Sequence::at(next_sequence)),
        ..EventBook::default()
    }
}

/// A correlation as the store takes it: set and 16 bytes.
fn correlation_id(id: Option<&Uuid>) -> Result<StreamUuid, Invalid> {
    id.and_then(|id| StreamUuid::try_from(id).ok())
        .ok_or(Invalid::BadCorrelation)
}

/// Whether `page` belongs to `correlation`.
fn in_correlation(page: &EventPage, correlation: StreamUuid) -> bool {
    page.meta
        .as_ref()
        .and_then(|meta| meta.correlation_id.as_ref())
        .and_then(|id| StreamUuid::try_from(id).ok())
        == Some(correlation)
}

#[cfg(test)]
#[path = "reads.test.rs"]
mod tests;
