//! `EventQueryService`: `GetEvents` and `ListStreams` (with its aggregate
//! filter) through the gate onto the reads engine; the other RPCs are
//! UNIMPLEMENTED with a typed status.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::slice::from_ref;

use angzarr_coordinator::{Gate, Reach, ReadOp, Served, Session};
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{Cover, EventBook, Sequence};
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
use angzarr_proto_transport_distributed::v1::temporal_query::PointInTime;
use angzarr_proto_transport_distributed::v1::{
    query, CorrelationQuery, ListStreamsRequest, Query, StreamHead,
};
use angzarr_reads::{Query as ReadQuery, ReadError, ReadPorts, Reads, Select};
use tonic::{Request, Response, Status};

use crate::edge::{read_denied, unimplemented, Presented};
use crate::{status_of, Edge};

/// The read half a coordinator serves: the aggregates it reaches and the
/// engine that answers `GetEvents`.
pub trait Queries: Served + MaybeSend + MaybeSync {
    /// The books of `query`, chunked under the engine's limits.
    fn events<'a>(
        &'a self,
        query: &'a ReadQuery,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>>;

    /// Every stream of `aggregate` (every aggregate when `None`) the store holds,
    /// one cover each with its head, for `ListStreams` (decision 14.166).
    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>>;

    /// Whether some stream is forked into edition `name`.
    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>>;
}

/// A [`Reads`] engine and the reach it serves each aggregate at.
pub struct ServedReads<S> {
    pub(crate) reads: Reads<S>,
    served: BTreeMap<String, Reach>,
}

impl<S: ReadPorts> ServedReads<S> {
    /// `reads`, serving the aggregates in `served`.
    pub fn new(reads: Reads<S>, served: BTreeMap<String, Reach>) -> ServedReads<S> {
        ServedReads { reads, served }
    }
}

impl<S> Served for ServedReads<S> {
    fn reach(&self, aggregate: &str) -> Reach {
        self.served.reach(aggregate)
    }
}

impl<S: ReadPorts + MaybeSend + MaybeSync> Queries for ServedReads<S> {
    fn events<'a>(
        &'a self,
        query: &'a ReadQuery,
    ) -> BoxFuture<'a, Result<Vec<EventBook>, ReadError>> {
        Box::pin(async move { self.reads.events(query).await })
    }

    fn streams<'a>(
        &'a self,
        aggregate: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<(Cover, u64)>, ReadError>> {
        Box::pin(async move { self.reads.list_streams(aggregate).await })
    }

    fn edition_known<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, ReadError>> {
        Box::pin(async move {
            Ok(angzarr_ports::EditionKnown::edition_known(self.reads.store(), name).await?)
        })
    }
}

type Books =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<EventBook, Status>> + Send>>;
type Heads =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<StreamHead, Status>> + Send>>;

/// A wire position as the stored event's plain sequence: the reads engine
/// selects whole stored events (a split's parts travel together), and an
/// unset one is 0, the stream's start.
fn plain(at: Option<Sequence>) -> u64 {
    at.map_or(0, |at| at.sequence)
}

/// The wire query as the reads engine's: which pages of the stream, from
/// which correlation. An unset selection is every page.
fn read_query(query: Query) -> ReadQuery {
    let select = match query.selection {
        None => Select::All,
        Some(query::Selection::Range(range)) => Select::Range {
            from: plain(range.lower),
            to: range.upper.map(|upper| upper.sequence),
        },
        Some(query::Selection::Sequences(set)) => {
            Select::Sequences(set.values.into_iter().map(|at| at.sequence).collect())
        }
        Some(query::Selection::Temporal(temporal)) => match temporal.point_in_time {
            Some(PointInTime::AsOfSequence(sequence)) => {
                Select::AsOfSequence(plain(Some(sequence)))
            }
            Some(PointInTime::AsOfTime(time)) => Select::AsOfTime(time),
            None => Select::All,
        },
    };
    ReadQuery {
        cover: query.cover.unwrap_or_default(),
        select,
        correlation: query.correlation_id,
    }
}

impl<C, R: Queries, G: Gate> Edge<C, R, G> {
    /// GetEvents of a query that names no root (a read by correlation): it
    /// names no stream, so the gate is asked of the operation alone, and
    /// then, as ListStreams and a subscription are, of each stream the read
    /// finds; a book of a stream it may not see is dropped, never errored,
    /// and nothing of it is audited. A caller that may not read events at
    /// all is PERMISSION_DENIED.
    async fn root_less_events(
        &self,
        session: &Session<'_, C, R, G>,
        query: &ReadQuery,
    ) -> Result<Response<Books>, Status> {
        if let Err(denied) = session.authorize_streams(ReadOp::Events, &[]) {
            read_denied(&denied, ReadOp::Events)?;
        }
        let mut books = self
            .coordinator
            .reads()
            .events(query)
            .await
            .map_err(|failure| status_of(&failure))?;
        books.retain(|book| {
            book.cover
                .as_ref()
                .is_some_and(|cover| session.may_see(ReadOp::Events, cover))
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(
            books.into_iter().map(Ok),
        ))))
    }
}

#[tonic::async_trait]
impl<C, R, G> EventQueryService for Edge<C, R, G>
where
    C: Send + Sync + 'static,
    R: Queries + 'static,
    G: Gate + 'static,
{
    async fn get_event_book(
        &self,
        _request: Request<Query>,
    ) -> Result<Response<EventBook>, Status> {
        Err(unimplemented("get_event_book"))
    }

    type GetEventsStream = Books;

    /// The books of the query. A query naming a stream (a root) is asked of
    /// the gate as a whole: a stream the caller may not read is
    /// PERMISSION_DENIED, one beyond the arrival's reach an absent one. A
    /// query naming none (a read by correlation) answers only the streams
    /// the caller may see ([`Session::may_see`]), as ListStreams does.
    async fn get_events(&self, request: Request<Query>) -> Result<Response<Books>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        // A read is asked of the gate as a write is: a revoked identity is
        // refused here too (UNAUTHENTICATED, shown).
        if !session.still_valid().await {
            return Err(status_of(&angzarr_coordinator::Unauthenticated.coded()));
        }
        let query = read_query(request.into_inner());
        if query.cover.root.is_none() {
            return self.root_less_events(&session, &query).await;
        }
        let books = match session.authorize_streams(ReadOp::Events, from_ref(&query.cover)) {
            Ok(()) => self
                .coordinator
                .reads()
                .events(&query)
                .await
                .map_err(|failure| status_of(&failure))?,
            // A stream the caller may not read is PERMISSION_DENIED; one
            // beyond the arrival's reach is an absent one: empty at 0.
            Err(denied) => {
                read_denied(&denied, ReadOp::Events)?;
                vec![EventBook {
                    cover: Some(query.cover),
                    next_sequence: Some(Sequence::at(0)),
                    ..EventBook::default()
                }]
            }
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(
            books.into_iter().map(Ok),
        ))))
    }

    type GetCorrelatedEventsStream = Books;

    async fn get_correlated_events(
        &self,
        _request: Request<CorrelationQuery>,
    ) -> Result<Response<Books>, Status> {
        Err(unimplemented("get_correlated_events"))
    }

    type ListStreamsStream = Heads;

    /// One `StreamHead` per stream of the request's aggregate (every
    /// aggregate when unset; C-0832, C-0957), its cover and its head
    /// (decision 14.166, C-1220), each one the caller may list: a stream is a
    /// filter, so a caller that owns none is answered no stream. A caller
    /// that may not list at all is refused PERMISSION_DENIED, never
    /// answered an empty list (C-1086, decision 14.143).
    async fn list_streams(
        &self,
        request: Request<ListStreamsRequest>,
    ) -> Result<Response<Heads>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        if !session.still_valid().await {
            return Err(status_of(&angzarr_coordinator::Unauthenticated.coded()));
        }
        let aggregate = request.into_inner().aggregate;
        let mut covers = match session.authorize_streams(ReadOp::ListStreams, &[]) {
            Ok(()) => self
                .coordinator
                .reads()
                .streams(aggregate.as_deref())
                .await
                .map_err(|failure| status_of(&failure))?,
            Err(denied) => {
                read_denied(&denied, ReadOp::ListStreams)?;
                Vec::new()
            }
        };
        // A filter, not a request: a stream left out was never asked for,
        // so nothing of it is audited.
        covers.retain(|(cover, _)| session.may_see(ReadOp::ListStreams, cover));
        let heads = covers.into_iter().map(|(cover, head)| {
            Ok(StreamHead {
                cover: Some(cover),
                next_sequence: Some(Sequence::at(head)),
            })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(heads))))
    }
}
