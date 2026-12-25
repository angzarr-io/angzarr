//! `EventQueryService`: `GetEvents` and `ListStreams` (with its aggregate
//! filter) through the gate onto the reads engine; the other RPCs are
//! UNIMPLEMENTED with a typed status.

use std::pin::Pin;

use angzarr_coordinator::{Gate, Queries};
use angzarr_proto::v1::{EventBook, Sequence};
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
use angzarr_proto_transport_distributed::v1::temporal_query::PointInTime;
use angzarr_proto_transport_distributed::v1::{
    query, CorrelationQuery, ListStreamsRequest, Query, StreamHead,
};
use angzarr_reads::{Query as ReadQuery, Select};
use tonic::{Request, Response, Status};

use crate::edge::{unimplemented, Presented};
use crate::{status_of, Edge};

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

/// The wire query as the reads engine's: which pages of the stream. An
/// unset selection is every page.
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

    /// The books of the query the caller may read
    /// ([`Session::events`](angzarr_coordinator::Session::events)). One by
    /// correlation is UNIMPLEMENTED, never answered unfiltered.
    async fn get_events(&self, request: Request<Query>) -> Result<Response<Books>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let query = request.into_inner();
        if query.correlation_id.is_some() {
            return Err(unimplemented("get_events_correlation"));
        }
        let query = read_query(query);
        let books = session.events(&query).await;
        let books = books.map_err(|refused| status_of(&refused))?;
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
    /// aggregate when unset; C-0832, C-0957) the caller may list
    /// ([`Session::streams`](angzarr_coordinator::Session::streams)), its
    /// cover and its head (decision 14.166, C-1220). A caller that may not
    /// list at all is refused PERMISSION_DENIED, never answered an empty
    /// list (C-1086, decision 14.143).
    async fn list_streams(
        &self,
        request: Request<ListStreamsRequest>,
    ) -> Result<Response<Heads>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let aggregate = request.into_inner().aggregate;
        let covers = session.streams(aggregate.as_deref()).await;
        let covers = covers.map_err(|refused| status_of(&refused))?;
        let heads = covers.into_iter().map(|(cover, head)| {
            Ok(StreamHead {
                cover: Some(cover),
                next_sequence: Some(Sequence::at(head)),
            })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(heads))))
    }
}
