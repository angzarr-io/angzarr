//! `EventQueryService`: `GetEvents` and `ListStreams` (with its aggregate
//! filter) through the gate onto the reads engine; `GetEventBook` is
//! UNIMPLEMENTED with a typed status.

use angzarr_proto::time::WireTime;
use std::fmt;
use std::pin::Pin;

use angzarr_coordinator::{Gate, Queries};
use angzarr_coordinator_base::{Code, CodedError};
use angzarr_proto::v1::{EventBook, Sequence};
use angzarr_proto_status::to_status;
use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryService;
use angzarr_proto_transport_distributed::v1::temporal_query::PointInTime;
use angzarr_proto_transport_distributed::v1::{query, ListStreamsRequest, Query, StreamHead};
use angzarr_reads::{Query as ReadQuery, Select};
use coded_diagnostic::{code, Arg, Diagnostic};
use tonic::{Request, Response, Status};

use crate::edge::{unimplemented, Presented};
use crate::{status_of, Edge};

type Books =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<EventBook, Status>> + Send>>;
type Heads =
    Pin<Box<dyn tonic::codegen::tokio_stream::Stream<Item = Result<StreamHead, Status>> + Send>>;

/// A wire position as the stored event's plain sequence; an unset one
/// is 0, the stream's start.
fn plain(at: Option<Sequence>) -> u64 {
    at.map_or(0, |at| at.sequence)
}

/// A temporal query that is malformed, INVALID_ARGUMENT.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TemporalError {
    /// It names no point in time.
    NoPoint,
    /// Its `field` holds no instant, or one past the last that can be held
    /// (ruling 543).
    NotATime { field: &'static str },
}

/// One of each variant, for the catalog check.
pub(crate) fn samples() -> [TemporalError; 2] {
    let field = "as_of_time";
    [TemporalError::NoPoint, TemporalError::NotATime { field }]
}

impl fmt::Display for TemporalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for TemporalError {
    fn code(&self) -> &str {
        match self {
            TemporalError::NoPoint => code!("temporal-query-no-point"),
            TemporalError::NotATime { .. } => code!("temporal-query-not-a-time"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            TemporalError::NoPoint => Vec::new(),
            TemporalError::NotATime { field } => vec![("field", (*field).into())],
        }
    }
}

impl From<TemporalError> for Status {
    fn from(error: TemporalError) -> Status {
        let field = match error {
            TemporalError::NoPoint => None,
            TemporalError::NotATime { field } => Some(("field".to_string(), field.to_string())),
        };
        to_status(&CodedError::new(Code::InvalidArgument, error.code(), field))
    }
}

/// The wire query as the reads engine's: which pages of the stream. An
/// unset selection is every page. One from a time is UNIMPLEMENTED, and one as
/// of no point, or of none that exists, INVALID_ARGUMENT ([`TemporalError`]),
/// never answered whole or as of another.
fn read_query(query: Query) -> Result<ReadQuery, Status> {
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
            Some(PointInTime::AsOfTime(time)) => {
                let field = "as_of_time";
                let time = time.time().ok_or(TemporalError::NotATime { field })?;
                Select::AsOfTime(time)
            }
            None => return Err(TemporalError::NoPoint.into()),
        },
        Some(query::Selection::FromTime(_)) => return Err(unimplemented("get_events_from_time")),
    };
    Ok(ReadQuery {
        cover: query.cover.unwrap_or_default(),
        select,
    })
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
    /// ([`Session::events`](angzarr_coordinator::Session::events)).
    async fn get_events(&self, request: Request<Query>) -> Result<Response<Books>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let query = read_query(request.into_inner())?;
        let books = session.events(&query).await;
        let books = books.map_err(|refused| status_of(&refused))?;
        Ok(Response::new(Box::pin(tokio_stream::iter(
            books.into_iter().map(Ok),
        ))))
    }

    type ListStreamsStream = Heads;

    /// One `StreamHead` per stream of the request's aggregate (every
    /// aggregate when unset; C-0832, C-0957) the caller may list
    /// ([`Session::streams`](angzarr_coordinator::Session::streams)), its
    /// cover and its last sequence (decision 14.166, C-1220). A caller that may not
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
                last_sequence: head.checked_sub(1).map(Sequence::at),
            })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(heads))))
    }
}
