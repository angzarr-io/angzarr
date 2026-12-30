//! [`RemoteStore`]: a subscriber's reads of the writer's store, and its
//! subscriptions.

use angzarr_ports::{Arg, Cause, EventRead, Head, ListStreams, Slice, StoreError, StreamRef};
use angzarr_proto::time::StoredInstant;
use angzarr_proto::v1::{reason_args, Cover, EventPage, Sequence};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, subscribe_response, AggregateFrom, ListStreamsRequest, Query,
    SequenceRange, StreamHead, SubscribeRequest, SubscribeResponse,
};
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic::{Code, Request, Status, Streaming};

/// The writer's store, read from another process: `EventRead` over
/// `EventQueryService.GetEvents`, `ListStreams` over its `ListStreams`, and
/// an aggregate's live events over `EventStreamService.Subscribe`. It writes
/// nothing. No connection is made until a call is.
///
/// It knows nothing of credentials: every call goes through the host's
/// interceptor `I` (tonic's [`Interceptor`]; angzarr-proto-transport-
/// distributed's `BearerInterceptor` presents a bearer for the writer's
/// gate). [`RemoteStore::new`]'s passes each call through as it is.
#[derive(Clone)]
pub struct RemoteStore<I = fn(Request<()>) -> Result<Request<()>, Status>> {
    channel: Channel,
    interceptor: I,
}

/// A call that did not come back as an answer, as the store's own error:
/// the status's code and message as data.
pub(crate) fn unavailable(status: &Status) -> StoreError {
    StoreError::transient(Cause::new(
        "angzarr-store-remote-call",
        [
            ("status", Arg::Str(format!("{:?}", status.code()))),
            ("ext_err_txt", Arg::Str(status.message().to_string())),
        ],
    ))
}

/// A read of `stream` that did not come back as an answer: of an event that the
/// writer has and cannot give in the form that it has now, whoever asks and however
/// often, [`StoreError::Unreadable`]; else as of any call.
fn unread(stream: StreamRef<'_>, status: &Status) -> StoreError {
    if !matches!(status.code(), Code::Internal | Code::DataLoss) {
        return unavailable(status);
    }
    let why = from_status(status);
    let sequence = why.args.get(reason_args::SEQUENCE);
    match sequence.and_then(|sequence| sequence.parse().ok()) {
        Some(sequence) => StoreError::Unreadable {
            stream: Box::new(stream.to_cover()),
            sequence,
            reason: Cause::new(
                "angzarr-store-remote-unreadable",
                [("cause", Arg::Str(why.to_string()))],
            ),
        },
        None => unavailable(status),
    }
}

impl RemoteStore {
    /// A store reached over `channel`, its calls as they are. The host gives the
    /// channel a time to connect in (`Endpoint::connect_timeout`): a machine that is
    /// gone refuses nothing, and tonic waits for it without end.
    pub fn new(channel: Channel) -> RemoteStore {
        RemoteStore::intercepted(channel, Ok)
    }
}

impl<I: Interceptor + Clone> RemoteStore<I> {
    /// A store reached over `channel`, every call through `interceptor`.
    pub fn intercepted(channel: Channel, interceptor: I) -> RemoteStore<I> {
        RemoteStore {
            channel,
            interceptor,
        }
    }

    /// The channel, through the interceptor.
    fn service(&self) -> InterceptedService<Channel, I> {
        InterceptedService::new(self.channel.clone(), self.interceptor.clone())
    }

    /// The query service.
    fn queries(&self) -> EventQueryServiceClient<InterceptedService<Channel, I>> {
        EventQueryServiceClient::new(self.service())
    }

    /// The stream service.
    fn streams(&self) -> EventStreamServiceClient<InterceptedService<Channel, I>> {
        EventStreamServiceClient::new(self.service())
    }

    /// Subscribe to what commits to every stream of `aggregate`:
    /// `EventStreamService.Subscribe`, `AggregateFrom`. Answered once the
    /// writer has said that the subscription is open (`Connected`).
    pub(crate) async fn subscribe(
        &self,
        aggregate: &str,
    ) -> Result<Streaming<SubscribeResponse>, StoreError> {
        let request = Request::new(SubscribeRequest {
            target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
                aggregate: aggregate.to_string(),
            })),
        });
        let answers = self.streams().subscribe(request).await;
        let mut answers = answers.map_err(|status| unavailable(&status))?.into_inner();
        let first = answers.message().await;
        let first = first.map_err(|status| unavailable(&status))?;
        match first.and_then(|answer| answer.what) {
            Some(subscribe_response::What::Connected(_)) => Ok(answers),
            _ => Err(ended()),
        }
    }
}

/// The writer ended the subscription, or never opened it, and did not say why.
pub(crate) fn ended() -> StoreError {
    StoreError::transient(Cause::new("angzarr-store-remote-ended", []))
}

impl<I: Interceptor + Clone + Send + Sync> ListStreams for RemoteStore<I> {
    /// Every stream of `aggregate` (every aggregate when `None`) the caller
    /// may see, every timeline's, in the store's order.
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut heads = self.heads(aggregate).await?;
        let mut listed = Vec::new();
        while let Some(head) = heads
            .message()
            .await
            .map_err(|status| unavailable(&status))?
        {
            let next = head.last_sequence.map_or(0, |at| at.sequence + 1);
            listed.push((head.cover.unwrap_or_default(), next));
        }
        Ok(listed)
    }
}

impl<I: Interceptor + Clone + Send + Sync> RemoteStore<I> {
    /// The writer's listing of `aggregate`'s streams, or of all, as it comes.
    async fn heads(&self, aggregate: Option<&str>) -> Result<Streaming<StreamHead>, StoreError> {
        let request = Request::new(ListStreamsRequest {
            aggregate: aggregate.map(str::to_string),
        });
        let heads = self.queries().list_streams(request).await;
        Ok(heads.map_err(|status| unavailable(&status))?.into_inner())
    }

    /// The sequence of `stream`'s last event, if the writer lists the stream.
    async fn listed(&self, stream: StreamRef<'_>) -> Result<Option<u64>, StoreError> {
        let mut heads = self.heads(Some(stream.aggregate)).await?;
        while let Some(head) = heads
            .message()
            .await
            .map_err(|status| unavailable(&status))?
        {
            let cover = head.cover.unwrap_or_default();
            if StreamRef::try_from(&cover) == Ok(stream) {
                return Ok(head.last_sequence.map(|at| at.sequence));
            }
        }
        Ok(None)
    }

    /// What the writer answers of `stream`'s events from `from` on, before `to`.
    async fn part(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Vec<EventPage>, StoreError> {
        let request = Request::new(Query {
            cover: Some(stream.to_cover()),
            selection: Some(query::Selection::Range(SequenceRange {
                lower: Some(Sequence::at(from)),
                upper: to.map(Sequence::at),
            })),
        });
        let mut books = self
            .queries()
            .get_events(request)
            .await
            .map_err(|status| unread(stream, &status))?
            .into_inner();
        let mut pages = Vec::new();
        while let Some(book) = books
            .message()
            .await
            .map_err(|status| unread(stream, &status))?
        {
            pages.extend(book.pages);
        }
        Ok(pages)
    }
}

impl<I: Interceptor + Clone + Send + Sync> EventRead for RemoteStore<I> {
    /// The writer answers a read whole or not at all: where it cannot give one of the
    /// events, this is [`StoreError::Unreadable`], which names it, and the reader asks
    /// for those before and after it. Answered short, a read would say that the stream
    /// ends there.
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let pages = self.part(stream, from, to).await?;
        // Filled up to where it was to stop, it does not say what comes after.
        let met_the_end = |page: &&EventPage| to.is_none_or(|to| page.plain_sequence() + 1 < to);
        let last = pages.last().filter(met_the_end);
        let recorded = last.and_then(|page| page.meta.as_ref()?.recorded_at.as_ref());
        Ok(Slice {
            last_recorded_at: recorded.map(|at| at.nearest()),
            pages,
        })
    }

    /// The writer has no call for one stream's head, so its last event's sequence is
    /// looked up in the listing of its aggregate, read no further than to it, and that
    /// event is read, which says when it was recorded. A stream that is not listed, a
    /// deleted one or none (C-1220), has at most the mark of its delete to be read.
    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        let last = self.listed(stream).await?.unwrap_or(0);
        // With no upper end: a delete since then took that event, and left a mark after it.
        let read = match self.read(stream, last, None).await {
            // It is there, though the writer cannot give it.
            Err(StoreError::Unreadable { sequence, .. }) => {
                return Ok(Head {
                    next_sequence: sequence.saturating_add(1),
                    last_recorded_at: None,
                })
            }
            read => read?,
        };
        Ok(Head {
            next_sequence: (read.pages.last()).map_or(0, |page| page.plain_sequence() + 1),
            last_recorded_at: read.last_recorded_at,
        })
    }

    /// Every stream of `aggregate` that the listing names: no deleted one
    /// (C-1220), so a handler that is behind on one is not told of it here.
    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        let listed = self.list_streams(Some(aggregate)).await?;
        Ok(listed.into_iter().map(|(cover, _)| cover).collect())
    }
}

#[cfg(test)]
#[path = "remote.test.rs"]
mod tests;
