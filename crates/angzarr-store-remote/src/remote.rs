//! [`RemoteStore`]: a subscriber's reads of the writer's store, and its
//! subscriptions.

use angzarr_ports::{Arg, Cause, EventRead, ListStreams, Slice, StoreError, StreamRef};
use angzarr_proto::time::StoredInstant;
use angzarr_proto::v1::{reason_args, Cover, Sequence};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, subscribe_response, AggregateFrom, ListStreamsRequest, Query,
    SequenceRange, SubscribeRequest, SubscribeResponse,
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
        let request = Request::new(ListStreamsRequest {
            aggregate: aggregate.map(str::to_string),
        });
        let mut heads = self
            .queries()
            .list_streams(request)
            .await
            .map_err(|status| unavailable(&status))?
            .into_inner();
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
    /// What the writer answers of `stream`'s events from `from` on, before `to`:
    /// its next sequence is the one after the last of them, and with none, the
    /// stream's end.
    async fn part(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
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
        let mut part = Slice::default();
        while let Some(book) = books
            .message()
            .await
            .map_err(|status| unread(stream, &status))?
        {
            part.next_sequence = book.next_sequence.map_or(0, |next| next.sequence);
            part.pages.extend(book.pages);
        }
        Ok(part)
    }
}

impl<I: Interceptor + Clone + Send + Sync> EventRead for RemoteStore<I> {
    /// The writer answers a read whole or not at all, so where it cannot give one of
    /// the events, those before that are asked for alone.
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        mut to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let mut read = self.part(stream, from, to).await;
        if let Err(StoreError::Unreadable { sequence, .. }) = read {
            if sequence > from {
                to = Some(sequence);
                read = self.part(stream, from, to).await;
            }
        }
        let mut slice = read?;
        if let Some(to) = to.filter(|to| !slice.pages.is_empty() && slice.next_sequence == *to) {
            // Filled up to where it was to stop: a read of nothing from there
            // says where the stream ends.
            slice.next_sequence = self.part(stream, to, Some(to)).await?.next_sequence;
        }
        // The last event's time is known only when the read reached it.
        slice.last_recorded_at = slice
            .pages
            .last()
            .filter(|page| page.plain_sequence() + 1 == slice.next_sequence)
            .and_then(|page| page.meta.as_ref()?.recorded_at)
            .map(|at| at.nearest());
        Ok(slice)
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
