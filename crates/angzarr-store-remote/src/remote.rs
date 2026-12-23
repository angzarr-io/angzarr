//! [`RemoteStore`]: a subscriber's reads of the writer's store, and its
//! subscriptions.

use angzarr_ports::{Arg, Cause, EventRead, ListStreams, Slice, StoreError, StreamRef};
use angzarr_proto::v1::{Cover, EventBook, Sequence};
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, AggregateFrom, ListStreamsRequest, Query, SequenceRange,
    StreamCursor, SubscribeRequest,
};
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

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

/// One stream's resume point: the next sequence the subscriber needs.
pub(crate) fn cursor(cover: &Cover, next: u64) -> StreamCursor {
    StreamCursor {
        cover: Some(cover.clone()),
        next_sequence: Some(Sequence::at(next)),
    }
}

impl RemoteStore {
    /// A store reached over `channel`, its calls as they are.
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

    /// The query service, an answer taken whatever its size. The daemon keeps
    /// its books small; one is large only for an event that is, and refused it
    /// would stop its stream, and a subscription every other stream with it.
    fn queries(&self) -> EventQueryServiceClient<InterceptedService<Channel, I>> {
        EventQueryServiceClient::new(self.service()).max_decoding_message_size(usize::MAX)
    }

    /// The stream service, as [`queries`](Self::queries).
    fn streams(&self) -> EventStreamServiceClient<InterceptedService<Channel, I>> {
        EventStreamServiceClient::new(self.service()).max_decoding_message_size(usize::MAX)
    }

    /// Subscribe to every stream of `aggregate` on every timeline (main and
    /// each edition, an edition forked after the call included; decision
    /// 14.142), each from its cursor in `seen` and from its start when not
    /// listed, an edition's stream from its fork: catch-up, then live
    /// (`EventStreamService.Subscribe`, `AggregateFrom` with no
    /// `OneEdition`).
    pub(crate) async fn subscribe(
        &self,
        aggregate: &str,
        seen: Vec<StreamCursor>,
    ) -> Result<Streaming<EventBook>, StoreError> {
        let request = Request::new(SubscribeRequest {
            target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
                aggregate: aggregate.to_string(),
                seen,
                edition: None,
            })),
        });
        Ok(self
            .streams()
            .subscribe(request)
            .await
            .map_err(|status| unavailable(&status))?
            .into_inner())
    }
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
            let next = head.next_sequence.map_or(0, |at| at.sequence);
            listed.push((head.cover.unwrap_or_default(), next));
        }
        Ok(listed)
    }
}

impl<I: Interceptor + Clone + Send + Sync> EventRead for RemoteStore<I> {
    async fn read(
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
            correlation_id: None,
        });
        let mut books = self
            .queries()
            .get_events(request)
            .await
            .map_err(|status| unavailable(&status))?
            .into_inner();
        let mut slice = Slice::default();
        while let Some(book) = books
            .message()
            .await
            .map_err(|status| unavailable(&status))?
        {
            slice.next_sequence = book.next_sequence.map_or(0, |head| head.sequence);
            slice.pages.extend(book.pages);
        }
        // The last event's time is known only when the read reached it.
        slice.last_recorded_at = slice
            .pages
            .last()
            .filter(|page| page.plain_sequence() + 1 == slice.next_sequence)
            .and_then(|page| page.meta.as_ref()?.recorded_at);
        Ok(slice)
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        let listed = self.list_streams(Some(aggregate)).await?;
        Ok(listed.into_iter().map(|(cover, _)| cover).collect())
    }
}

#[cfg(test)]
#[path = "remote.test.rs"]
mod tests;
