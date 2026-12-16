//! [`RemoteStore`]: a subscriber's reads of the writer's store, and its
//! subscriptions.

use std::fmt;

use angzarr_ports::{Arg, Cause, EventRead, ListStreams, Slice, StoreError, StreamRef};
use angzarr_proto::v1::{Cover, EventBook, Sequence};
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    query, subscribe_request, AggregateFrom, ListStreamsRequest, Query, SequenceRange,
    StreamCursor, SubscribeRequest,
};
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

/// The credential a subscriber presents on every call, as the writer's gate
/// identifies it. Never rendered.
#[derive(Clone)]
pub struct Bearer(String);

impl Bearer {
    /// `secret`, presented as `authorization: Bearer <secret>`.
    pub fn new(secret: impl Into<String>) -> Bearer {
        Bearer(secret.into())
    }

    /// The secret, for the one place that puts it on the wire.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Bearer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bearer(..)")
    }
}

/// The writer's store, read from another process: `EventRead` over
/// `EventQueryService.GetEvents`, `ListStreams` over its `ListStreams`, and
/// an aggregate's live events over `EventStreamService.Subscribe`. It writes
/// nothing. No connection is made until a call is.
#[derive(Clone)]
pub struct RemoteStore {
    channel: Channel,
    bearer: Option<Bearer>,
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
    /// A store reached over `channel` presenting `bearer`.
    pub fn new(channel: Channel, bearer: Option<Bearer>) -> RemoteStore {
        RemoteStore { channel, bearer }
    }

    /// `message`, presenting the bearer.
    fn presenting<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(bearer) = &self.bearer {
            if let Ok(value) = MetadataValue::try_from(format!("Bearer {}", bearer.as_str())) {
                request.metadata_mut().insert("authorization", value);
            }
        }
        request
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
        let request = self.presenting(SubscribeRequest {
            target: Some(subscribe_request::Target::Aggregate(AggregateFrom {
                aggregate: aggregate.to_string(),
                seen,
                edition: None,
            })),
        });
        Ok(EventStreamServiceClient::new(self.channel.clone())
            .subscribe(request)
            .await
            .map_err(|status| unavailable(&status))?
            .into_inner())
    }
}

impl ListStreams for RemoteStore {
    /// Every stream of `aggregate` (every aggregate when `None`) the bearer may
    /// see, every timeline's, in the store's order.
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let request = self.presenting(ListStreamsRequest {
            aggregate: aggregate.map(str::to_string),
        });
        let mut heads = EventQueryServiceClient::new(self.channel.clone())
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

impl EventRead for RemoteStore {
    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let request = self.presenting(Query {
            cover: Some(stream.to_cover()),
            selection: Some(query::Selection::Range(SequenceRange {
                lower: Some(Sequence::at(from)),
                upper: to.map(Sequence::at),
            })),
            correlation_id: None,
        });
        let mut books = EventQueryServiceClient::new(self.channel.clone())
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
