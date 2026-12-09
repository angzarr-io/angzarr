//! [`RemoteStore`]: the subscriber's reads of the writer's store.

use std::fmt;

use angzarr_ports::{Arg, Cause, EventRead, Slice, StoreError, StreamRef};
use angzarr_proto::v1::{Cover, EventBook};
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::{query, Query, SequenceRange};
use angzarr_proto_transport_tail::v1::follow_upstream::Item;
use angzarr_proto_transport_tail::v1::remote_projector_service_client::RemoteProjectorServiceClient;
use angzarr_proto_transport_tail::v1::{FollowRequest, FollowUpstream, ListStreamsRequest};
use tokio::sync::mpsc;
use tonic::codegen::tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::tokio_stream::{self, StreamExt};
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
/// `GetEvents` and `ListStreams`. No connection is made until a call is.
#[derive(Clone)]
pub struct RemoteStore {
    channel: Channel,
    bearer: Option<Bearer>,
}

/// A call that did not come back as an answer, as the store's own error:
/// the status's code and message as data.
fn unavailable(status: &Status) -> StoreError {
    StoreError::Unavailable(Cause::new(
        "angzarr-store-remote-call",
        [
            ("status", Arg::Str(format!("{:?}", status.code()))),
            ("ext_err_txt", Arg::Str(status.message().to_string())),
        ],
    ))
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

    /// Every stream of `domain` (every domain when `None`) the bearer owns,
    /// in the store's order: `RemoteProjectorService.ListStreams`.
    pub async fn list_streams(&self, domain: Option<&str>) -> Result<Vec<Cover>, StoreError> {
        let request = self.presenting(ListStreamsRequest {
            domain: domain.map(str::to_string),
        });
        let mut covers = RemoteProjectorServiceClient::new(self.channel.clone())
            .list_streams(request)
            .await
            .map_err(|status| unavailable(&status))?
            .into_inner();
        let mut listed = Vec::new();
        while let Some(cover) = covers
            .message()
            .await
            .map_err(|status| unavailable(&status))?
        {
            listed.push(cover);
        }
        Ok(listed)
    }

    /// Join the writer's push of `domains`' books, with `credit` unsent
    /// books allowed (zero: the writer's default):
    /// `RemoteProjectorService.Follow`, whose upstream carries the opening
    /// first and is then kept open ([`Call::_upstream`]).
    pub(crate) async fn follow(
        &self,
        name: &str,
        domains: &[String],
        credit: u32,
    ) -> Result<Call, StoreError> {
        let opening = FollowUpstream {
            item: Some(Item::Open(FollowRequest {
                name: name.to_string(),
                domains: domains.to_vec(),
                credit,
                present: Vec::new(),
            })),
        };
        let (upstream, later) = mpsc::channel(1);
        let items = tokio_stream::once(opening).chain(ReceiverStream::new(later));
        let books = RemoteProjectorServiceClient::new(self.channel.clone())
            .follow(self.presenting(items))
            .await
            .map_err(|status| unavailable(&status))?
            .into_inner();
        Ok(Call {
            books,
            _upstream: upstream,
        })
    }
}

/// A joined `Follow` call: the books it is sent, and its upstream.
pub(crate) struct Call {
    pub(crate) books: Streaming<EventBook>,
    /// What the follower sends after its opening. Kept open for the call's
    /// life: dropping it half-closes the call, which ends any presence the
    /// follower holds (notices.md §5), so presence's heartbeats are sent here.
    pub(crate) _upstream: mpsc::Sender<FollowUpstream>,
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
                lower: from,
                upper: to,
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
            slice.next_sequence = book.next_sequence;
            slice.pages.extend(book.pages);
        }
        // The last event's time is known only when the read reached it.
        slice.last_recorded_at = slice
            .pages
            .last()
            .filter(|page| page.sequence + 1 == slice.next_sequence)
            .and_then(|page| page.meta.as_ref()?.recorded_at);
        Ok(slice)
    }

    async fn covers(&self, domain: &str) -> Result<Vec<Cover>, StoreError> {
        self.list_streams(Some(domain)).await
    }
}

#[cfg(test)]
#[path = "remote.test.rs"]
mod tests;
