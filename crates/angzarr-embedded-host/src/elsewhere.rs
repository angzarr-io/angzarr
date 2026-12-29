//! The coordinators of the other aggregates, each reached at the address that the host
//! knows it by, over one connection, made when it is first needed and made anew
//! whenever it is lost.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_embedded::v1::{CommandBook, Cover, DeleteStreamRequest, ReferenceBook};
use angzarr_embedded::{
    BoxFuture, CodedError, CommandHandlerCoordinatorService, Deadline, KernelError, Malformed,
    Remote, Time,
};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::stream_admin_service_client::StreamAdminServiceClient;
use angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandResult, CommandSyncResult, DeleteStreamResponse,
    EndStreamRequest, EndStreamResponse, HandleSyncRequest, RecordSyncRequest, StreamAdminService,
};
use angzarr_store_remote::RemoteStore;
use tonic::transport::{Channel, Endpoint};

use crate::{coded, Keepalive, RemoteCoordinator, RemoteStreams};

/// How long a coordinator may take to be connected to: a machine that is gone does
/// not answer at all.
const CONNECT_WITHIN: Duration = Duration::from_secs(5);

/// Where an aggregate's coordinator answers, by its name; none for a name that no
/// address can hold.
pub type Addresses = dyn Fn(&str) -> Option<Endpoint> + Send + Sync;

/// Every other aggregate's coordinator: what is sent to one goes to that of the
/// aggregate that its cover names. A connection is given up after five seconds, and
/// notices that its machine is gone ([`Keepalive`]).
#[derive(Clone)]
pub struct Elsewhere {
    addresses: Arc<Addresses>,
    time: Arc<dyn Time>,
    channels: Arc<Mutex<BTreeMap<String, Channel>>>,
}

/// The aggregate that `cover` names.
fn aggregate(cover: Option<&Cover>) -> &str {
    cover.map_or("", |cover| cover.aggregate.as_str())
}

/// `endpoint`, whose connection notices that its machine is gone: as it is made, and
/// while a call is open on it.
fn noticing(endpoint: Endpoint) -> Endpoint {
    Keepalive::default().on(endpoint.connect_timeout(CONNECT_WITHIN))
}

impl Elsewhere {
    /// The coordinators at `addresses`; none is connected to yet.
    pub fn at(
        addresses: impl Fn(&str) -> Option<Endpoint> + Send + Sync + 'static,
        time: Arc<dyn Time>,
    ) -> Elsewhere {
        Elsewhere {
            addresses: Arc::new(addresses),
            time,
            channels: Arc::default(),
        }
    }

    /// The connection to `aggregate`'s coordinator, which is made when it is first
    /// used; none for a name that no address can hold.
    fn channel(&self, aggregate: &str) -> Option<Channel> {
        let mut channels = (self.channels.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some(channel) = channels.get(aggregate) {
            return Some(channel.clone());
        }
        let endpoint = (self.addresses)(aggregate)?;
        let channel = noticing(endpoint).connect_lazy();
        channels.insert(aggregate.to_string(), channel.clone());
        Some(channel)
    }

    /// `aggregate`, whose events are handled here: sent to, and read, there.
    pub fn remote(&self, aggregate: &str) -> Remote {
        let remote = self.others();
        match self.channel(aggregate) {
            Some(channel) => remote.events(RemoteStore::new(channel)),
            // Nothing is read there: the start refuses its handler.
            None => remote,
        }
    }

    /// Every aggregate that is not here: its commands, its facts and the deletes of its
    /// streams go there.
    pub fn others(&self) -> Remote {
        Remote::new(self.clone()).deletes(self.clone())
    }

    /// The connection to `aggregate`'s coordinator, or why there is none.
    fn connected(&self, aggregate: &str) -> Result<Channel, CodedError> {
        self.channel(aggregate).ok_or_else(|| {
            coded(&KernelError::Malformed(Malformed::UnknownAggregate {
                aggregate: aggregate.to_string(),
            }))
        })
    }

    /// The coordinator of what `cover` names.
    fn of(&self, cover: Option<&Cover>) -> Result<RemoteCoordinator<Channel>, CodedError> {
        let aggregate = aggregate(cover);
        let channel = self.connected(aggregate)?;
        let client = CommandHandlerCoordinatorServiceClient::new(channel);
        let time = Arc::clone(&self.time);
        Ok(RemoteCoordinator::new(aggregate, client, time))
    }
}

impl Elsewhere {
    /// Who deletes the stream that `cover` names.
    fn streams(&self, cover: Option<&Cover>) -> Result<RemoteStreams<Channel>, CodedError> {
        let aggregate = aggregate(cover);
        let client = StreamAdminServiceClient::new(self.connected(aggregate)?);
        Ok(RemoteStreams::new(
            aggregate,
            client,
            Arc::clone(&self.time),
        ))
    }
}

/// What it is given goes to the coordinator of the aggregate that its cover names.
impl CommandHandlerCoordinatorService for Elsewhere {
    fn handle<'a>(
        &'a self,
        request: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        Box::pin(async move {
            let there = self.of(request.cover.as_ref())?;
            there.handle(request, deadline).await
        })
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        Box::pin(async move {
            let command = request.command.as_ref();
            let there = self.of(command.and_then(|book| book.cover.as_ref()))?;
            there.handle_sync(request, deadline).await
        })
    }

    fn record<'a>(
        &'a self,
        request: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(async move {
            let there = self.of(request.cover.as_ref())?;
            there.record(request, deadline).await
        })
    }

    fn record_sync<'a>(
        &'a self,
        request: &'a RecordSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        Box::pin(async move {
            let fact = request.fact.as_ref();
            let there = self.of(fact.and_then(|book| book.cover.as_ref()))?;
            there.record_sync(request, deadline).await
        })
    }
}

/// A stream is deleted by the coordinator of its aggregate, on the port that its
/// commands go to.
impl StreamAdminService for Elsewhere {
    fn delete_stream<'a>(
        &'a self,
        request: &'a DeleteStreamRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<DeleteStreamResponse, CodedError>> {
        Box::pin(async move {
            let there = self.streams(request.stream.as_ref())?;
            there.delete_stream(request, deadline).await
        })
    }

    fn end_stream<'a>(
        &'a self,
        request: &'a EndStreamRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<EndStreamResponse, CodedError>> {
        Box::pin(async move {
            let there = self.streams(request.stream.as_ref())?;
            there.end_stream(request, deadline).await
        })
    }
}

#[cfg(test)]
#[path = "elsewhere.test.rs"]
mod tests;
