//! [`Edge`]: a gate-checked coordinator, served.

use std::sync::Arc;

use angzarr_coordinator::{Coordinator, Credential, Gate, Session, Unimplemented};
use angzarr_ports::{Spawn, Time};
use angzarr_proto_status::to_status;
use tonic::{Request, Status};

use crate::{arrival_of, bearer, Arrival};

/// A [`Coordinator`] (commands, reads and gate) as the tonic services of
/// this crate. The arrival of a request is its listener's declaration and
/// the credential is its `authorization` bearer: nothing of either is held
/// here. What it serves beyond a call (a subscription's served half) runs
/// on a task handed to the host's spawner.
pub struct Edge<C, R, G: Gate> {
    pub(crate) coordinator: Arc<Coordinator<C, R, G>>,
    /// The host's spawner: what runs each task the edge starts.
    pub(crate) spawn: Arc<dyn Spawn>,
    /// The host's time: when a subscription asks the gate again, and its
    /// patience.
    #[cfg(feature = "subscribe")]
    pub(crate) time: Arc<dyn Time>,
    /// How a subscription follows its streams.
    #[cfg(feature = "subscribe")]
    pub(crate) follow: crate::Follow,
    /// The stop of the server that serves its subscriptions, once it is added to
    /// one.
    #[cfg(feature = "subscribe")]
    pub(crate) stop: Option<tokio::sync::watch::Receiver<bool>>,
}

impl<C, R, G: Gate> Edge<C, R, G> {
    /// `coordinator`, served, each task it starts (with `subscribe`, each
    /// subscription's served half) handed to `spawn`, the host's spawner (a
    /// subscription follows by [`Follow::DEFAULT`](crate::Follow::DEFAULT),
    /// its waits on `time`, the host's; without `subscribe`
    /// nothing the edge serves waits, and `time` is not kept).
    pub fn new(
        coordinator: Arc<Coordinator<C, R, G>>,
        spawn: Arc<dyn Spawn>,
        time: Arc<dyn Time>,
    ) -> Edge<C, R, G> {
        #[cfg(not(feature = "subscribe"))]
        drop(time);
        Edge {
            coordinator,
            spawn,
            #[cfg(feature = "subscribe")]
            time,
            #[cfg(feature = "subscribe")]
            follow: crate::Follow::DEFAULT,
            #[cfg(feature = "subscribe")]
            stop: None,
        }
    }

    /// Subscriptions follow by `follow`, whose times the server that serves them
    /// checks ([`add_event_stream`](crate::Server::add_event_stream)).
    #[cfg(feature = "subscribe")]
    pub fn with_follow(mut self, follow: crate::Follow) -> Edge<C, R, G> {
        self.follow = follow;
        self
    }

    /// The caller's session: the gate is asked to identify what the request
    /// presented, on every request, so a revoked credential stops working at
    /// once. A malformed `authorization` header is UNAUTHENTICATED before the
    /// gate is asked; a missing one is the gate's to judge; a credential the
    /// gate refuses is UNAUTHENTICATED.
    pub(crate) async fn session<'a>(
        &'a self,
        presented: &'a Presented,
    ) -> Result<Session<'a, C, R, G>, Status> {
        self.coordinator
            .open(presented.arrival, presented.credential.as_ref())
            .await
            .map_err(|unauthenticated| to_status(&unauthenticated.coded()))
    }
}

/// What a request presented: where its listener says it arrived from, and
/// its bearer as the gate's credential. Taken before the message is, so the
/// request's metadata is read once and never logged.
pub(crate) struct Presented {
    pub(crate) arrival: Arrival,
    credential: Option<Credential>,
}

impl Presented {
    /// Read `request`'s arrival and bearer.
    pub(crate) fn of<T>(request: &Request<T>) -> Result<Presented, Status> {
        let credential = bearer(request.metadata())?
            .map(|bearer| Credential::bearer(bearer.secret().as_bytes()));
        Ok(Presented {
            arrival: arrival_of(request),
            credential,
        })
    }
}

/// The RPC this crate does not serve, as a typed status.
pub(crate) fn unimplemented(operation: &'static str) -> Status {
    to_status(&Unimplemented { operation }.coded())
}

impl<C, R, G: Gate> Clone for Edge<C, R, G> {
    fn clone(&self) -> Self {
        Edge {
            coordinator: Arc::clone(&self.coordinator),
            spawn: Arc::clone(&self.spawn),
            #[cfg(feature = "subscribe")]
            time: Arc::clone(&self.time),
            #[cfg(feature = "subscribe")]
            follow: self.follow,
            #[cfg(feature = "subscribe")]
            stop: self.stop.clone(),
        }
    }
}

#[cfg(feature = "subscribe")]
impl crate::Server {
    /// Serve `edge` as the event-stream service (`Subscribe`), on every
    /// listener: beside [`add_edge`](crate::Server::add_edge), for a read
    /// half that can be followed. The server's stop ends every subscription, and
    /// tells its subscriber so. A follow with a time of zero is refused at
    /// [`bind`](crate::Server::bind).
    pub fn add_event_stream<C, R, G>(mut self, mut edge: Edge<C, R, G>) -> crate::Server
    where
        C: Send + Sync + 'static,
        R: crate::Follows + 'static,
        G: Gate + 'static,
        G::Identity: 'static,
    {
        use angzarr_proto_transport_distributed::v1::event_stream_service_server::EventStreamServiceServer;
        self.zero_time = self.zero_time.or(edge.follow.zero());
        edge.stop = Some(self.stop.subscribe());
        self.add_service(EventStreamServiceServer::new(edge))
    }
}

#[cfg(all(feature = "commands", feature = "reads"))]
impl crate::Server {
    /// Serve `edge` as the command-handler coordinator service and the
    /// event-query service, on every listener.
    pub fn add_edge<C, R, G>(self, edge: Edge<C, R, G>) -> crate::Server
    where
        C: angzarr_coordinator::Commands + angzarr_coordinator::Served + 'static,
        R: crate::Queries + 'static,
        G: Gate + 'static,
    {
        use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer;
        use angzarr_proto_transport_distributed::v1::event_query_service_server::EventQueryServiceServer;
        self.add_service(CommandHandlerCoordinatorServiceServer::new(edge.clone()))
            .add_service(EventQueryServiceServer::new(edge))
    }
}
