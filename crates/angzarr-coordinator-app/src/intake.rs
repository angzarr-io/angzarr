//! Where an ingester's program hands its facts in: `IngestService` on a socket of its own, in
//! a directory that the containers of one pod share. No port offers it, so that nobody
//! outside the pod can move a feed.
//!
//! The socket is there from the start on, as the ports are, and a call waits for the
//! ingester behind it, for as long as its caller does: the program calls as soon as it
//! runs, and the coordinator knows only afterwards that it is an ingester.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator_grpc::{Listener, Running, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::ingest_service_server::IngestServiceServer;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
    ingest_service_grpc,
};
use angzarr_embedded::{BoxFuture, CodedError, Deadline, Spawn, Time};
use coded_diagnostic::Report;
use tokio::sync::watch;

use crate::not_yet;

/// The ingester's calls, once they are answered.
type Calls = Option<Arc<dyn IngestService>>;

/// The socket, and what is behind it.
pub struct Intake {
    running: Running,
    behind: watch::Sender<Calls>,
}

impl Intake {
    /// The socket `at` its path, with nothing behind it yet.
    pub async fn bound(
        at: &Path,
        spawn: Arc<dyn Spawn>,
        time: Arc<dyn Time>,
    ) -> Result<Intake, Report> {
        let (behind, seen) = watch::channel(None);
        let service = ingest_service_grpc::Server(Arc::new(Waits(seen)));
        // Its connection lives as long as the program keeps it: one that is cut for its age
        // would fail the call under way.
        let listener = Listener::uds(at).max_connection_age(Duration::MAX);
        let server = Server::builder(spawn, time).add_service(IngestServiceServer::new(service));
        let running = server.listen(listener).bind().await;
        let running = running.map_err(|error| Report::of(&error))?;
        Ok(Intake { running, behind })
    }

    /// `calls` answer from here on, those that wait first.
    pub fn answers(&self, calls: impl IngestService + 'static) {
        self.behind.send_replace(Some(Arc::new(calls)));
    }

    /// The socket gone, a call under way given `within` to end.
    pub async fn closed(self, within: Duration) -> Result<(), Report> {
        let closed = self.running.shutdown_within(within).await;
        closed.map_err(|error| Report::of(&error))
    }
}

/// Whatever is behind the socket, waited for.
struct Waits(watch::Receiver<Calls>);

impl Waits {
    async fn there(&self) -> Result<Arc<dyn IngestService>, CodedError> {
        let mut behind = self.0.clone();
        let there = behind.wait_for(Option::is_some).await;
        let there = there.ok().and_then(|there| there.clone());
        there.ok_or_else(|| not_yet::registered(""))
    }
}

impl IngestService for Waits {
    fn position<'a>(
        &'a self,
        request: &'a PositionRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        Box::pin(async move { self.there().await?.position(request, deadline).await })
    }

    fn ingest<'a>(
        &'a self,
        request: &'a IngestRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        Box::pin(async move { self.there().await?.ingest(request, deadline).await })
    }
}

#[cfg(test)]
#[path = "intake.test.rs"]
mod tests;
