//! Serves an embedded kernel over the coordinator edges:
//! angzarr-coordinator-grpc's `CommandHandlerCoordinatorService` (`Handle`,
//! `HandleSync`, `Record`, `RecordSync`),
//! `EventQueryService` (`GetEvents`, `ListStreams`) and `EventStreamService`
//! (`Subscribe`), behind the application's [`Gate`], over angzarr-embedded's
//! kernel and its store.
//!
//! - [`ServedApp`]: the edge's command half, an embedded application
//!   (angzarr-embedded-host's `App`) of one store: a command is its
//!   `handle` (`HandleSync` its `handle_sync`), a fact its `record`
//!   (`RecordSync` its `record_sync`), under the App's own
//!   retries and wait. Who may reach each aggregate is the App's exposure
//!   (`App::exposure`).
//! - [`reads`]: the edge's read half, angzarr-reads' engine over the same
//!   store, every page it answers upcast through the application's own
//!   upcasters, as the kernel's readers' are, serving each
//!   aggregate as far as the [`Exposure`] it is given says: the App's.
//! - [`serve_admin`]: what an operator calls, `ReadinessAdminService`,
//!   `DeadLetterQueueService`, `StreamAdminService` and
//!   `SuspensionAdminService`, on a server of its own: no gate stands before them.
//! - [`edge`] puts the halves behind a gate, and [`serve`] adds the
//!   command-handler, event-query and event-stream services
//!   to a [`Server`].
//!
//! Its dependencies, each with why, are in its Cargo.toml:
//! angzarr-coordinator (the edge's halves, gate and `CodedError`),
//! angzarr-coordinator-grpc (the edge and its server), angzarr-embedded (the
//! kernel's vocabulary), angzarr-embedded-host (the application served and
//! its upcasters), angzarr-reads (the read engine), and, for an operator's
//! calls, angzarr-proto-status (a failure as a gRPC status), tonic (the services'
//! traits) and futures-util (an answer given one by one, with no task of its own).

use std::sync::Arc;

use angzarr_coordinator::{Coordinator, Exposure, Gate};
use angzarr_coordinator_grpc::{Edge, ServedReads, Server};
use angzarr_embedded::{Spawn, Time};
use angzarr_embedded_host::{App, Stores};
use angzarr_reads::{ReadPorts, Reads};

mod admin;
mod served;

pub use admin::serve_admin;
/// The App [`ServedApp`] serves, so a dependent names the one this crate
/// links.
pub use angzarr_embedded_host;
pub use served::ServedApp;

/// The edge over an application of stores `R`: its inputs ([`ServedApp`]), the reads `Q` (usually [`ServedReads`], from
/// [`reads`]), behind gate `G`.
pub type AppEdge<R, Q, G> = Edge<ServedApp<R>, Q, G>;

/// The read half over `store`, `app`'s, serving each aggregate as far as
/// `exposure` says (an application's own, `App::exposure`, so an aggregate
/// is read where it is written). Every page it answers, to GetEvents and to
/// Subscribe, is upcast through `app`'s upcasters, so no
/// client is handed a shape the store holds but the application no longer
/// reads (decision 14.39).
pub fn reads<S: ReadPorts, R: Stores + 'static>(
    store: S,
    exposure: Exposure,
    app: &Arc<App<R>>,
) -> ServedReads<S> {
    ServedReads::new(Reads::new(store).with_upcast(app.clone()), exposure)
}

/// The command half `commands` and the reads `reads` behind `gate`: the
/// edge [`serve`] serves, each task it starts (a subscription's served
/// half) handed to `spawn`, the host's spawner, and each wait it keeps
/// (between two questions to the gate about a subscription's caller, and for
/// a slow subscriber) on `time`, the host's.
pub fn edge<C, Q, G: Gate>(
    commands: C,
    reads: Q,
    gate: G,
    spawn: Arc<dyn Spawn>,
    time: Arc<dyn Time>,
) -> Edge<C, Q, G> {
    Edge::new(
        Arc::new(Coordinator::new(commands, reads, gate)),
        spawn,
        time,
    )
}

/// `server`, serving `edge` as the command-handler,
/// event-query and event-stream services on every listener. The host stops what
/// it binds, by angzarr-coordinator-grpc's `Running::shutdown_within`: a stop with
/// no grace waits for each subscriber that does not read.
pub fn serve<C, Q, G>(server: Server, edge: Edge<C, Q, G>) -> Server
where
    C: angzarr_coordinator::Commands + angzarr_coordinator::Served + 'static,
    Q: angzarr_coordinator_grpc::Follows + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    server.add_edge(edge.clone()).add_event_stream(edge)
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;

#[cfg(test)]
#[path = "exposure.test.rs"]
mod exposure;

// One service's suite over its client in process and its gRPC client.
#[cfg(test)]
#[path = "dual_client.test.rs"]
mod dual_client;

// A policy's command to an aggregate served over a connection.
#[cfg(test)]
#[path = "elsewhere.test.rs"]
mod elsewhere;

// An error too large for a gRPC status, over a connection.
#[cfg(test)]
#[path = "large_errors.test.rs"]
mod large_errors;

// A message larger than gRPC's own limit, over every call.
#[cfg(test)]
#[path = "large_events.test.rs"]
mod large_events;

// A stored older shape, read over gRPC.
#[cfg(test)]
#[path = "upcast_reads.test.rs"]
mod upcast_reads;
