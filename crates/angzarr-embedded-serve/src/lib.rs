//! Serves an embedded kernel over the coordinator edges: angzarr-coordinator-grpc's
//! `EditionAdminService` (`EndEdition`), `EventQueryService` (`GetEvents`,
//! `ListStreams`) and `EventStreamService` (`Subscribe`), behind the
//! application's [`Gate`], over angzarr-embedded's kernel and its store.
//!
//! - [`KernelEditions`]: the edge's command half, `EndEdition` by
//!   `Kernel::end_edition` on the store (the kernel's retries, a fresh
//!   [`Sampled`] for each call). It serves no aggregate's inputs: a command
//!   or a fact is refused as one not served.
//! - [`reads`]: the edge's read half, angzarr-reads' engine over the same
//!   store, serving each aggregate at the [`Reach`] the application exposes
//!   it at.
//! - [`coded`]: a kernel failure as the edge answers it.
//! - [`edge`] puts the halves behind a gate, and [`serve`] adds the three
//!   services to a [`Server`].
//!
//! Group A (licences.tsv): it links the coordinators' edge, so no crate of
//! group B or C may depend on it. Its dependencies, each with why, are in
//! its Cargo.toml: angzarr-coordinator (the edge's halves, gate and
//! `Coded`), angzarr-coordinator-grpc (the edge and its server),
//! angzarr-embedded (the kernel served) and angzarr-reads (the read engine).

use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_coordinator::{Coordinator, Gate, Reach};
use angzarr_coordinator_grpc::{Edge, ServedReads, Server};
use angzarr_embedded::Sampled;
use angzarr_reads::{ReadPorts, Reads};

mod answer;
mod editions;

pub use answer::coded;
pub use editions::KernelEditions;

/// The edge over a kernel's store `S`: its EndEdition, the reads `R`
/// (usually [`ServedReads`] of `S`, from [`reads`]), behind gate `G`.
pub type KernelEdge<S, R, G> = Edge<KernelEditions<S>, R, G>;

/// The read half over `store`, serving each aggregate in `served` at its
/// reach; any other is served nowhere.
pub fn reads<S: ReadPorts>(store: S, served: BTreeMap<String, Reach>) -> ServedReads<S> {
    ServedReads::new(Reads::new(store), served)
}

/// `editions` and `reads` behind `gate`: the edge [`serve`] serves.
pub fn edge<S, R, G: Gate>(editions: KernelEditions<S>, reads: R, gate: G) -> KernelEdge<S, R, G> {
    Edge::new(Arc::new(Coordinator::new(editions, reads, gate)))
}

/// `server`, serving `edge` as the edition-admin, event-query and
/// event-stream services (and the command-handler service, which answers
/// every input as not served) on every listener.
pub fn serve<S, R, G>(server: Server, edge: KernelEdge<S, R, G>) -> Server
where
    KernelEditions<S>: angzarr_coordinator::Commands + 'static,
    R: angzarr_coordinator_grpc::Follows + 'static,
    G: Gate + 'static,
    G::Identity: 'static,
{
    server.add_edge(edge.clone()).add_event_stream(edge)
}

/// What the edge samples each call at: the application's clock and its
/// minted UUIDv7.
pub(crate) type Sample = Arc<dyn Fn() -> Sampled + Send + Sync>;

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
