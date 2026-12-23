//! Another process's events, for a handler that does not join a bus: the
//! client of the coordinators' query and stream services (angzarr-project's
//! `docs/design/cross-process-delivery.md`, section 5).
//!
//! - [`SubscribeFeed`]: one aggregate's events as a feed of the hub
//!   ([`angzarr_bus::event_hub`]) over `EventStreamService.Subscribe`, in
//!   every edition, from the handler's positions: what is past them, then
//!   what commits after. A handler here is fed as one in the writer's own
//!   process is, by the same hub; only the feed differs.
//! - [`RemoteStore`]: `EventRead` over `EventQueryService.GetEvents`, which
//!   the hub reads the events through, and `ListStreams` over its
//!   `ListStreams` (with the aggregate filter). It writes nothing.
//!
//! A host attaches a feed for each aggregate its handler reads:
//!
//! ```no_run
//! # use angzarr_bus::event_hub::{Handler, Hub};
//! # use angzarr_ports::{Processed, StoreError};
//! # use angzarr_store_remote::{RemoteStore, SubscribeFeed};
//! # async fn attach<H: Handler, S: Processed>(
//! #     hub: &Hub<H>, writer: &RemoteStore, own: &S,
//! # ) -> Result<(), StoreError> {
//! let positions = own.processed("reactor-order-shipping").await?;
//! let feed = SubscribeFeed::open(writer, "order", &positions).await?;
//! // Runs until the connection ends, which it answers with why.
//! hub.attach(feed).await
//! # }
//! ```
//!
//! How often and for how long it attaches again is the host's to say, with
//! the positions read anew each time.
//!
//! Neither knows credentials: the writer's gate identifies a caller by what
//! the host's tonic `Interceptor` puts on each call
//! ([`RemoteStore::intercepted`]; angzarr-proto-transport-distributed's
//! `BearerInterceptor` for a bearer).

mod feed;
mod remote;

#[cfg(test)]
#[path = "writer.test.rs"]
mod writer;

pub use feed::SubscribeFeed;
pub use remote::RemoteStore;
