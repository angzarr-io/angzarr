//! Another process's events, for a handler that does not join a bus: the
//! client of the coordinators' query and stream services (angzarr-project's
//! `docs/design/cross-process-delivery.md`, section 5).
//!
//! - [`SubscribeFeed`]: the events of some aggregates as a feed of the hub
//!   ([`angzarr_bus::event_hub`]) over `EventStreamService.Subscribe`:
//!   what commits once it is open. A handler here is fed as
//!   one in the writer's own process is, by the same hub, which reads what
//!   the handler missed of a stream at that stream's next event; only the
//!   feed differs.
//! - [`RemoteStore`]: `EventRead` over `EventQueryService.GetEvents`, which
//!   the hub reads the events through, and `ListStreams` over its
//!   `ListStreams` (with the aggregate filter). It writes nothing.
//!
//! An application is given both of an aggregate that it registers as elsewhere: the
//! store as what its events are read through (`Remote::events`), and as what brings them
//! ([`angzarr_bus::event_hub::Feeds`], `Settings::fed_by`). A host with a hub of its own
//! attaches a feed itself:
//!
//! ```no_run
//! # use angzarr_bus::event_hub::{Handler, Hub};
//! # use angzarr_bus::Scope;
//! # use angzarr_ports::StoreError;
//! # use angzarr_store_remote::{RemoteStore, SubscribeFeed};
//! # async fn attach<H: Handler>(hub: &Hub<H>, writer: &RemoteStore) -> Result<(), StoreError> {
//! let feed = SubscribeFeed::open(writer, &Scope::aggregate("order")).await?;
//! // Runs until the connection ends, which it answers with why.
//! hub.attach(feed).await
//! # }
//! ```
//!
//! How often and for how long it attaches again is then that host's to say.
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
