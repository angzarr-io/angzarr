//! The broker-free `Subscribe` client: a remote event handler's reads of a
//! writer in another process, for a subscriber that does not join the bus
//! (angzarr-project's `docs/design/cross-process-delivery.md`, section 5).
//!
//! - `SubscribeTransport`: angzarr-bus's push `Transport` over
//!   `EventStreamService.Subscribe`, one subscription per aggregate of the
//!   scope, on every timeline (`AggregateFrom` with no `OneEdition`: an
//!   edition forked later included), opened at the subscriber's marks
//!   (`Opening::marks`, which the bus reads from the subscription's
//!   tracker, wherever it keeps them). The writer catches each stream up
//!   from there, then sends what commits after. The bus (`Hub`) on top of
//!   it is unchanged: its gap recovery reads the writer's store through
//!   `RemoteStore`, and it de-duplicates by stream sequence.
//! - `RemoteStore`: `EventRead` over `EventQueryService.GetEvents` and
//!   `ListStreams` over its `ListStreams` (with the aggregate filter), behind
//!   the writer's bearer gate. It writes nothing.
//!
//! Events only: no presence, and no credit protocol beyond the transport's
//! own flow control.

mod remote;
mod transport;

#[cfg(test)]
#[path = "writer.test.rs"]
mod writer;

#[cfg(test)]
#[path = "on_tokio.test.rs"]
mod on_tokio;

pub use remote::{Bearer, RemoteStore};
pub use transport::{SubscribeSettings, SubscribeTransport};
