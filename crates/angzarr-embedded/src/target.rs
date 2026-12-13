//! Where a command for an aggregate is handled: the routing seam.
//!
//! Every command the kernel handles, the application's own and every
//! policy step's, names its aggregate in `cover.aggregate`, and the registry
//! resolves that name to a [`Target`]: an aggregate handled here (its handler
//! in this process, or in a child behind a local socket, the kernel's
//! pipeline over the kernel's store either way), or an aggregate whose streams
//! another coordinator owns, reached through a [`CoordinatorPort`] (a
//! distributed angzarr's `CommandHandlerCoordinatorService`, say). The
//! kernel knows only the port: what sits behind it is the composition
//! root's, so a transport is added without touching the kernel.
//!
//! A command for a remote aggregate is checked and identified here (its
//! command id fixed before it leaves, so a retry is deduplicated there; a
//! correlation its sender left unset is left unset, for the remote
//! coordinator's own default), then handed to the port (the coordinator's
//! `forward`);
//! nothing of its stream is loaded, admitted, decided or written here, and
//! no policy, projector or process manager here handles its events
//! ([`Misconfigured::RemoteSource`](super::Misconfigured::RemoteSource)). Its answer
//! comes back as a local aggregate's would: its events, a duplicate, its
//! refusal, or a failure under the class its status gives. A policy's step into a remote
//! aggregate goes the same way, the policy's position written here.

use std::future::Future;
use std::pin::Pin;

use angzarr_proto::v1::{CommandBook, DeliveryOutcome, EventBook, ReferenceBook};
use angzarr_proto::Any;
use angzarr_router::error::CodedError;
use angzarr_router::router::DynCommandHandler;

/// What a coordinator answers for one input, in core's messages, as
/// `CommandHandlerCoordinatorService.Handle` and `Record` answer it (the
/// distributed transport's `CommandResult` and `Accepted`, decisions 14.64
/// and 14.105, which the kernel never names: a port over that transport
/// builds this from them).
#[derive(Clone, Debug, PartialEq)]
pub enum Answered {
    /// The input was accepted: the addressed stream's events (those
    /// persisted, or, for a duplicate, those the stream already held; its
    /// cover unset means the input's) and what the coordinator did with
    /// the delivery.
    Accepted {
        events: Option<EventBook>,
        delivery: DeliveryOutcome,
    },
    /// The command was refused: its typed refusal, packed (never for a
    /// fact).
    Refused(Any),
}

/// What a [`CoordinatorPort`]'s call is: a `Send` future, so the kernel's
/// own future stays `Send` across it.
pub type Coordinated<'a> = Pin<Box<dyn Future<Output = Result<Answered, CodedError>> + Send + 'a>>;

/// A coordinator elsewhere that owns an aggregate's streams, as the kernel
/// reaches it: angzarr's `CommandHandlerCoordinatorService`. It is handed
/// the input as the kernel identified it (its id fixed here, so a retry is
/// deduplicated there; a client's correlation as its sender set it, or
/// unset), a produced one included (decision 14.119: `Handle` and
/// `Record` take either provenance), and answers as `Handle` or `Record`
/// does ([`Answered`]); or an error status, as the router carries one
/// ([`CodedError`]: a bug, a retryable failure), which the kernel treats
/// as it treats a local handler's.
pub trait CoordinatorPort: Send + Sync {
    /// Handle `book`, a command for one of this coordinator's aggregates
    /// (`Handle`).
    fn handle(&self, book: CommandBook) -> Coordinated<'_>;

    /// Record `book`, a fact for one of this coordinator's aggregates
    /// (`Record`).
    fn record(&self, book: ReferenceBook) -> Coordinated<'_>;
}

/// What an aggregate name resolves to ([`Registry::target`](super::Registry::target)).
pub enum Target<'r> {
    /// Handled here: the kernel's pipeline over its own store, deciding
    /// through this handler (in this process, or a child's behind its
    /// socket).
    Local(&'r dyn DynCommandHandler),
    /// Handled by the coordinator that owns the aggregate's streams: nothing
    /// of it is loaded or written here.
    Remote(&'r dyn CoordinatorPort),
}

impl std::fmt::Debug for Target<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Target::Local(handler) => f.debug_tuple("Local").field(&handler.name()).finish(),
            Target::Remote(_) => f.write_str("Remote"),
        }
    }
}

#[cfg(test)]
#[path = "target.test.rs"]
mod tests;
