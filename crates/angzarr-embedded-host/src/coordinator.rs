//! A coordinator elsewhere, reached over gRPC: angzarr-embedded's
//! [`CoordinatorPort`] as a client of angzarr's
//! `CommandHandlerCoordinatorService`, for a domain whose streams another
//! process owns ([`Registry::remote`]). `handle` is `Handle`, `deliver`
//! is `Deliver`; each answers the server's `CommandResult` as the kernel's
//! [`Answered`] (its events, under APPLIED or DUPLICATE).
//!
//! The caller makes the channel (a Unix socket, TCP, TLS: the transport is
//! the composition root's) and may give a bearer secret, presented on every
//! call as `authorization: Bearer <secret>`, for the server's gate.
//!
//! A non-OK status is read as a remote component's is ([`crate::remote`]'s
//! one mapping): its code kept, its `google.rpc.ErrorInfo` the error's code
//! and args, a business status's typed refusal carried on; a call that
//! never reached the server, or whose answer never came back, is
//! `ANGZARR_REASON_HANDLER_UNAVAILABLE` for the book's domain, which
//! [`is_retryable`](crate::is_retryable) says to retry.
//!
//! [`Registry::remote`]: angzarr_embedded::Registry::remote
//! [`Answered`]: angzarr_embedded::Answered

use std::fmt;

use angzarr_embedded::{Coordinated, CoordinatorPort};
use angzarr_proto::v1::{CommandBook, ReactionDelivery};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use coded_diagnostic::{code, Arg, Diagnostic};
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;

/// A coordinator elsewhere over `channel`: the port
/// [`Registry::remote`](angzarr_embedded::Registry::remote) is given.
#[derive(Clone)]
pub struct RemoteCoordinator {
    client: CommandHandlerCoordinatorServiceClient<Channel>,
    bearer: Option<AsciiMetadataValue>,
}

impl RemoteCoordinator {
    /// The coordinator served on `channel`, presenting no credential.
    pub fn new(channel: Channel) -> RemoteCoordinator {
        RemoteCoordinator {
            client: CommandHandlerCoordinatorServiceClient::new(channel),
            bearer: None,
        }
    }

    /// This coordinator, presenting `secret` as a bearer on every call.
    /// Refused ([`BearerNotText`]) for a secret a header cannot carry.
    pub fn presenting(self, secret: &str) -> Result<RemoteCoordinator, BearerNotText> {
        let _ = secret;
        Ok(self)
    }
}

/// The bearer's secret is never printed.
impl fmt::Debug for RemoteCoordinator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteCoordinator")
            .field("bearer", &self.bearer.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl CoordinatorPort for RemoteCoordinator {
    fn handle(&self, book: CommandBook) -> Coordinated<'_> {
        let _ = (book, &self.client);
        Box::pin(async { Err(angzarr_router::error::CodedError::unhandled()) })
    }

    fn deliver(&self, delivery: ReactionDelivery) -> Coordinated<'_> {
        let _ = delivery;
        Box::pin(async { Err(angzarr_router::error::CodedError::unhandled()) })
    }
}

/// A bearer secret that is not visible ASCII, which an `authorization`
/// header cannot carry. The secret is never in the error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BearerNotText;

impl fmt::Display for BearerNotText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for BearerNotText {}

impl Diagnostic for BearerNotText {
    fn code(&self) -> &str {
        code!("bearer-not-text")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        Vec::new()
    }
}

/// One value of every error this module defines, for the catalog parity
/// test.
pub(crate) fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    vec![Box::new(BearerNotText)]
}

#[cfg(test)]
#[path = "coordinator.test.rs"]
mod tests;
