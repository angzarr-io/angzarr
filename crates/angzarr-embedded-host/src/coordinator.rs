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

use angzarr_embedded::{Answered, Coordinated, CoordinatorPort};
use angzarr_proto::v1::{CommandBook, Cover, ReactionDelivery};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::CommandResult;
use angzarr_router::error::CodedError;
use coded_diagnostic::{code, Arg, Diagnostic};
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::remote::status_to_coded;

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
        let bearer =
            AsciiMetadataValue::try_from(format!("Bearer {secret}")).map_err(|_| BearerNotText)?;
        Ok(RemoteCoordinator {
            bearer: Some(bearer),
            ..self
        })
    }

    /// `message` as a request, presenting the bearer, if there is one.
    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(bearer) = &self.bearer {
            request.metadata_mut().insert(AUTHORIZATION, bearer.clone());
        }
        request
    }
}

/// The header a bearer travels in.
const AUTHORIZATION: &str = "authorization";

/// `Handle` for a client's command or fact; `Deliver`, the framework's
/// RPC, for a policy's reaction, which the server's gate admits only from
/// a framework principal: a process whose kernel steps a policy into a
/// remote domain presents a bearer its gate identifies as one.
impl CoordinatorPort for RemoteCoordinator {
    fn handle(&self, book: CommandBook) -> Coordinated<'_> {
        let domain = domain_of(book.cover.as_ref());
        let request = self.request(book);
        let mut client = self.client.clone();
        Box::pin(async move { answered(&domain, client.handle(request).await) })
    }

    fn deliver(&self, delivery: ReactionDelivery) -> Coordinated<'_> {
        let domain = domain_of(delivery.cover.as_ref());
        let request = self.request(delivery);
        let mut client = self.client.clone();
        Box::pin(async move { answered(&domain, client.deliver(request).await) })
    }
}

/// The domain a cover names; none is the empty domain.
fn domain_of(cover: Option<&Cover>) -> String {
    cover.map(|cover| cover.domain.clone()).unwrap_or_default()
}

/// The server's answer in the kernel's terms: its events and delivery, or
/// its status as the router's error for `domain`.
fn answered(
    domain: &str,
    result: Result<Response<CommandResult>, Status>,
) -> Result<Answered, CodedError> {
    let result = result
        .map_err(|status| status_to_coded(domain, &status))?
        .into_inner();
    Ok(Answered {
        delivery: result.delivery(),
        events: result.events,
    })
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
