//! A coordinator elsewhere, reached over gRPC: angzarr-embedded's
//! [`CoordinatorPort`] as a client of angzarr's
//! `CommandHandlerCoordinatorService`, for an aggregate whose streams another
//! process owns ([`Registry::remote`]). `handle` is `Handle`, answering
//! the server's `CommandResult` as the kernel's [`Answered`] (accepted,
//! its events under APPLIED or DUPLICATE, or refused with its typed
//! refusal); `record` is `Record`, answering its `Accepted`.
//!
//! The caller makes the channel (a Unix socket, TCP, TLS: the transport is
//! the composition root's) and may give a bearer secret, presented on every
//! call as `authorization: Bearer <secret>`, for the server's gate.
//!
//! A non-OK status is read as a remote component's is ([`crate::remote`]'s
//! one mapping): its code kept, its `google.rpc.ErrorInfo` the error's code
//! and args; a call that
//! never reached the server, or whose answer never came back, is
//! `ANGZARR_REASON_HANDLER_UNAVAILABLE` for the book's aggregate, which
//! [`is_retryable`](crate::is_retryable) says to retry.
//!
//! [`Registry::remote`]: angzarr_embedded::Registry::remote
//! [`Answered`]: angzarr_embedded::Answered

use std::fmt;

use angzarr_embedded::{Answered, Coordinated, CoordinatorPort};
use angzarr_proto::v1::AngzarrReason;
use angzarr_proto::v1::{CommandBook, Cover, ReferenceBook};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::{command_result, Accepted, CommandResult};
use angzarr_router::error::CodedError;
use coded_diagnostic::{Arg, Diagnostic};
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

/// `Handle` for a command, `Record` for a fact, either provenance (a
/// client's, or a policy's produced one): who may claim `produced` is the
/// server's gate's to enforce (decision 14.121), so a process whose kernel
/// steps a policy into a remote aggregate presents a bearer its gate admits.
impl CoordinatorPort for RemoteCoordinator {
    fn handle(&self, book: CommandBook) -> Coordinated<'_> {
        let aggregate = aggregate_of(book.cover.as_ref());
        let request = self.request(book);
        let mut client = self.client.clone();
        Box::pin(async move { answered(&aggregate, client.handle(request).await) })
    }

    fn record(&self, book: ReferenceBook) -> Coordinated<'_> {
        let aggregate = aggregate_of(book.cover.as_ref());
        let request = self.request(book);
        let mut client = self.client.clone();
        Box::pin(async move { recorded(&aggregate, client.record(request).await) })
    }
}

/// The aggregate a cover names; none is the empty aggregate.
fn aggregate_of(cover: Option<&Cover>) -> String {
    cover
        .map(|cover| cover.aggregate.clone())
        .unwrap_or_default()
}

/// The server's answer to `Handle` in the kernel's terms: accepted, its
/// events and delivery, or refused, its typed refusal; or its status as
/// the router's error for `aggregate`. An answer with neither arm is
/// accepted with nothing, as an empty `Accepted` is.
fn answered(
    aggregate: &str,
    result: Result<Response<CommandResult>, Status>,
) -> Result<Answered, CodedError> {
    let result = result
        .map_err(|status| status_to_coded(aggregate, &status))?
        .into_inner();
    Ok(match result.answer {
        Some(command_result::Answer::Refused(refusal)) => Answered::Refused(refusal),
        Some(command_result::Answer::Accepted(accepted)) => accepted_of(accepted),
        None => accepted_of(Accepted::default()),
    })
}

/// The server's answer to `Record` in the kernel's terms, as [`answered`].
fn recorded(
    aggregate: &str,
    result: Result<Response<Accepted>, Status>,
) -> Result<Answered, CodedError> {
    let accepted = result
        .map_err(|status| status_to_coded(aggregate, &status))?
        .into_inner();
    Ok(accepted_of(accepted))
}

/// An `Accepted` as the kernel's accepted answer.
fn accepted_of(accepted: Accepted) -> Answered {
    Answered::Accepted {
        delivery: accepted.delivery(),
        events: accepted.events,
    }
}

/// A bearer secret that is not visible ASCII, which an `authorization`
/// header cannot carry. The secret is never in the error.
/// `ANGZARR_REASON_BEARER_NOT_TEXT` (decision 14.157).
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
        AngzarrReason::BearerNotText.as_str_name()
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
