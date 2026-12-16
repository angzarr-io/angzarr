//! A coordinator elsewhere, reached over gRPC: angzarr-embedded's
//! [`CoordinatorPort`] as a client of angzarr's
//! `CommandHandlerCoordinatorService`, for an aggregate whose streams another
//! process owns ([`Registry::remote`]). `handle` is `Handle`, answering
//! the server's `CommandResult` as the kernel's [`Answered`] (accepted,
//! its events under APPLIED or DUPLICATE, or refused with its typed
//! refusal); `record` is `Record`, answering its `Accepted`.
//!
//! The caller makes the channel (a Unix socket, TCP, TLS: the transport is
//! the composition root's) and may give a tonic `Interceptor`, through
//! which every call goes: the credential the server's gate identifies is
//! its to add (angzarr-proto-transport-distributed's `BearerInterceptor`
//! presents a bearer). The port knows nothing of credentials.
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

use angzarr_embedded::{Answered, Coordinated, CoordinatorPort};
use angzarr_proto::v1::{CommandBook, Cover, ReferenceBook};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::{command_result, Accepted, CommandResult};
use angzarr_router::error::CodedError;
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::remote::status_to_coded;

/// A coordinator elsewhere over `channel`, every call through the
/// interceptor `I`: the port
/// [`Registry::remote`](angzarr_embedded::Registry::remote) is given.
#[derive(Clone)]
pub struct RemoteCoordinator<I = fn(Request<()>) -> Result<Request<()>, Status>> {
    client: CommandHandlerCoordinatorServiceClient<InterceptedService<Channel, I>>,
}

impl RemoteCoordinator {
    /// The coordinator served on `channel`, its calls as they are: no
    /// credential is presented.
    pub fn new(channel: Channel) -> RemoteCoordinator {
        RemoteCoordinator::intercepted(channel, Ok)
    }
}

impl<I: Interceptor> RemoteCoordinator<I> {
    /// The coordinator served on `channel`, every call through
    /// `interceptor`, which adds what the server's gate identifies.
    pub fn intercepted(channel: Channel, interceptor: I) -> RemoteCoordinator<I> {
        RemoteCoordinator {
            client: CommandHandlerCoordinatorServiceClient::with_interceptor(channel, interceptor),
        }
    }
}

/// `Handle` for a command, `Record` for a fact, either provenance (a
/// client's, or a policy's produced one): who may claim `produced` is the
/// server's gate's to enforce (decision 14.121), so a process whose kernel
/// steps a policy into a remote aggregate presents, through its
/// interceptor, a credential its gate admits.
impl<I: Interceptor + Clone + Send + Sync + 'static> CoordinatorPort for RemoteCoordinator<I> {
    fn handle(&self, book: CommandBook) -> Coordinated<'_> {
        let aggregate = aggregate_of(book.cover.as_ref());
        let request = Request::new(book);
        let mut client = self.client.clone();
        Box::pin(async move { answered(&aggregate, client.handle(request).await) })
    }

    fn record(&self, book: ReferenceBook) -> Coordinated<'_> {
        let aggregate = aggregate_of(book.cover.as_ref());
        let request = Request::new(book);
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

#[cfg(test)]
#[path = "coordinator.test.rs"]
mod tests;
