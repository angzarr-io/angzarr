//! A coordinator elsewhere, reached over gRPC: angzarr's
//! `CommandHandlerCoordinatorService`, its generated trait, as a client of
//! one another process serves, for an aggregate whose streams that process
//! owns ([`Registry::remote`]). It makes the two calls the kernel makes,
//! `Handle` and `Record`; its others are unimplemented.
//!
//! The caller makes the channel (a Unix socket, TCP, TLS: the transport is
//! the composition root's) and may give a tonic `Interceptor`, through
//! which every call goes: the credential the server's gate identifies is
//! its to add (angzarr-proto-transport-distributed's `BearerInterceptor`
//! presents a bearer). It knows nothing of credentials.
//!
//! A non-OK status is read as a remote component's is ([`crate::remote`]'s
//! one mapping): its code kept, its `google.rpc.ErrorInfo` the error's code
//! and args; a call that
//! never reached the server, or whose answer never came back (in its
//! deadline, when it has one), is
//! `ANGZARR_REASON_HANDLER_UNAVAILABLE` for the book's aggregate, which
//! [`is_retryable`](crate::is_retryable) says to retry.
//!
//! [`Registry::remote`]: angzarr_embedded::Registry::remote

use angzarr_proto::v1::{CommandBook, Cover, ReferenceBook};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::{
    Accepted, CommandHandlerCoordinatorService, CommandResult,
};
use angzarr_router::error::CodedError;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

use crate::remote;

/// A coordinator elsewhere over `channel`, every call through the
/// interceptor `I`: what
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
impl<I: Interceptor + Clone + Send + Sync + 'static> CommandHandlerCoordinatorService
    for RemoteCoordinator<I>
{
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        let mut client = self.client.clone();
        let request = under(book, deadline);
        Box::pin(async move { answered(book.cover.as_ref(), client.handle(request).await) })
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        let mut client = self.client.clone();
        let request = under(book, deadline);
        Box::pin(async move { answered(book.cover.as_ref(), client.record(request).await) })
    }
}

/// `book` as its call sends it, under `deadline`.
fn under<T: Clone>(book: &T, deadline: Deadline) -> Request<T> {
    let mut request = Request::new(book.clone());
    if let Some(span) = deadline.span() {
        request.set_timeout(span);
    }
    request
}

/// The server's answer about `cover`'s stream, or its status as the
/// router's error for the aggregate `cover` names (none: the empty one).
fn answered<T>(
    cover: Option<&Cover>,
    result: Result<Response<T>, Status>,
) -> Result<T, CodedError> {
    let aggregate = cover.map_or("", |cover| cover.aggregate.as_str());
    result
        .map(Response::into_inner)
        .map_err(|status| remote::answered(aggregate, &status))
}

#[cfg(test)]
#[path = "coordinator.test.rs"]
mod tests;
