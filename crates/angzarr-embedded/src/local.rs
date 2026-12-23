//! [`Local`]: a coordinator service in this process, called as over gRPC.
//!
//! A component on tasks of its own ([`angzarr_bus::component`]) is reached
//! through its lanes. [`Local`] is the service's generated trait over them,
//! as the service's gRPC `Client` is the same trait over a channel: what
//! calls a component holds the trait and cannot tell which it has, so a
//! component moves out of the process by a change of client. The two answer
//! alike: the same messages, the same errors, the same deadline.
//!
//! There is one for each coordinator service whose calls cross between
//! components: an aggregate's (`Local<dyn CommandHandlerCoordinatorService>`)
//! and a projector's (`Local<dyn ProjectorCoordinatorService>`). Inside a
//! component its step answers a call by asking the service it holds
//! ([`Called::ask`]). No call of a component's own business code goes
//! through one: that would be a second queue.
//!
//! A call waits in the lane of the stream its book names, the main timeline
//! under no edition, as the commits name it.

use angzarr_bus::component::LocalClient;
use angzarr_ports::{BoxFuture, MaybeSend};
use angzarr_proto::v1::{CommandBook, Cover, EventBook, Projection, ReferenceBook};
use angzarr_proto::{CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, ProjectorCoordinatorService, RecordSyncRequest,
};

/// A coordinator service whose calls a component's lanes carry: its calls
/// as one request, and their answers as one response.
pub trait Called {
    /// One of its calls, with its message.
    type Request: MaybeSend + 'static;
    /// The answer of one of its calls.
    type Response: MaybeSend + 'static;

    /// `request` asked of this service: a component's step answers the
    /// call it was given so.
    fn ask<'a>(
        &'a self,
        request: &'a Self::Request,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Self::Response, CodedError>>;
}

/// The service `Svc` of a component of this process, through its lanes
/// ([`Running::client`](angzarr_bus::component::Running::client)). A clone
/// reaches the same component.
pub struct Local<Svc: Called + ?Sized> {
    client: LocalClient<Svc::Request, Svc::Response>,
}

impl<Svc: Called + ?Sized> Local<Svc> {
    /// The component `client` reaches.
    pub fn new(client: LocalClient<Svc::Request, Svc::Response>) -> Local<Svc> {
        Local { client }
    }
}

impl<Svc: Called + ?Sized> Clone for Local<Svc> {
    fn clone(&self) -> Self {
        Local::new(self.client.clone())
    }
}

/// A service's calls as one request, their answers as one response, and
/// [`Local`] as the service: each call goes to the lane of the stream
/// `$stream` finds in its message.
macro_rules! service {
    (
        $service:ident, $request:ident, $response:ident;
        $($variant:ident $method:ident($input:ty) -> $output:ty, on $stream:expr;)+
    ) => {
        #[doc = concat!("One call of `", stringify!($service), "`.")]
        #[derive(Clone, Debug, PartialEq)]
        pub enum $request {
            $($variant($input),)+
        }

        #[doc = concat!("The answer of one call of `", stringify!($service), "`.")]
        #[derive(Clone, Debug, PartialEq)]
        pub enum $response {
            $($variant($output),)+
        }

        impl Called for dyn $service {
            type Request = $request;
            type Response = $response;

            fn ask<'a>(
                &'a self,
                request: &'a $request,
                deadline: Deadline,
            ) -> BoxFuture<'a, Result<$response, CodedError>> {
                Box::pin(async move {
                    match request {
                        $($request::$variant(request) => {
                            self.$method(request, deadline).await.map($response::$variant)
                        })+
                    }
                })
            }
        }

        impl $service for Local<dyn $service> {
            $(fn $method<'a>(
                &'a self,
                request: &'a $input,
                deadline: Deadline,
            ) -> BoxFuture<'a, Result<$output, CodedError>> {
                let stream = $stream(request).cloned().unwrap_or_default();
                let request = $request::$variant(request.clone());
                let answer = self.client.call(stream, request, deadline);
                Box::pin(async move {
                    match answer.await.map_err(CodedError::received)? {
                        $response::$variant(answer) => Ok(answer),
                        // A step that answers one call as another: its bug.
                        _ => Err(CodedError::unhandled()),
                    }
                })
            })+
        }
    };
}

service! {
    CommandHandlerCoordinatorService, CommandHandlerCall, CommandHandlerAnswer;
    Handle handle(CommandBook) -> CommandResult, on command_stream;
    HandleAsync handle_async(CommandBook) -> (), on command_stream;
    HandleSync handle_sync(HandleSyncRequest) -> CommandSyncResult,
        on |sync: &'a HandleSyncRequest| sync.command.as_ref().and_then(command_stream);
    Record record(ReferenceBook) -> Accepted, on fact_stream;
    RecordSync record_sync(RecordSyncRequest) -> AcceptedSync,
        on |sync: &'a RecordSyncRequest| sync.fact.as_ref().and_then(fact_stream);
}

service! {
    ProjectorCoordinatorService, ProjectorCall, ProjectorAnswer;
    HandleSync handle_sync(EventBook) -> Projection, on event_stream;
    HandleAsync handle_async(EventBook) -> (), on event_stream;
}

fn command_stream(book: &CommandBook) -> Option<&Cover> {
    book.cover.as_ref()
}

fn fact_stream(book: &ReferenceBook) -> Option<&Cover> {
    book.cover.as_ref()
}

fn event_stream(book: &EventBook) -> Option<&Cover> {
    book.cover.as_ref()
}

#[cfg(test)]
#[path = "local.test.rs"]
mod tests;
