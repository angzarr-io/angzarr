//! What the two ends of the command bus agree on: the four calls of
//! `CommandHandlerCoordinatorService` and how each is written on NATS.
//!
//! - **A question** is the call's request, its protobuf, on
//!   `<prefix>.<aggregate>.<edition>.<root>.<call>`: the stream's subject
//!   (`subject.rs`), then the call's name in the service.
//! - **An answer** has the gRPC status that the call came to in its header
//!   [`STATUS`]. Under OK it is the call's response, its protobuf; under any
//!   other the status's details, a `google.rpc.Status`
//!   (`angzarr_proto_status`).

use angzarr_proto::v1::{CommandBook, Cover, ReferenceBook};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    command_handler_coordinator_service_calls as calls, command_result, command_sync_result,
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use prost::Message;

/// The first token of the command bus's subjects, unless its host says another.
/// Apart from the events' (`Settings::prefix`), whose JetStream stream would
/// keep what it covers and answer it.
pub(crate) const PREFIX: &str = "angzarr-commands";

/// The header of an answer with its gRPC status, a number.
pub(crate) const STATUS: &str = "grpc-status";

/// One call's request: how it is put to a coordinator, and what is answered.
pub(crate) trait Question: Message + Default + Clone {
    type Answer: Reply;
    /// The call's gRPC path.
    const CALL: &'static str;

    /// The stream that it is for.
    fn cover(&self) -> Option<&Cover>;

    fn put<'a>(
        &'a self,
        to: &'a dyn CommandHandlerCoordinatorService,
    ) -> BoxFuture<'a, Result<Self::Answer, CodedError>>;
}

/// One call's response.
pub(crate) trait Reply: Message + Default {
    /// It says that something was recorded, but not what: what is answered in
    /// its place where it is too large. None where it is no such answer.
    fn without_events(self) -> Option<Self>;
}

impl Question for CommandBook {
    type Answer = CommandResult;
    const CALL: &'static str = calls::HANDLE;

    fn cover(&self) -> Option<&Cover> {
        self.cover.as_ref()
    }

    fn put<'a>(
        &'a self,
        to: &'a dyn CommandHandlerCoordinatorService,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        to.handle(self, Deadline::NONE)
    }
}

impl Question for HandleSyncRequest {
    type Answer = CommandSyncResult;
    const CALL: &'static str = calls::HANDLE_SYNC;

    fn cover(&self) -> Option<&Cover> {
        self.command.as_ref()?.cover.as_ref()
    }

    fn put<'a>(
        &'a self,
        to: &'a dyn CommandHandlerCoordinatorService,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        to.handle_sync(self, Deadline::NONE)
    }
}

impl Question for ReferenceBook {
    type Answer = Accepted;
    const CALL: &'static str = calls::RECORD;

    fn cover(&self) -> Option<&Cover> {
        self.cover.as_ref()
    }

    fn put<'a>(
        &'a self,
        to: &'a dyn CommandHandlerCoordinatorService,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        to.record(self, Deadline::NONE)
    }
}

impl Question for RecordSyncRequest {
    type Answer = AcceptedSync;
    const CALL: &'static str = calls::RECORD_SYNC;

    fn cover(&self) -> Option<&Cover> {
        self.fact.as_ref()?.cover.as_ref()
    }

    fn put<'a>(
        &'a self,
        to: &'a dyn CommandHandlerCoordinatorService,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        to.record_sync(self, Deadline::NONE)
    }
}

impl Reply for Accepted {
    fn without_events(mut self) -> Option<Accepted> {
        self.events.take().map(|_| self)
    }
}

impl Reply for AcceptedSync {
    fn without_events(mut self) -> Option<AcceptedSync> {
        self.events.take().map(|_| self)
    }
}

impl Reply for CommandResult {
    fn without_events(self) -> Option<CommandResult> {
        let Some(command_result::Answer::Accepted(accepted)) = self.answer else {
            return None;
        };
        let accepted = command_result::Answer::Accepted(accepted.without_events()?);
        Some(CommandResult {
            answer: Some(accepted),
        })
    }
}

impl Reply for CommandSyncResult {
    fn without_events(self) -> Option<CommandSyncResult> {
        let Some(command_sync_result::Answer::Accepted(accepted)) = self.answer else {
            return None;
        };
        let accepted = command_sync_result::Answer::Accepted(accepted.without_events()?);
        Some(CommandSyncResult {
            answer: Some(accepted),
        })
    }
}
