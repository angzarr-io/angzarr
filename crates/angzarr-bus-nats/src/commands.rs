//! What the two ends of the command bus agree on: the four calls of
//! `CommandHandlerCoordinatorService` and how each is written on NATS.
//!
//! - **A question** is the call's request, its protobuf, on
//!   `<prefix>.<aggregate>.<edition>.<root>.<call>`: the stream's subject
//!   (`subject.rs`), then the call's name in the service. The time that its
//!   caller has left is in its header [`TIMEOUT`], as gRPC writes it; without a
//!   deadline there is none. The trace that he stands in is in the headers of W3C
//!   Trace Context (`trace.rs`).
//! - **An answer** has the gRPC status that the call came to in its header
//!   [`STATUS`]. Under OK it is the call's response, its protobuf; under any
//!   other the status's details, a `google.rpc.Status`
//!   (`angzarr_proto_status`).

use angzarr_proto::v1::{handler_result, CommandBook, Cover, HandlerResult, ReferenceBook};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    command_handler_coordinator_service_calls as calls, command_result, command_sync_result,
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use async_nats::HeaderMap;
use prost::Message;

/// The first token of the command bus's subjects, unless its host says another.
/// Apart from the events' (`Settings::prefix`), whose JetStream stream would
/// keep what it covers and answer it.
pub(crate) const PREFIX: &str = "angzarr-commands";

/// The header of an answer with its gRPC status, a number.
pub(crate) const STATUS: &str = "grpc-status";

/// The header of a question with the time that its caller has left.
pub(crate) const TIMEOUT: &str = "grpc-timeout";

/// The bytes of a message with `headers` and `body`, as the server counts them
/// against its `max_payload`: a header block is a first line, a line each and an
/// empty one.
pub(crate) fn size(headers: &HeaderMap, body: &[u8]) -> usize {
    if headers.is_empty() {
        return body.len();
    }
    let lines: usize = (headers.iter())
        .flat_map(|(name, values)| values.iter().map(move |value| (name, value)))
        .map(|(name, value)| format!("{name}: {value}\r\n").len())
        .sum();
    "NATS/1.0\r\n\r\n".len() + lines + body.len()
}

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
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Self::Answer, CodedError>>;
}

/// One call's response.
pub(crate) trait Reply: Message + Default {
    /// What says that something was recorded in fewer and fewer words: what is
    /// answered in its place where it is too large, the first that is not.
    /// Nothing where it says no such thing.
    fn shorter(self) -> Vec<Self>;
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
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        to.handle(self, deadline)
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
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        to.handle_sync(self, deadline)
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
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        to.record(self, deadline)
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
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        to.record_sync(self, deadline)
    }
}

impl Reply for Accepted {
    fn shorter(self) -> Vec<Accepted> {
        vec![Accepted {
            events: None,
            ..self
        }]
    }
}

/// `result`'s handler and what became of it, without what that carries.
fn bare(result: &HandlerResult) -> HandlerResult {
    let mut result = result.clone();
    match &mut result.outcome {
        Some(handler_result::Outcome::Answered(answer)) => {
            answer.sent.clear();
        }
        Some(handler_result::Outcome::Failed(why)) => why.typed_args.clear(),
        Some(handler_result::Outcome::AlreadyHandled(_)) | None => {}
    }
    result
}

impl Reply for AcceptedSync {
    fn shorter(self) -> Vec<AcceptedSync> {
        let bare = self.results.iter().map(bare).collect();
        let with = |results| AcceptedSync {
            events: None,
            delivery: self.delivery,
            results,
        };
        let shorter = [self.results.clone(), bare, Vec::new()];
        shorter.map(with).into()
    }
}

impl Reply for CommandResult {
    fn shorter(self) -> Vec<CommandResult> {
        let Some(command_result::Answer::Accepted(accepted)) = self.answer else {
            return Vec::new();
        };
        let shorter = accepted.shorter().into_iter();
        let answers = shorter.map(|accepted| CommandResult {
            answer: Some(command_result::Answer::Accepted(accepted)),
            serialization: None,
        });
        answers.collect()
    }
}

impl Reply for CommandSyncResult {
    fn shorter(self) -> Vec<CommandSyncResult> {
        let Some(command_sync_result::Answer::Accepted(accepted)) = self.answer else {
            return Vec::new();
        };
        let shorter = accepted.shorter().into_iter();
        let answers = shorter.map(|accepted| CommandSyncResult {
            answer: Some(command_sync_result::Answer::Accepted(accepted)),
            serialization: None,
        });
        answers.collect()
    }
}
