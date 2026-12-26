//! [`CommandSender`]: the asking end of the command bus.

use std::sync::Arc;

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{CommandBook, ReferenceBook};
use angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_proto_status::call::{self, Call, Time};
use angzarr_proto_status::to_status;
use angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use async_nats::client::RequestErrorKind;
use async_nats::connection::State;
use prost::Message;
use tonic::{Response, Status};

use crate::commands::{Question, PREFIX, STATUS};
use crate::{subject, NatsError};

/// The coordinators of other processes, reached over the [command
/// bus](crate#the-command-bus): what an application registers for an aggregate
/// elsewhere, or a generated client is made with. One is enough for every
/// aggregate: a message's own stream names the subject it is asked on.
///
/// Its caller is answered as the coordinator's own process would answer it, and
/// told of what goes wrong on the way:
///
/// | What happened | What its caller is told | Again? |
/// |---|---|---|
/// | nobody listens for the stream, or the server is away | UNAVAILABLE `ANGZARR_REASON_HANDLER_UNAVAILABLE`, `cause` `transport`, at once | yes |
/// | the receiver is stopping | UNAVAILABLE `ANGZARR_REASON_COMPONENT_STOPPED` | yes |
/// | no answer comes: it was lost, or the coordinator hangs | what its limit makes of it: `ANGZARR_REASON_DEADLINE_PASSED` under a deadline | yes |
/// | the message is larger than the server takes | OUT_OF_RANGE [`NatsError::TooLarge`]; it was not sent | no |
/// | the answer is, and something was recorded | accepted, the events absent | |
/// | the answer is, and it is anything else | OUT_OF_RANGE [`NatsError::TooLarge`] | no |
/// | somebody else answered | INTERNAL [`NatsError::Stranger`] | no |
///
/// Sent again under the same id, a message is recorded once, whatever became of
/// the first.
///
/// A call without a deadline waits for ever: `angzarr_embedded::Remote` gives
/// every call its limit. One that the server's permissions forbid is never
/// answered either; the client tells its host (`async_nats::Event::ServerError`).
#[derive(Clone)]
pub struct CommandSender {
    client: async_nats::Client,
    time: Arc<dyn Time>,
    prefix: String,
}

impl CommandSender {
    /// Asking over `client`, the host's, a deadline timed on `time`, the
    /// host's.
    pub fn new(client: async_nats::Client, time: Arc<dyn Time>) -> CommandSender {
        CommandSender {
            client,
            time,
            prefix: PREFIX.to_string(),
        }
    }

    /// On subjects under `prefix`, as the receivers are ([`CommandReceiver::prefix`]).
    ///
    /// [`CommandReceiver::prefix`]: crate::CommandReceiver::prefix
    pub fn prefix(mut self, prefix: impl Into<String>) -> CommandSender {
        self.prefix = prefix.into();
        self
    }

    /// `question` asked, and its answer by `deadline`.
    fn ask<'a, Q: Question>(
        &'a self,
        question: &'a Q,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Q::Answer, CodedError>> {
        let to = Call {
            component: question
                .cover()
                .map_or("", |stream| stream.aggregate.as_str()),
            path: Q::CALL,
        };
        call::ask(&*self.time, to, deadline, question, move |_| {
            self.answered(question)
        })
    }

    async fn answered<Q: Question>(&self, question: &Q) -> Result<Response<Q::Answer>, Status> {
        // Here, so that an encoder that panics is the crash of this call.
        let body = call::answered(async { Ok(question.encode_to_vec()) }).await?;
        let state = self.client.connection_state();
        if state != State::Connected {
            return Err(Status::unavailable(state.to_string()));
        }
        let stream = question.cover().cloned().unwrap_or_default();
        let subject = subject::of_call(&self.prefix, &stream, Q::CALL);
        let body = body.into_inner();
        let size = body.len();
        // No limit of the client's own, on its own clock: the caller's is.
        let request = async_nats::Request::new()
            .payload(body.into())
            .timeout(None);
        let answer = self.client.send_request(subject.clone(), request).await;
        let answer = answer.map_err(|error| match error.kind() {
            RequestErrorKind::MaxPayloadExceeded => too_large(&self.client, &subject, size),
            _ => Status::unavailable(error.to_string()),
        })?;
        read(&subject, &answer).map(Response::new)
    }
}

/// `size` bytes on `subject`, more than the server of `client` takes.
pub(crate) fn too_large(client: &async_nats::Client, subject: &str, size: usize) -> Status {
    let error = NatsError::TooLarge {
        subject: subject.to_string(),
        size: u64::try_from(size).unwrap_or(u64::MAX),
        limit: u64::try_from(client.max_payload()).unwrap_or(u64::MAX),
    };
    to_status(&error.coded(Code::OutOfRange))
}

/// What `answer`, to a question on `subject`, says.
fn read<A: Message + Default>(subject: &str, answer: &async_nats::Message) -> Result<A, Status> {
    let status = (answer.headers.as_ref())
        .and_then(|headers| headers.get(STATUS))
        .and_then(|status| status.as_str().parse().ok())
        .map(tonic::Code::from_i32);
    match status {
        Some(tonic::Code::Ok) => A::decode(answer.payload.clone())
            .map_err(|undecodable| Status::internal(undecodable.to_string())),
        Some(code) => Err(Status::with_details(code, "", answer.payload.clone())),
        None => {
            let error = NatsError::Stranger {
                subject: subject.to_string(),
            };
            Err(to_status(&error.coded(Code::Internal)))
        }
    }
}

impl CommandHandlerCoordinatorService for CommandSender {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.ask(book, deadline)
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        self.ask(request, deadline)
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        self.ask(book, deadline)
    }

    fn record_sync<'a>(
        &'a self,
        request: &'a RecordSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        self.ask(request, deadline)
    }
}
