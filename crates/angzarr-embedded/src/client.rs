//! What a generated client of an aggregate is made of (angzarr-codegen's
//! `<Aggregate>Client`): whom it calls ([`Client`]), one call of it ([`Call`])
//! and what the call came to ([`Accepted`], in an [`Answer`] where the command
//! declares refusals). Only what differs between messages is generated: a
//! function for each, a step for each field, and the types.
//!
//! It calls whatever its application gives it: the coordinator of another
//! program, by tonic's client, or that of its own. It opens no connection, reads
//! no setting and never sends again by itself.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{
    CommandBook, Cover, DeliveryOutcome, EventBook, FactOrigin, HandlerResult, ReferenceBook, Uuid,
};
use angzarr_proto::{Any, CodedError, Deadline};
use angzarr_proto_transport_distributed::v1::{
    self as distributed, command_result, command_sync_result, AcceptedSync,
    CommandHandlerCoordinatorService, HandleSyncRequest, RecordSyncRequest,
};
use coded_diagnostic::Report;

use super::answer::{undeclared, Answer};
use super::book::{CommandBookExt as _, ReferenceBookExt as _};
use super::check::Malformed;
use super::error::{KernelError, PayloadError};
use super::markup::{decode_message, pack_message, DomainMessage, Unrefusable};
use super::outputs::{AggregateRoot, Rooted};
use super::payload::Payload;
use super::wire::WireError;
use super::DiagnosticToWire as _;

/// Whom a generated client calls.
#[derive(Clone)]
pub struct Client {
    calls: Arc<dyn CommandHandlerCoordinatorService>,
}

impl Client {
    /// The client of the aggregates that `calls` takes the messages of.
    pub fn new(calls: impl CommandHandlerCoordinatorService + 'static) -> Client {
        Client {
            calls: Arc::new(calls),
        }
    }

    /// A call of it, which nothing has been said about.
    pub fn call(&self) -> Call {
        Call {
            calls: Arc::clone(&self.calls),
            stream: Cover::default(),
            expected_sequence: None,
            correlation_id: None,
            handlers: Vec::new(),
        }
    }
}

/// One call: its stream, and what its caller said besides the message's fields.
#[must_use = "a call does nothing until it is sent"]
pub struct Call {
    calls: Arc<dyn CommandHandlerCoordinatorService>,
    stream: Cover,
    expected_sequence: Option<u64>,
    correlation_id: Option<Uuid>,
    handlers: Vec<String>,
}

impl Call {
    /// This call, to the stream at `root`.
    pub fn to<R: AggregateRoot>(self, root: R) -> Call {
        self.at(R::AGGREGATE, root.uuid().clone())
    }

    /// This call, to the stream that `message` names; an empty field names none,
    /// `ANGZARR_REASON_ROOT_FIELD_EMPTY`.
    pub fn naming<M: Rooted>(self, message: &M) -> Result<Call, KernelError> {
        let root = message.root().map_err(|e| KernelError::Router(e.coded()))?;
        Ok(self.at(M::AGGREGATE, root))
    }

    fn at(self, aggregate: &str, root: Uuid) -> Call {
        let stream = Cover {
            aggregate: aggregate.to_string(),
            root: Some(root),
            edition: None,
        };
        Call { stream, ..self }
    }

    /// This call, of a command decided on the stream at `head`.
    pub fn expected_sequence(self, head: u64) -> Call {
        let expected_sequence = Some(head);
        Call {
            expected_sequence,
            ..self
        }
    }

    /// This call, correlated by `id`.
    pub fn correlation_id(self, id: impl Into<Uuid>) -> Call {
        let correlation_id = Some(id.into());
        Call {
            correlation_id,
            ..self
        }
    }

    /// This call, answered once each of `handlers` has handled its events.
    pub fn wait_for(self, handlers: impl IntoIterator<Item = impl Into<String>>) -> Call {
        let handlers = handlers.into_iter().map(Into::into).collect();
        Call { handlers, ..self }
    }

    /// The command `message` sent under `id`, answered within `limit`: accepted,
    /// its events of type `E`, or refused with one of `R`. A refusal of no type
    /// that it declares is `ANGZARR_REASON_UNDECLARED_REFUSAL`, naming it.
    pub async fn command<M, E, R>(
        self,
        message: M,
        id: Uuid,
        limit: Duration,
    ) -> Result<Answer<Accepted<E>, R>, KernelError>
    where
        M: DomainMessage,
        R: Refusals,
    {
        let mut book = CommandBook::command(self.stream, pack_message(message)).with_id(id);
        if let Some(head) = self.expected_sequence {
            book = book.at(head);
        }
        if let Some(page) = &mut book.page {
            page.correlation_id = self.correlation_id;
        }
        let deadline = Deadline::within(limit);
        let answer = if self.handlers.is_empty() {
            let answered = self.calls.handle(&book, deadline).await;
            answered.map_err(KernelError::Router)?.answer.map(waited)
        } else {
            let request = HandleSyncRequest {
                command: Some(book),
                handlers: self.handlers,
            };
            let answered = self.calls.handle_sync(&request, deadline).await;
            answered.map_err(KernelError::Router)?.answer
        };
        match answer {
            Some(command_sync_result::Answer::Refused(refusal)) => {
                refused(&refusal).map(Answer::Refused)
            }
            Some(command_sync_result::Answer::Accepted(accepted)) => {
                Ok(Answer::Accepted(Accepted::of(accepted)))
            }
            // An answer with neither arm is accepted with nothing.
            None => Ok(Answer::Accepted(Accepted::of(AcceptedSync::default()))),
        }
    }

    /// [`Call::command`], of a command that declares no refusal.
    pub async fn unrefusable<M, E>(
        self,
        message: M,
        id: Uuid,
        limit: Duration,
    ) -> Result<Accepted<E>, KernelError>
    where
        M: DomainMessage,
    {
        match self
            .command::<M, E, Unrefusable>(message, id, limit)
            .await?
        {
            Answer::Accepted(accepted) => Ok(accepted),
            Answer::Refused(never) => match never {},
        }
    }

    /// The fact `message` sent as the one that its sender knows as `id`, answered
    /// within `limit`; `None` for one that is known by the parts its type marks. An
    /// empty `id` is no name: it is refused, and nothing is sent.
    pub async fn fact<M, E>(
        self,
        message: M,
        id: Option<&str>,
        limit: Duration,
    ) -> Result<Accepted<E>, KernelError>
    where
        M: DomainMessage,
    {
        if id == Some("") {
            return Err(unsent(&Malformed::EmptyExternalId.to_wire()));
        }
        let origin = FactOrigin {
            external_id: id.unwrap_or_default().to_string(),
            ..FactOrigin::default()
        };
        let mut book = ReferenceBook::fact(self.stream, pack_message(message), origin);
        if let Some(page) = &mut book.page {
            page.correlation_id = self.correlation_id;
        }
        let deadline = Deadline::within(limit);
        let accepted = if self.handlers.is_empty() {
            self.calls.record(&book, deadline).await.map(unwaited)
        } else {
            let request = RecordSyncRequest {
                fact: Some(book),
                handlers: self.handlers,
            };
            self.calls.record_sync(&request, deadline).await
        };
        accepted.map(Accepted::of).map_err(KernelError::Router)
    }
}

/// `answer`, of a call that named no handler.
fn waited(answer: command_result::Answer) -> command_sync_result::Answer {
    match answer {
        command_result::Answer::Accepted(accepted) => {
            command_sync_result::Answer::Accepted(unwaited(accepted))
        }
        command_result::Answer::Refused(refusal) => command_sync_result::Answer::Refused(refusal),
    }
}

/// `accepted`, of a call that named no handler.
fn unwaited(accepted: distributed::Accepted) -> AcceptedSync {
    AcceptedSync {
        events: accepted.events,
        delivery: accepted.delivery,
        results: Vec::new(),
    }
}

/// `refusal` as one of those that the command declares.
fn refused<R: Refusals>(refusal: &Any) -> Result<R, KernelError> {
    match R::read(refusal) {
        Ok(Some(refused)) => Ok(refused),
        Ok(None) => Err(undeclared(refusal)),
        Err(error) => Err(KernelError::Router(CodedError::from_diagnostic(
            Code::Internal,
            &error.to_wire(),
        ))),
    }
}

/// `value`, of the field `field` that `message` must have: an error naming it
/// where its caller gave none.
pub fn required<T>(
    message: &'static str,
    field: &'static str,
    value: Option<T>,
) -> Result<T, KernelError> {
    value.ok_or_else(|| unsent(&WireError::Missing { message, field }.to_wire()))
}

/// `why` a call was not sent, its caller's mistake, as the coordinator says what
/// it refuses.
fn unsent(why: &angzarr_proto::v1::Diagnostic) -> KernelError {
    KernelError::Router(CodedError::from_diagnostic(Code::InvalidArgument, why))
}

/// What a command may be refused with: one type, or the generated choice of
/// several.
pub trait Refusals: Sized {
    /// `refusal` as one of them; none for one of another type.
    fn read(refusal: &Any) -> Result<Option<Self>, PayloadError>;
}

impl<T: DomainMessage> Refusals for T {
    fn read(refusal: &Any) -> Result<Option<T>, PayloadError> {
        Ok(decode_message(refusal)?.map(Arc::unwrap_or_clone))
    }
}

impl Refusals for Unrefusable {
    fn read(_: &Any) -> Result<Option<Unrefusable>, PayloadError> {
        Ok(None)
    }
}

/// What a command that was accepted, or a fact, came to: its events, of the
/// aggregate's type `E`, and what the handlers that its caller waited for did.
pub struct Accepted<E> {
    book: EventBook,
    delivery: DeliveryOutcome,
    results: Vec<HandlerResult>,
    events: PhantomData<fn() -> E>,
}

impl<E> std::fmt::Debug for Accepted<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Accepted")
            .field("book", &self.book)
            .field("delivery", &self.delivery)
            .field("results", &self.results)
            .finish()
    }
}

impl<E> Accepted<E> {
    fn of(accepted: AcceptedSync) -> Accepted<E> {
        Accepted {
            delivery: accepted.delivery(),
            book: accepted.events.unwrap_or_default(),
            results: accepted.results,
            events: PhantomData,
        }
    }

    /// Whether this call did it (APPLIED), or an earlier one under the same id
    /// (DUPLICATE), whose events these are.
    pub fn delivery(&self) -> DeliveryOutcome {
        self.delivery
    }

    /// What each handler did that the caller waited for, or its error, in the
    /// order named.
    pub fn results(&self) -> &[HandlerResult] {
        &self.results
    }
}

impl<E: Payload> Accepted<E> {
    /// The events that were recorded, in order. One of a type that this program
    /// does not know is an error naming it; what was recorded stands.
    pub fn events(&self) -> Result<Vec<E>, KernelError> {
        let pages = self.book.pages.iter();
        pages
            .filter_map(|page| Some((page, angzarr_router::stream_event(page)?)))
            .map(|(page, event)| {
                E::from_any(event).map_err(|error| KernelError::Unreadable {
                    stream: Box::new(self.book.cover.clone().unwrap_or_default()),
                    sequence: page.plain_sequence(),
                    reason: Report::of(&error),
                })
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "client.test.rs"]
mod tests;
