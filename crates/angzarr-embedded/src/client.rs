//! What a generated client of an aggregate is made of (angzarr-codegen's
//! `<Aggregate>Client`): whom it calls ([`Client`]), one call of it ([`Call`]),
//! what is said about its sending ([`SendOptions`]) and what it came to
//! ([`Accepted`], in an [`Answer`] where the command declares refusals). Only what differs between messages is generated: a
//! function for each, a step for each field, and the types.
//!
//! It calls whatever its application gives it: the coordinator of another
//! program, by tonic's client, or that of its own. It opens no connection, reads
//! no setting and never sends again by itself.

use angzarr_ports::TimeLimit;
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
use super::markup::{decode_message, marked_fact_id, pack_message, DomainMessage, Unrefusable};
use super::outputs::{AggregateRoot, Rooted};
use super::payload::Payload;
use super::wire::WireError;
use super::DiagnosticToWire as _;

/// How long a call may take that nobody said otherwise of.
const WITHIN: Duration = Duration::from_secs(30);

/// Whom a generated client calls, and how long each call may take.
#[derive(Clone)]
pub struct Client {
    calls: Arc<dyn CommandHandlerCoordinatorService>,
    limit: TimeLimit,
}

/// The client of whatever takes the calls: tonic's client, or an application.
impl<C: CommandHandlerCoordinatorService + 'static> From<C> for Client {
    fn from(calls: C) -> Client {
        Client::new(calls)
    }
}

impl Client {
    /// The client of the aggregates that `calls` takes the messages of.
    pub fn new(calls: impl CommandHandlerCoordinatorService + 'static) -> Client {
        Client {
            calls: Arc::new(calls),
            limit: WITHIN.into(),
        }
    }

    /// The same client, each of its calls given up after `limit` where the call says
    /// nothing else ([`SendOptions::within`]): 30 seconds until given.
    pub fn within(self, limit: impl Into<TimeLimit>) -> Client {
        let limit = limit.into();
        Client { limit, ..self }
    }

    /// A call of it, to no stream yet.
    pub fn call(&self) -> Call {
        Call {
            calls: Arc::clone(&self.calls),
            stream: Cover::default(),
            limit: self.limit,
        }
    }
}

/// What a caller says about the sending of one message, beside what the message
/// says: the id that it is sent under, and, each only if it is wanted, how long its
/// answer may take, what it belongs to, the handlers to wait for and the sequence that a
/// command expects. A command's id is a [`Uuid`]; a fact's is its
/// sender's name for it, or `None` for one that is known by the parts its type
/// marks.
#[derive(Clone, Debug)]
#[must_use = "options do nothing until something is sent with them"]
pub struct SendOptions<I> {
    id: I,
    limit: Option<TimeLimit>,
    expected_sequence: Option<u64>,
    correlation_id: Option<Uuid>,
    handlers: Vec<String>,
}

impl<I> SendOptions<I> {
    /// Sent under `id`.
    pub fn new(id: I) -> SendOptions<I> {
        SendOptions {
            id,
            limit: None,
            expected_sequence: None,
            correlation_id: None,
            handlers: Vec::new(),
        }
    }

    /// It is given up, a failure that says so, if its answer has not come within
    /// `limit`, jiff's duration or Rust's own: the client's until given
    /// ([`Client::within`]). Sending again under the same id is safe.
    pub fn within(self, limit: impl Into<TimeLimit>) -> SendOptions<I> {
        let limit = Some(limit.into());
        SendOptions { limit, ..self }
    }

    /// The message belongs to what `id` names.
    pub fn correlation_id(self, id: impl Into<Uuid>) -> SendOptions<I> {
        let correlation_id = Some(id.into());
        SendOptions {
            correlation_id,
            ..self
        }
    }

    /// It is answered once each of `handlers`, by name and of any kind, has handled
    /// its events. Said again, it replaces the handlers named before.
    ///
    /// This is strongly advised against for routine use, though it is sometimes
    /// warranted: it gives up much of what the framework is for, slows the caller
    /// and raises the load. What it costs is under *A caller who waits*, in the
    /// bus's design (`docs/intent/bus/bus-design.md`).
    pub fn wait_for(self, handlers: impl IntoIterator<Item = impl Into<String>>) -> SendOptions<I> {
        let handlers = handlers.into_iter().map(Into::into).collect();
        SendOptions { handlers, ..self }
    }
}

impl<I: Into<Uuid>> SendOptions<I> {
    /// The command was decided on its stream at `head`: on one that has moved past
    /// it, it is answered as it declares. A fact has happened, whatever its stream
    /// is at.
    pub fn expected_sequence(self, head: u64) -> SendOptions<I> {
        let expected_sequence = Some(head);
        SendOptions {
            expected_sequence,
            ..self
        }
    }
}

/// One call: whom, and to which stream.
#[must_use = "a call does nothing until it is sent"]
pub struct Call {
    calls: Arc<dyn CommandHandlerCoordinatorService>,
    stream: Cover,
    limit: TimeLimit,
}

impl Call {
    /// This call, to the stream at `root`.
    pub fn to<R: AggregateRoot>(self, root: R) -> Call {
        let stream = root.stream();
        Call { stream, ..self }
    }

    /// This call, to the stream that `message` names; an empty field names none,
    /// `ANGZARR_REASON_ROOT_FIELD_EMPTY`.
    pub fn naming<M: Rooted>(self, message: &M) -> Result<Call, KernelError> {
        let stream = stream_named_by(message)?;
        Ok(Call { stream, ..self })
    }

    /// The command `message` sent with `options`: accepted, its events of type
    /// `E`, or refused with one of `R`. A refusal of no type that it declares is
    /// `ANGZARR_REASON_UNDECLARED_REFUSAL`, naming it.
    pub async fn command<M, E, R>(
        self,
        message: M,
        options: SendOptions<impl Into<Uuid>>,
    ) -> Result<Answer<Accepted<E>, R>, KernelError>
    where
        M: DomainMessage,
        R: Refusals,
    {
        let mut book = CommandBook::command(self.stream.clone(), pack_message(message));
        book = book.with_id(options.id.into());
        if let Some(head) = options.expected_sequence {
            book = book.at(head);
        }
        if let Some(page) = &mut book.page {
            page.correlation_id = options.correlation_id;
        }
        let deadline = Deadline::within(options.limit.unwrap_or(self.limit));
        let answer = if options.handlers.is_empty() {
            let answered = self.calls.handle(&book, deadline).await;
            answered.map_err(KernelError::Router)?.answer.map(waited)
        } else {
            let request = HandleSyncRequest {
                command: Some(book),
                handlers: options.handlers,
            };
            let answered = self.calls.handle_sync(&request, deadline).await;
            answered.map_err(KernelError::Router)?.answer
        };
        match answer {
            Some(command_sync_result::Answer::Refused(refusal)) => {
                refused(&refusal).map(Answer::Refused)
            }
            Some(command_sync_result::Answer::Accepted(accepted)) => {
                Ok(Answer::Accepted(Accepted::of(self.stream, accepted)))
            }
            // An answer with neither arm is accepted with nothing.
            None => {
                let nothing = AcceptedSync {
                    events: Some(EventBook::default()),
                    ..AcceptedSync::default()
                };
                Ok(Answer::Accepted(Accepted::of(self.stream, nothing)))
            }
        }
    }

    /// [`Call::command`], of a command that declares no refusal.
    pub async fn unrefusable<M, E>(
        self,
        message: M,
        options: SendOptions<impl Into<Uuid>>,
    ) -> Result<Accepted<E>, KernelError>
    where
        M: DomainMessage,
    {
        match self.command::<M, E, Unrefusable>(message, options).await? {
            Answer::Accepted(accepted) => Ok(accepted),
            Answer::Refused(never) => match never {},
        }
    }

    /// The fact `message` sent with `options`. An empty id is no name: it is
    /// refused, and nothing is sent.
    pub async fn fact<M, E>(
        self,
        message: M,
        options: SendOptions<impl Into<Option<&str>>>,
    ) -> Result<Accepted<E>, KernelError>
    where
        M: DomainMessage,
    {
        let mut book = fact_book(&self.stream, message, options.id.into())?;
        if let Some(page) = &mut book.page {
            page.correlation_id = options.correlation_id;
        }
        let deadline = Deadline::within(options.limit.unwrap_or(self.limit));
        let accepted = if options.handlers.is_empty() {
            self.calls.record(&book, deadline).await.map(unwaited)
        } else {
            let request = RecordSyncRequest {
                fact: Some(book),
                handlers: options.handlers,
            };
            self.calls.record_sync(&request, deadline).await
        };
        accepted
            .map(|accepted| Accepted::of(self.stream, accepted))
            .map_err(KernelError::Router)
    }
}

/// The stream that the `(root)` field of `message` names.
pub(crate) fn stream_named_by<M: Rooted>(message: &M) -> Result<Cover, KernelError> {
    let root = message.root().map_err(|e| KernelError::Router(e.coded()))?;
    Ok(Cover {
        aggregate: M::AGGREGATE.to_string(),
        root: Some(root),
        edition: None,
    })
}

/// The fact `message` for `stream`, known by `id`, its sender's name for it, or without
/// one by the parts of it that its type marks; by nothing where they are all empty,
/// which its coordinator refuses. An empty id is no name: it is refused.
pub(crate) fn fact_book<M: DomainMessage>(
    stream: &Cover,
    message: M,
    id: Option<&str>,
) -> Result<ReferenceBook, KernelError> {
    if id == Some("") {
        return Err(unsent(&Malformed::EmptyExternalId.to_wire()));
    }
    let origin = FactOrigin {
        external_id: id.unwrap_or_default().to_string(),
        ..FactOrigin::default()
    };
    let marked = match id {
        None => marked_fact_id(stream, &message),
        Some(_) => None,
    };
    let mut book = ReferenceBook::fact(stream.clone(), pack_message(message), origin);
    if let Some(page) = &mut book.page {
        page.fact_id = marked;
    }
    Ok(book)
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

/// A generated call of a fact, before it is sent, by `T`: a [`Call`] of its aggregate's
/// coordinator, or an ingester's [`HandIn`](super::ingest::HandIn).
pub trait FactCall<T>: Sized {
    /// The fact.
    type Fact: DomainMessage;

    /// The call sent by `by`, no field given yet.
    fn sent_by(by: T) -> Self;

    /// What sends it, and the fact made of its fields: an error naming the first that it
    /// must have and that nobody gave.
    fn made(self) -> Result<(T, Self::Fact), KernelError>;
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
pub(crate) fn unsent(why: &angzarr_proto::v1::Diagnostic) -> KernelError {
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
    stream: Cover,
    /// None where the answer came without them.
    book: Option<EventBook>,
    delivery: DeliveryOutcome,
    results: Vec<HandlerResult>,
    events: PhantomData<fn() -> E>,
}

impl<E> std::fmt::Debug for Accepted<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Accepted")
            .field("stream", &self.stream)
            .field("book", &self.book)
            .field("delivery", &self.delivery)
            .field("results", &self.results)
            .finish()
    }
}

impl<E> Accepted<E> {
    /// What `accepted` answers of a call on `stream`.
    fn of(stream: Cover, accepted: AcceptedSync) -> Accepted<E> {
        Accepted {
            stream,
            delivery: accepted.delivery(),
            book: accepted.events,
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
    /// The events that were recorded, in order; none if nothing was. An error where
    /// the answer came without them ([`KernelError::EventsNotSentBack`]), and for one
    /// of a type that this program does not know, naming it. What was recorded
    /// stands.
    pub fn events(&self) -> Result<Vec<E>, KernelError> {
        let stream = || Box::new(self.stream.clone());
        let book = (self.book.as_ref())
            .ok_or_else(|| KernelError::EventsNotSentBack { stream: stream() })?;
        let pages = book.pages.iter();
        pages
            .filter_map(|page| Some((page, angzarr_router::stream_event(page)?)))
            .map(|(page, event)| {
                E::from_any(event).map_err(|error| KernelError::Unreadable {
                    stream: stream(),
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
