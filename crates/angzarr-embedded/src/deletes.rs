//! A stream's delete: its events, its snapshot and the dead letters of its
//! events go in one write, and only the mark stays
//! ([`tombstone`](angzarr_ports::tombstone)), which its handlers are handed as
//! any event. The mark's meta says what the delete was asked by.
//!
//! - **The application's own** ([`Kernel::purge`]), at the head it read.
//! - **Anyone's** ([`Kernel::delete_stream`]), as `StreamAdminService` asks for
//!   one: a person, or a handler of another process.
//! - **An event handler's** ([`Run::delete`]): what it answers an event with
//!   goes out after everything else of the answer, once all of that is
//!   answered, for a delete of the stream that the handler is on takes the
//!   event with it (HANDLER-DELETE-002).

use crate::{Timestamp, WireTime};
use angzarr_coordinator_base::Refusal as _;
use angzarr_ports::trace::Untraced;
use angzarr_ports::StoredInstant;
use angzarr_ports::{tombstone, BoxFuture, Purge};
use angzarr_proto::v1::{
    command_cause, event_meta::Causation, AngzarrReason, CommandCause, DeleteStreamRequest,
    Produced, RequestCause,
};
use angzarr_proto_transport_distributed::v1::{
    delete_stream_response::Outcome, DeleteStreamResponse, Deleted, MovedOn, NoSuchStream,
    StreamAdminService,
};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::Deadline;
use coded_diagnostic::{code, Diagnostic};
use prost::Name as _;

use super::*;
use crate::coordinator::unknown_aggregate;
use crate::error::cover_text;
use crate::event_handler::coded;
use crate::payload::type_name;
use crate::watched::within;
use crate::DiagnosticToWire as _;

/// Whether this build can delete.
const ENABLED: bool = cfg!(feature = "purge");

impl Kernel {
    /// **Enabled by the `purge` feature, visible in every build.** Without
    /// the feature, purge is not enabled: the call answers
    /// [`Failure::Kernel`] holding [`StoreError::PurgeNotEnabled`] at once,
    /// reaching neither the store nor a projector, and removes nothing; the
    /// code that removes history is not compiled in. Build with the `purge`
    /// feature to purge; what follows is a purge where it is enabled.
    ///
    /// Purge `stream` of the events after its last tombstone, guarded by
    /// the head the caller read (`expected`, as [`Purge::purge`] takes it):
    /// how many events were removed. The tombstone the purge appended is
    /// an event of the stream as any other, handed to the stream's
    /// readers; it names `request`, the caller's id of it, as what caused it, and as
    /// its correlation. A purge that removed none appended no tombstone; a
    /// refused one (a stale `expected`) changed nothing and is the call's
    /// [`Failure::Kernel`]. A stream of an edition is refused, in every build
    /// ([`Malformed::UnknownEdition`](crate::Malformed::UnknownEdition)).
    pub async fn purge<S: Store + Purge>(
        &self,
        store: &S,
        stream: StreamRef<'_>,
        expected: u64,
        request: &Uuid,
        now: Timestamp,
    ) -> Result<u64, Failure<Infallible>> {
        let cover = stream.to_cover();
        let malformed = |e| Failure::Kernel(KernelError::Malformed(e));
        known_edition(&cover).map_err(malformed)?;
        well_formed(Some(request), |len| Malformed::BadCommandId { len }).map_err(malformed)?;
        let mut port = self.port(store);
        let purged = purged(&mut port, &cover, expected, (request, now)).await;
        purged.map_err(|e| Failure::Kernel(KernelError::Store(e)))
    }

    /// The one stream that `request` names deleted
    /// (`StreamAdminService.DeleteStream`): deleted now or before, moved on
    /// from the sequence that was expected, or never there. Its mark names the
    /// request as its cause, or, for an event handler of another process
    /// (`produced`), the event that led to it, so that its hops are counted on
    /// (HANDLER-SEND-003). That is believed, as on a command: who may say it is the
    /// deployment's to enforce. The mark is recorded at the kernel's time. In a build without the `purge` feature a stream
    /// that holds events keeps them, and a deleted one is so still. An
    /// operator's act, told in one line of the log (`crate::log::ACTS`).
    ///
    /// # Errors
    ///
    /// Nothing is removed: a request that is wrong (INVALID_ARGUMENT, naming
    /// its field), one that names handlers to wait for (UNIMPLEMENTED), an
    /// aggregate that is not this process's, `ANGZARR_REASON_PURGE_NOT_ENABLED`,
    /// and the store's own failure.
    pub async fn delete_stream<S: Store + Purge>(
        &self,
        store: &S,
        request: &DeleteStreamRequest,
    ) -> Result<DeleteStreamResponse, CodedError> {
        let mut act = log::Act::asked(
            &**self.settings().traced_by(),
            log::DELETE_STREAM,
            asked_for(request),
        );
        let answered = self.requested(store, request).instrument(act.step());
        let answered = answered.await;
        match &answered {
            Ok(outcome) => act.one(match outcome {
                Outcome::Deleted(_) => "deleted",
                Outcome::MovedOn(_) => "moved_on",
                Outcome::NoSuchStream(_) => "no_such_stream",
            }),
            Err(refused) => act.failed(&refused.key),
        }
        answered.map(|outcome| DeleteStreamResponse {
            outcome: Some(outcome),
        })
    }

    async fn requested<S: Store + Purge>(
        &self,
        store: &S,
        request: &DeleteStreamRequest,
    ) -> Result<Outcome, CodedError> {
        let (stream, id) = checked(request)?;
        if self.registry().handler(&stream.aggregate).is_none() {
            return Err(coded(&unknown_aggregate(&stream.aggregate)));
        }
        let expected = request.expected_sequence.map(|expected| expected.sequence);
        let correlation = request.correlation_id.as_ref();
        let cause = match &request.produced {
            Some(produced) => sent_by((id, correlation.unwrap_or(id)), produced.clone()),
            None => asked_by(id, correlation),
        };
        let now = self.time().now();
        let mut port = self.port(store);
        let deleted = self.deleted(&mut port, (stream, expected), (cause, now));
        deleted.await.map_err(|error| coded(&error))
    }

    /// `stream` deleted, its mark carrying `cause`'s meta: already, too, if it
    /// is so; not if it has no event, nor if its next one is to be another
    /// than `expected`, where that is given. An event recorded meanwhile goes
    /// with the others: the delete is tried again on the new head, to the race
    /// re-run cap.
    ///
    /// # Errors
    ///
    /// Nothing is removed: the store's failure, and in a build that cannot
    /// delete `ANGZARR_REASON_PURGE_NOT_ENABLED`.
    async fn deleted<S: Store + Purge>(
        &self,
        port: &mut StorePort<'_, S>,
        (stream, expected): (&Cover, Option<u64>),
        (cause, now): (EventMeta, Timestamp),
    ) -> Result<Outcome, KernelError> {
        let mut tries = Tries::default();
        loop {
            let last = last_or_its_place(port, stream).await;
            let (head, last) = last.map_err(KernelError::Store)?;
            let Some(last) = last else {
                return Ok(Outcome::NoSuchStream(NoSuchStream {}));
            };
            // Then the store is asked all the same: it changes nothing, and
            // removes what a reader kept it from removing (`Purge::purge`).
            let already = tombstone::is(&last);
            if !already && expected.is_some_and(|expected| expected != head) {
                let next_sequence = Some(Sequence::at(head));
                return Ok(Outcome::MovedOn(MovedOn { next_sequence }));
            }
            let meta = EventMeta {
                recorded_at: Some(WireTime::of(recorded_after(Some(&last), now))),
                ..cause.clone()
            };
            let refused = match port.purge(stream, head, &meta).await {
                Ok(_) => return Ok(Outcome::Deleted(Deleted::default())),
                Err(refused) => refused,
            };
            match refused.first() {
                StoreError::Conflict { .. } => {
                    self.overtaken(stream, &refused, &mut tries).await?;
                }
                StoreError::PurgeNotEnabled if already => {
                    return Ok(Outcome::Deleted(Deleted::default()));
                }
                StoreError::PurgeNotEnabled => return Err(not_enabled(stream)),
                _ => return Err(KernelError::Store(refused)),
            }
        }
    }

    /// A delete or an end of `stream` was `refused` for an event recorded meanwhile: once
    /// its backoff is waited out it is tried again.
    ///
    /// # Errors
    ///
    /// [`KernelError::RetryCapExhausted`] at the race re-run cap.
    pub(super) async fn overtaken(
        &self,
        stream: &Cover,
        refused: &StoreError,
        tries: &mut Tries,
    ) -> Result<(), KernelError> {
        let again = self.rerun(stream, tries).await;
        let lost = match again.is_ok() {
            true => log::Lost::Rerun,
            false => log::Lost::GivenUp,
        };
        log::contention(&stream.aggregate, refused, lost);
        again.map_err(|given_up| match given_up {
            Failure::Kernel(error) => error,
            Failure::Rejected(rejected) => undeclared(rejected.refusal_object()),
        })
    }
}

/// [`Kernel::purge`], of a stream of no edition.
async fn purged<S: Store + Purge>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
    expected: u64,
    (request, now): (&Uuid, Timestamp),
) -> Result<u64, StoreError> {
    if !ENABLED {
        return Err(StoreError::PurgeNotEnabled);
    }
    let (head, last) = last_or_its_place(port, stream).await?;
    if head != expected {
        let stream = StreamRef::try_from(stream)?;
        return Err(StoreError::conflict(stream, expected, head));
    }
    let meta = EventMeta {
        recorded_at: Some(WireTime::of(recorded_after(last.as_ref(), now))),
        ..asked_by(request, None)
    };
    port.purge(stream, expected, &meta).await
}

/// Why a delete is not to be done as it is asked for: a caller's fault, or a
/// handler's bug.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum Undeletable {
    /// A field of the request, or of the output that holds it, is at fault.
    Malformed { field: &'static str },
    /// It names handlers whose answers are to be waited for.
    WaitsUnwritten,
    /// Its stream's aggregate is another process's, and nothing was given that
    /// deletes there ([`Remote::deletes`](crate::Remote::deletes)).
    NotGiven { aggregate: String },
}

impl std::fmt::Display for Undeletable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Undeletable {
    fn code(&self) -> &str {
        match self {
            Undeletable::Malformed { .. } => code!("malformed-delete"),
            Undeletable::WaitsUnwritten => code!("delete-waits-unwritten"),
            Undeletable::NotGiven { .. } => code!("deletes-elsewhere-not-given"),
        }
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        match self {
            Undeletable::Malformed { field } => vec![("field", (*field).into())],
            Undeletable::WaitsUnwritten => Vec::new(),
            Undeletable::NotGiven { aggregate } => vec![("aggregate", aggregate.as_str().into())],
        }
    }
}

/// Whether `cover` names an aggregate and a root that is one.
pub(crate) fn is_named(cover: &Cover) -> bool {
    !cover.aggregate.is_empty() && cover.root.as_ref().is_some_and(Uuid::is_well_formed)
}

/// The stream that `request` names, and its own id, once all of it is well
/// formed.
fn checked(request: &DeleteStreamRequest) -> Result<(&Cover, &Uuid), CodedError> {
    let malformed = |field| {
        let malformed = Undeletable::Malformed { field };
        CodedError::from_diagnostic(Code::InvalidArgument, &malformed.to_wire())
    };
    let asked = (
        request.stream.as_ref(),
        request.request_id.as_ref(),
        request.correlation_id.as_ref(),
    );
    let named = named_in(asked, malformed)?;
    let from_nobody = |produced| crate::check::cause_named(produced).is_err();
    if request.produced.as_ref().is_some_and(from_nobody) {
        return Err(malformed("produced"));
    }
    match request.handlers.is_empty() {
        true => Ok(named),
        false => Err(CodedError::from_diagnostic(
            Code::Unimplemented,
            &Undeletable::WaitsUnwritten.to_wire(),
        )),
    }
}

/// The stream that an operator's request names, and the request's own id, once
/// both and its correlation, if it has one, are well formed; else what
/// `malformed` makes of the field at fault.
pub(super) fn named_in<'r>(
    (stream, id, correlation): (Option<&'r Cover>, Option<&'r Uuid>, Option<&Uuid>),
    malformed: impl Fn(&'static str) -> CodedError,
) -> Result<(&'r Cover, &'r Uuid), CodedError> {
    let stream = stream.filter(|stream| is_named(stream));
    let stream = stream.ok_or_else(|| malformed("stream"))?;
    known_edition(stream).map_err(|unknown| coded(&KernelError::Malformed(unknown)))?;
    let id = id.filter(|id| id.is_well_formed());
    let id = id.ok_or_else(|| malformed("request_id"))?;
    match correlation.is_none_or(Uuid::is_well_formed) {
        true => Ok((stream, id)),
        false => Err(malformed("correlation_id")),
    }
}

/// The delete that `request` asks for, refused before a kernel was asked,
/// `cause` the store's that could not be opened: logged as every act is.
pub fn delete_unopened(request: &DeleteStreamRequest, cause: StoreError) -> CodedError {
    let refused = cause.coded();
    log::Act::asked(&Untraced, log::DELETE_STREAM, asked_for(request)).failed(&refused.key);
    refused
}

/// `request` as the log says it: the stream it names.
fn asked_for(request: &DeleteStreamRequest) -> String {
    request.stream.as_ref().map_or_else(String::new, cover_text)
}

/// The meta of a delete or an end that the request `id` asked for, in `correlation`, or
/// in one of its own.
pub(super) fn asked_by(id: &Uuid, correlation: Option<&Uuid>) -> EventMeta {
    EventMeta {
        causation: Some(Causation::Request(RequestCause {
            request_id: Some(id.clone()),
        })),
        correlation_id: Some(correlation.unwrap_or(id).clone()),
        ..EventMeta::default()
    }
}

/// `ANGZARR_REASON_PURGE_NOT_ENABLED`, for `stream`.
fn not_enabled(stream: &Cover) -> KernelError {
    use angzarr_proto::v1::reason_args::STREAM;
    let stream = (STREAM.to_string(), cover_text(stream));
    KernelError::Router(route::spec_coded(AngzarrReason::PurgeNotEnabled, [stream]))
}

/// `stream`'s head, and its last event.
pub(super) async fn last_of<S: Store>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
) -> Result<(u64, Option<EventPage>), StoreError> {
    let Some(at) = port.head(stream).await?.checked_sub(1) else {
        return Ok((0, None));
    };
    let mut read = port.read_from(stream, at).await?;
    Ok((read.next_sequence, read.pages.pop()))
}

/// [`last_of`], for who asks whether `stream` is deleted: a last event that does not
/// decode is no mark, and has its place alone. Damage must keep no person's data here.
async fn last_or_its_place<S: Store>(
    port: &mut StorePort<'_, S>,
    stream: &Cover,
) -> Result<(u64, Option<EventPage>), StoreError> {
    match last_of(port, stream).await {
        Err(StoreError::Unreadable { sequence, .. }) => {
            let place = EventPage {
                sequence: Some(Sequence::at(sequence)),
                ..EventPage::default()
            };
            Ok((sequence + 1, Some(place)))
        }
        read => read,
    }
}

/// Whether `stream` is deleted.
pub(super) async fn is_gone<S: Store>(
    port: &mut StorePort<'_, S>,
    stream: Option<&Cover>,
) -> Result<bool, StoreError> {
    match stream {
        Some(stream) => Ok(last_or_its_place(port, stream)
            .await?
            .1
            .is_some_and(|last| tombstone::is(&last))),
        None => Ok(false),
    }
}

/// When what follows `last` is recorded: now, and never before it.
pub(super) fn recorded_after(last: Option<&EventPage>, now: Timestamp) -> Timestamp {
    let meta = last.and_then(|last| last.meta.as_ref());
    let floor = meta.and_then(|meta| Some(meta.recorded_at.as_ref()?.nearest()));
    floor.map_or(now, |floor| floor.max(now))
}

/// Whether `message`, a handler's, is a delete.
pub(super) fn is_delete(message: &Checked) -> bool {
    type_name(&message.payload().type_url) == DeleteStreamRequest::full_name()
}

impl Run<'_> {
    /// `deletes`, those of `turn`'s answers, once everything else of them is
    /// answered: the stream that the event is on last, and not while another
    /// is not deleted. A build that cannot delete sends none, and logs each: the
    /// handler asked for what this build is not to do, which is no failure of
    /// its event. None is sent either if the event was deleted meanwhile: what a
    /// delete removes nothing brings back, and the handler goes on from the
    /// delete that overtook it. The store is asked for that only where there is a
    /// delete to send, or a message found the stream over.
    ///
    /// # Errors
    ///
    /// What came of those that failed, together ([`Ended::and`]).
    pub(super) async fn delete<S: Store + Purge>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        deletes: Vec<Checked>,
    ) -> Result<Reacted, Ended> {
        let own = |delete: &Identified| Some(delete.cover()) == turn.event.cover.as_ref();
        let deletes = deletes.into_iter().map(|one| one.identify());
        let (last, first): (Vec<_>, Vec<_>) = deletes.partition(own);
        let none = first.is_empty() && last.is_empty();
        if (self.over || (ENABLED && !none)) && self.event_gone(port, turn).await? {
            return Ok(Reacted::Deleted);
        }
        if !ENABLED {
            let deletes = first.iter().chain(&last);
            deletes.for_each(log::delete_not_sent);
            return Ok(Reacted::Sent);
        }
        for deletes in [first, last] {
            let mut failed = None;
            for delete in &deletes {
                if let Err(met) = self.delete_sent(port, turn, delete).await {
                    failed = Some(Ended::with(failed, met));
                }
            }
            failed.map_or(Ok(()), Err)?;
        }
        Ok(Reacted::Sent)
    }

    /// Whether the event of `turn` was deleted since it was handed on, its
    /// stream's delete standing after it: asked a few times of a store that
    /// cannot say. A delete is not deleted by another.
    async fn event_gone<S: Store>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
    ) -> Result<bool, Ended> {
        let event = turn.event.pages.last().filter(|one| !tombstone::is(one));
        let (Some(stream), Some(_)) = (&turn.event.cover, event) else {
            return Ok(false);
        };
        let mut tries = turn.tries.sending(None);
        loop {
            match last_or_its_place(port, stream).await {
                Ok((_, last)) => return Ok(last.as_ref().is_some_and(tombstone::is)),
                Err(error) => tries.again(KernelError::Store(error)).await?,
            }
        }
    }

    /// `delete`, tried a few times under its one id: done once its stream is
    /// deleted, and if there is none. An accepted cost: no mark is left where
    /// there was no stream, so the event handed again deletes one that was made
    /// since.
    async fn delete_sent<S: Store + Purge>(
        &self,
        port: &mut StorePort<'_, S>,
        turn: Turn<'_>,
        delete: &Identified,
    ) -> Result<(), Ended> {
        let mut tries = turn.tries.sending(Some(delete.command_id()));
        loop {
            match self.delete_once(port, delete).await {
                Ok(()) => return Ok(()),
                Err(error) => tries.again(error).await?,
            }
        }
    }

    /// `delete` made here, or by the coordinator that has its stream. Here its
    /// mark names the event that it answers as its cause.
    async fn delete_once<S: Store + Purge>(
        &self,
        port: &mut StorePort<'_, S>,
        delete: &Identified,
    ) -> Result<(), KernelError> {
        let stream = delete.cover();
        let outcome = match self.kernel.registry().elsewhere(&stream.aggregate) {
            Some(remote) => {
                let admin = (remote.admin.as_deref()).ok_or_else(|| not_given(stream))?;
                let limit = self.kernel.limit_elsewhere(remote);
                deleted_elsewhere(admin, delete, limit).await?
            }
            None => {
                let cause = (caused_by(delete), self.now);
                (self.kernel.deleted(port, (stream, None), cause)).await?
            }
        };
        match outcome {
            Outcome::Deleted(_) | Outcome::NoSuchStream(_) => Ok(()),
            // It was asked with no expectation to have moved on from.
            Outcome::MovedOn(_) => Err(not_answered(stream)),
        }
    }
}

/// The meta of `delete`, a handler's: the event it answers is its cause.
fn caused_by(delete: &Identified) -> EventMeta {
    let ids = (delete.command_id(), delete.correlation_id());
    sent_by(ids, delete.produced().cloned().unwrap_or_default())
}

/// The meta of a delete that an event handler sent, its id and its correlation `ids`,
/// here or in another process: as that of a command that it sends.
fn sent_by((id, correlation): (&Uuid, &Uuid), produced: Produced) -> EventMeta {
    EventMeta {
        causation: Some(Causation::Command(CommandCause {
            command_id: Some(id.clone()),
            provenance: Some(command_cause::Provenance::Produced(produced)),
        })),
        correlation_id: Some(correlation.clone()),
        ..EventMeta::default()
    }
}

/// `delete` handed to the coordinator that has its stream, as anyone asks for
/// one: its id the request's, and with what led to it. It is given up where `limit`, if any, ends first.
async fn deleted_elsewhere(
    elsewhere: &dyn StreamAdminService,
    delete: &Identified,
    limit: Option<BoxFuture<'_, ()>>,
) -> Result<Outcome, KernelError> {
    let request = DeleteStreamRequest {
        stream: Some(delete.cover().clone()),
        request_id: Some(delete.command_id().clone()),
        correlation_id: Some(delete.correlation_id().clone()),
        produced: delete.produced().cloned(),
        ..DeleteStreamRequest::default()
    };
    let asked = elsewhere.delete_stream(&request, Deadline::NONE);
    let answered = within(limit, delete.cover(), asked).await;
    let answered = answered.map_err(|error| unrouted(delete, error))?;
    answered.outcome.ok_or_else(|| not_answered(delete.cover()))
}

/// `error`, the coordinator's elsewhere, for `delete`.
fn unrouted(delete: &Identified, error: CodedError) -> KernelError {
    match router_failure(delete, error) {
        Failure::Kernel(error) => error,
        Failure::Rejected(rejected) => undeclared(rejected.refusal_object()),
    }
}

/// `stream` is another process's, and the application did not say what deletes
/// there: no other try finds out.
fn not_given(stream: &Cover) -> KernelError {
    let aggregate = stream.aggregate.clone();
    let undeletable = Undeletable::NotGiven { aggregate }.to_wire();
    KernelError::Router(CodedError::from_diagnostic(Code::Internal, &undeletable))
}

/// The coordinator of `stream` answered neither that it is deleted nor that
/// there is none, so nothing says that it is: as one that was not reached.
fn not_answered(stream: &Cover) -> KernelError {
    KernelError::HandlerUnavailable {
        stream: Box::new(stream.clone()),
        cause: "no-outcome".to_string(),
        ext_err_txt: None,
    }
}

#[cfg(test)]
#[path = "deletes.test.rs"]
mod tests;
