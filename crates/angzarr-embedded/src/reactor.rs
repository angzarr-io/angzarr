//! Reactors (decision 14.173; angzarr-project's `docs/design/reactors.md`):
//! the event handler that may do I/O. Woken by committed events, delivered
//! at least once, it runs an effect outside angzarr and feeds back only
//! commands and facts.
//!
//! A reactor is run on a policy's step, unchanged
//! ([`Registry::reactor`](super::Registry::reactor)): the one delivery path
//! of an event handler, its position, park marks, failure setting, retry
//! policy and transient outbox (`Kernel::react_served`), its outputs
//! checked, addressed and stamped as a policy's and written to the outbox
//! with the position past the trigger in one write. Nothing is written
//! before the effect. The step is handed one stored event at a time (every
//! part of a split one), so a verdict and an effect are each one
//! trigger's; what is below holds for a book of several. What differs is [`Reacting`], what the step calls in place of
//! a policy's React and HandleRefusal:
//!
//! - **The verdict step.** Before every effect, the trigger's or the
//!   refusal's, ONE step takes a verdict, handed the trigger or the
//!   refusal and its keys exactly as the effect would be: one value per
//!   event, any SKIPs before any DELIVERs. The effect is run on the events
//!   it DELIVERs; the outputs the verdict carries for those it SKIPs are
//!   sent beside the effect's, under their usual reaction ids. A verdict
//!   that fails is the step's failure, retried and then handled under the
//!   failure setting, as an effect's is; one a book may not have
//!   ([`Reacting::judged`]) is the reactor's bug, INTERNAL
//!   `ANGZARR_REASON_REACTOR_VERDICT_INVALID`, the effect not run.
//! - **Who answers it** is configuration, chosen once at registration: the
//!   reactor's own `ReactorService.Verdict`, or, for a reactor declared
//!   idempotent (`ReactorDescriptor.idempotent`), [`Delivers`], the local
//!   stub answering DELIVER for every event, with no call. The delivery path does not ask
//!   which.
//! - **Its outputs go to any aggregate**: each to the aggregate whose
//!   declaration takes its type, as every event handler's do, its
//!   trigger's own stream among them (decision 14.184).
//!
//! A reactor's private state is its own: the runtime hands it none and
//! writes none, though the store has a place for one, apart from every
//! stream's snapshot (`angzarr_ports::Write::reactor_state`). A restart, a rebuild of that state or another
//! component's catch-up hands it nothing its position has passed, so only
//! a new or redelivered trigger runs an effect.

use std::sync::Arc;

use angzarr_ports::BoxFuture;
use angzarr_proto::ids;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, ComponentKind, EventBook, EventPage, EventRef,
    ReactorDescriptor,
};
use angzarr_router::cpb;
use angzarr_router::cpb::verdict_request::Cause;
use angzarr_router::cpb::PolicyService;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::hatch::of_kind;
use super::misconfigured::Misconfigured;
use super::policy::{cause_not_in_book, or_no_callback, page_of};

/// A registered reactor, as a policy's step calls it, a [`PolicyService`]:
/// its name its descriptor's, its effects its own, and the verdict its
/// declaration chose.
pub(crate) struct Reacting {
    name: String,
    /// Whether it declares a kept state (reactors.md §6).
    keeps_state: bool,
    effects: Arc<dyn cpb::ReactorService>,
    /// Who its verdict is asked of: `effects`, or [`Delivers`].
    verdict: Arc<dyn cpb::ReactorService>,
}

/// The verdict of a reactor declared idempotent: DELIVER for every event,
/// answered at once, in place of `ReactorService.Verdict`. Every effect of
/// such a reactor tolerates running again, so every delivery runs it. It
/// has no effect of its own: only its verdict is asked.
pub(crate) struct Delivers;

impl cpb::ReactorService for Delivers {
    fn react<'a>(
        &'a self,
        _req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        let missing = CodedError::missing(cpb::reactor_service_calls::REACT);
        Box::pin(std::future::ready(Err(missing)))
    }

    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        let events = match &req.cause {
            Some(Cause::Trigger(trigger)) => trigger.trigger.as_ref().map_or(0, count),
            Some(Cause::Refusal(_)) | None => 1,
        };
        Box::pin(std::future::ready(Ok(cpb::VerdictResponse {
            verdicts: vec![cpb::ReactorVerdict::Deliver.into(); events],
            outputs: Vec::new(),
            state: None,
        })))
    }
}

/// The stored events `book` holds, in its order, each whole: its one page,
/// or every part of it when an upcast split it.
fn stored_events(book: &EventBook) -> impl Iterator<Item = &[EventPage]> {
    (book.pages).chunk_by(|a, b| a.plain_sequence() == b.plain_sequence())
}

/// How many pages the first `events` stored events of `book` are.
fn pages_in(book: &EventBook, events: usize) -> usize {
    let whole = stored_events(book).take(events);
    whole.map(<[EventPage]>::len).sum()
}

/// How many stored events `book` holds.
fn count(book: &EventBook) -> usize {
    stored_events(book).count()
}

/// What a verdict decided on a book, or on a refusal as a book of one: how
/// many of its events it SKIPs, a leading run, their effect applied already
/// and the rest's to run; and the outputs of those it SKIPs.
struct Judged {
    skipped: usize,
    outputs: Vec<cpb::Output>,
}

impl Reacting {
    /// `effects` as `descriptor`, a reactor's, declares it, and what it
    /// declares; `idempotent` is whether it is registered as one. Its
    /// verdict is chosen here, once: its own, or for one declared
    /// idempotent [`Delivers`].
    /// Refused for a descriptor that is not a reactor's
    /// ([`Misconfigured::DescriptorNoKind`]) or breaks the
    /// coordinator's rules, and for a registration that does not match the
    /// declaration ([`Misconfigured::DescriptorNotItsComponent`]).
    pub(crate) fn new(
        descriptor: ComponentDescriptor,
        effects: Arc<dyn cpb::ReactorService>,
        idempotent: bool,
    ) -> Result<(Reacting, ReactorDescriptor), Misconfigured> {
        of_kind(&descriptor, ComponentKind::Reactor)?;
        let Some(component_descriptor::Kind::Reactor(declared)) = descriptor.kind else {
            unreachable!("of_kind passed a reactor's descriptor");
        };
        if declared.idempotent != idempotent {
            return Err(Misconfigured::DescriptorNotItsComponent {
                component: descriptor.name,
                kind: ComponentKind::Reactor.as_str_name().to_string(),
            });
        }
        let verdict: Arc<dyn cpb::ReactorService> = match idempotent {
            true => Arc::new(Delivers),
            false => effects.clone(),
        };
        let reacting = Reacting {
            name: descriptor.name,
            keeps_state: declared.state.is_some(),
            effects,
            verdict,
        };
        Ok((reacting, declared))
    }

    /// The verdict on `cause`, `book` the trigger's book it is about and
    /// `events` how many verdicts it calls for, judged (reactors.md §3): a
    /// failure is the verdict's own, its class kept, but for a reactor that
    /// has no `Verdict`: its bug, naming the call. Any SKIPs, then any
    /// DELIVERs, one per event; outputs only for what it SKIPs; and, from a
    /// reactor that declares one, a state only with a SKIP. Any other answer
    /// is the reactor's bug ([`verdict_invalid`]), and so is an output
    /// caused by no event of the book ([`cause_not_in_book`]), found here so
    /// that no effect is run before an answer refused whole.
    async fn judged(
        &self,
        cause: Cause,
        (book, events): (&EventBook, usize),
    ) -> Result<Judged, CodedError> {
        use cpb::ReactorVerdict::{Deliver, Skip};
        let request = cpb::VerdictRequest { cause: Some(cause) };
        let answer = self.verdict.verdict(&request, Deadline::NONE).await;
        let answer =
            answer.map_err(|error| error.of_required(cpb::reactor_service_calls::VERDICT))?;
        let verdicts: Vec<cpb::ReactorVerdict> = (answer.verdicts.iter())
            .map(|value| cpb::ReactorVerdict::try_from(*value).unwrap_or_default())
            .collect();
        let skipped = verdicts.iter().take_while(|v| **v == Skip).count();
        let run = &verdicts[skipped..];
        let stated = self.keeps_state && answer.state.is_some();
        let carries = stated || !answer.outputs.is_empty();
        let invalid = verdicts.len() != events
            || run.iter().any(|verdict| *verdict != Deliver)
            || (skipped == 0 && carries);
        if invalid {
            return Err(verdict_invalid(&self.name, &verdicts));
        }
        if !run.is_empty() {
            for output in &answer.outputs {
                let cause = output.cause.as_ref();
                let caused = page_of(book, cause)
                    .ok_or_else(|| cause_not_in_book(&self.name, book, cause))?;
                if caused >= pages_in(book, skipped) {
                    return Err(verdict_invalid(&self.name, &verdicts));
                }
            }
        }
        Ok(Judged {
            skipped,
            outputs: answer.outputs,
        })
    }
}

impl PolicyService for Reacting {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(self.reacted(req))
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(self.refused(req))
    }
}

impl Reacting {
    /// The verdict on the book `req` hands, then its effect
    /// (`ReactorService.React`) on the events it DELIVERs, handed as its
    /// book, each with its key; what the verdict carries for those it SKIPs
    /// and what the effect answers, together.
    async fn reacted(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        let mut book = req.events.clone().unwrap_or_default();
        let mut keys = trigger_keys(&book, &self.name);
        let events = keys.len();
        let cause = Cause::Trigger(cpb::ReactorTrigger {
            keys: keys.clone(),
            trigger: Some(book.clone()),
            state: None,
        });
        let judged = self.judged(cause, (&book, events)).await?;
        let mut outputs = judged.outputs;
        if judged.skipped < events {
            book.pages.drain(..pages_in(&book, judged.skipped));
            keys.drain(..judged.skipped);
            let trigger = cpb::ReactorTrigger {
                keys,
                trigger: Some(book),
                state: None,
            };
            outputs.extend(self.effects.react(&trigger, Deadline::NONE).await?.outputs);
        }
        Ok(cpb::ReactResponse { outputs })
    }

    /// The verdict on the refusal `req`, then its effect
    /// (`ReactorService.HandleRefusal`) on DELIVER, or the verdict's
    /// outputs on SKIP.
    async fn refused(
        &self,
        req: &angzarr_router::pb::RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let refusal = cpb::ReactorRefusal {
            key: refusal_key(req, &self.name),
            refusal: Some(req.clone()),
            state: None,
        };
        let book = req.trigger.clone().unwrap_or_default();
        let cause = Cause::Refusal(refusal.clone());
        let judged = self.judged(cause, (&book, 1)).await?;
        match judged.skipped {
            0 => {
                let answered = self.effects.handle_refusal(&refusal, Deadline::NONE).await;
                answered.map_err(|error| {
                    let callback = cpb::reactor_service_calls::HANDLE_REFUSAL;
                    or_no_callback(error, callback, req)
                })
            }
            _ => Ok(cpb::HandleRefusalResponse {
                outputs: judged.outputs,
                state: None,
            }),
        }
    }
}

/// The stable key of each stored event of `book` for reactor `name`, in
/// its order (reactors.md §2): the reaction-id name of the event, its
/// first part's stream and sequence, with no index netstring
/// ([`ids::trigger_fact_id`]): the same for every delivery of it, however
/// it is grouped, and never an output's id. An event no id can be derived
/// of has the empty key.
fn trigger_keys(book: &EventBook, name: &str) -> Vec<angzarr_proto::v1::Uuid> {
    let key = |event: &[EventPage]| {
        let first = event.first().and_then(|page| page.sequence);
        let event = EventRef {
            stream: book.cover.clone(),
            sequence: first.map(|at| angzarr_proto::v1::Sequence::at(at.sequence)),
        };
        ids::trigger_fact_id(&event, name).unwrap_or_default()
    };
    stored_events(book).map(key).collect()
}

/// The refusal's stable key for reactor `name` (reactors.md §5): the
/// refused command's id with no index netstring
/// ([`ids::refusal_fact_id`]).
fn refusal_key(
    refused: &angzarr_router::pb::RefusedCommand,
    name: &str,
) -> Option<angzarr_proto::v1::Uuid> {
    let page = refused.command.as_ref().and_then(|book| book.page.as_ref());
    let command_id = page.and_then(|page| page.command_id.as_ref())?;
    ids::refusal_fact_id(command_id, name).ok()
}

/// Reactor `component`'s answer of `verdicts`, one a book may not have
/// ([`Reacting::judged`]): its bug, INTERNAL
/// `ANGZARR_REASON_REACTOR_VERDICT_INVALID` naming it and the values it
/// answered, in order (reason-keys.md §10.77).
fn verdict_invalid(component: &str, verdicts: &[cpb::ReactorVerdict]) -> CodedError {
    use angzarr_proto::v1::reason_args as args;
    let values: Vec<&str> = verdicts.iter().map(|v| v.as_str_name()).collect();
    super::route::spec_coded(
        angzarr_proto::v1::AngzarrReason::ReactorVerdictInvalid,
        [
            (args::COMPONENT.to_string(), component.to_string()),
            (args::VERDICT.to_string(), values.join(", ")),
        ],
    )
}

#[cfg(test)]
#[path = "reactor.test.rs"]
mod tests;
