//! Reactors (decision 14.173; angzarr-project's `docs/design/reactors.md`):
//! the event handler that may do I/O. Woken by committed events, delivered
//! at least once, it runs an effect outside angzarr and feeds back only
//! commands and facts.
//!
//! A reactor is run on a policy's step, unchanged
//! ([`Registry::reactor`](super::Registry::reactor)): the one delivery path
//! of an event handler, its position, its tries
//! (`Kernel::react_served`), its outputs
//! checked, addressed and stamped as a policy's and sent before the
//! position moves past the trigger. Nothing is written
//! before the effect. The step is handed one stored event at a time, so a verdict and an effect are each one
//! trigger's. What differs is [`Reacting`], what the step calls in place of
//! a policy's React and HandleRefusal:
//!
//! - **The verdict step.** Before every effect, the trigger's or the
//!   refusal's, ONE step takes a verdict, handed the trigger or the
//!   refusal and its key exactly as the effect would be. On DELIVER the
//!   effect is run; on SKIP the outputs the verdict carries, on a refusal its
//!   one compensation or none, are
//!   sent in place of the effect's, under their usual reaction ids. A verdict
//!   that fails is the step's failure, tried again as an effect's is; one a reactor may not answer
//!   ([`Reacting::judged`]) is the reactor's bug, INTERNAL
//!   `ANGZARR_REASON_REACTOR_VERDICT_INVALID`, the effect not run.
//! - **Who answers it** is configuration, chosen once at registration: the
//!   reactor's own `ReactorService.Verdict`, or, for a reactor declared
//!   idempotent (`ReactorDescriptor.idempotent`), [`Delivers`], the local
//!   stub answering DELIVER, with no call. The delivery path does not ask
//!   which.
//! - **Its outputs go to any aggregate**: each to the aggregate whose
//!   declaration takes its type, as every event handler's do, its
//!   trigger's own stream among them (decision 14.184).
//!
//! A reactor's private state is its own: one that declares a state for the
//! runtime to keep is refused when it is registered, though the store has a place for one, apart from every
//! stream's snapshot (`angzarr_ports::Write::reactor_state`). A restart, a rebuild of that state or another
//! component's catch-up hands it nothing its position has passed, so only
//! a new or redelivered trigger runs an effect.

use std::sync::Arc;

use angzarr_ports::BoxFuture;
use angzarr_proto::ids;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, ComponentKind, EventBook, EventRef,
    ReactorDescriptor, RefusedCommand, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::cpb;
use angzarr_router::cpb::verdict_request::Cause;
use angzarr_router::cpb::PolicyService;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::hatch::of_kind;
use super::misconfigured::Misconfigured;
use super::policy::or_no_callback;

/// A registered reactor, as a policy's step calls it, a [`PolicyService`]:
/// its name its descriptor's, its effects its own, and the verdict its
/// declaration chose.
pub(crate) struct Reacting {
    name: String,
    effects: Arc<dyn cpb::ReactorService>,
    /// Who its verdict is asked of: `effects`, or [`Delivers`].
    verdict: Arc<dyn cpb::ReactorService>,
}

/// The verdict of a reactor declared idempotent: DELIVER,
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
        _req: &'a cpb::VerdictRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::VerdictResponse {
            verdict: cpb::ReactorVerdict::Deliver.into(),
            outputs: Vec::new(),
            state: None,
        })))
    }
}

impl Reacting {
    /// `effects` as `descriptor`, a reactor's, declares it, and what it
    /// declares; `idempotent` is whether it is registered as one. Its
    /// verdict is chosen here, once: its own, or for one declared
    /// idempotent [`Delivers`].
    /// Refused for a descriptor that is not a reactor's
    /// ([`Misconfigured::DescriptorNoKind`]) or breaks the
    /// coordinator's rules, for a registration that does not match the
    /// declaration ([`Misconfigured::DescriptorNotItsComponent`]), and for a
    /// declared state ([`Misconfigured::ReactorStateNotKept`]).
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
        if declared.state.is_some() {
            return Err(Misconfigured::ReactorStateNotKept {
                component: descriptor.name,
            });
        }
        let verdict: Arc<dyn cpb::ReactorService> = match idempotent {
            true => Arc::new(Delivers),
            false => effects.clone(),
        };
        let reacting = Reacting {
            name: descriptor.name,
            effects,
            verdict,
        };
        Ok((reacting, declared))
    }

    /// The verdict on `cause`, judged (reactors.md §3): none to run the
    /// effect, or, for one applied already, the outputs to send in its place. A
    /// failure is the verdict's own, its class kept, but for a reactor that
    /// has no `Verdict`: its bug, naming the call. A verdict left unset, and
    /// outputs beside a DELIVER, are the reactor's bug ([`verdict_invalid`]).
    async fn judged(&self, cause: Cause) -> Result<Option<Vec<cpb::Output>>, CodedError> {
        use cpb::ReactorVerdict::{Deliver, Skip};
        let request = cpb::VerdictRequest { cause: Some(cause) };
        let answer = self.verdict.verdict(&request, Deadline::NONE).await;
        let answer =
            answer.map_err(|error| error.of_required(cpb::reactor_service_calls::VERDICT))?;
        match answer.verdict() {
            Skip => Ok(Some(answer.outputs)),
            Deliver if answer.outputs.is_empty() => Ok(None),
            verdict => Err(verdict_invalid(&self.name, verdict)),
        }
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
        req: &'a RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(self.refused(req))
    }
}

impl Reacting {
    /// The verdict on the event `req` hands, then its effect
    /// (`ReactorService.React`) on DELIVER, or the verdict's outputs on SKIP.
    /// An event of an edition is refused before either
    /// ([`angzarr_router::known_edition`]).
    async fn reacted(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        angzarr_router::known_edition([req.events.as_ref().and_then(|b| b.cover.as_ref())])?;
        let trigger = cpb::ReactorTrigger {
            key: trigger_key(req.events.as_ref(), &self.name),
            trigger: req.events.clone(),
            state: None,
        };
        let outputs = match self.judged(Cause::Trigger(trigger.clone())).await? {
            Some(outputs) => outputs,
            None => self.effects.react(&trigger, Deadline::NONE).await?.outputs,
        };
        Ok(cpb::ReactResponse { outputs })
    }

    /// The verdict on the refusal `req`, then its effect
    /// (`ReactorService.HandleRefusal`) on DELIVER, or on SKIP the compensation
    /// that the verdict brings ([`skipped`]). Refused as an event is, if the
    /// command's stream or its trigger's names an edition.
    async fn refused(
        &self,
        req: &RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let command = req.command.as_ref().and_then(|book| book.cover.as_ref());
        let trigger = req.trigger.as_ref().and_then(|book| book.cover.as_ref());
        angzarr_router::known_edition([command, trigger])?;
        let refusal = cpb::ReactorRefusal {
            key: refusal_key(req, &self.name),
            refusal: Some(req.clone()),
            state: None,
        };
        match self.judged(Cause::Refusal(refusal.clone())).await? {
            None => {
                let answered = self.effects.handle_refusal(&refusal, Deadline::NONE).await;
                answered.map_err(|error| {
                    let callback = cpb::reactor_service_calls::HANDLE_REFUSAL;
                    or_no_callback(error, callback, req)
                })
            }
            Some(outputs) => Ok(cpb::HandleRefusalResponse {
                compensation: skipped(outputs)
                    .map_err(|()| verdict_invalid(&self.name, cpb::ReactorVerdict::Skip))?,
                state: None,
            }),
        }
    }
}

/// The compensation in `outputs`, a SKIP's on a refusal (reactors.md §5): none,
/// or one fact, whose Cover is not read, for the coordinator addresses it. Any
/// more is refused: a verdict brings what the callback may answer, and no more.
fn skipped(outputs: Vec<cpb::Output>) -> Result<Option<Any>, ()> {
    let mut outputs = outputs.into_iter().map(|output| output.body);
    match (outputs.next(), outputs.next()) {
        (None, _) => Ok(None),
        (Some(Some(cpb::output::Body::Fact(fact))), None) => Ok(Some(fact)),
        _ => Err(()),
    }
}

/// The stable key of `book`'s one event for reactor `name`
/// (reactors.md §2; [`ids::trigger_key`]): the
/// same for every delivery of it, and never an output's
/// id. None for an event no key can be derived of.
fn trigger_key(book: Option<&EventBook>, name: &str) -> Option<Uuid> {
    let book = book?;
    let event = EventRef {
        stream: book.cover.clone(),
        sequence: book.pages.first()?.sequence,
    };
    ids::trigger_key(&event, name).ok()
}

/// The refusal's stable key for reactor `name` (reactors.md §5;
/// [`ids::callback_key`]).
fn refusal_key(refused: &RefusedCommand, name: &str) -> Option<Uuid> {
    let page = refused.command.as_ref()?.page.as_ref()?;
    ids::callback_key(page.command_id.as_ref()?, name).ok()
}

/// Reactor `component`'s answer of `verdict`, one it may not give
/// ([`Reacting::judged`]): its bug, INTERNAL
/// `ANGZARR_REASON_REACTOR_VERDICT_INVALID` naming it and the value it
/// answered (reason-keys.md §10.77).
fn verdict_invalid(component: &str, verdict: cpb::ReactorVerdict) -> CodedError {
    use angzarr_proto::v1::reason_args as args;
    super::route::spec_coded(
        angzarr_proto::v1::AngzarrReason::ReactorVerdictInvalid,
        [
            (args::COMPONENT.to_string(), component.to_string()),
            (args::VERDICT.to_string(), verdict.as_str_name().to_string()),
        ],
    )
}

#[cfg(test)]
#[path = "reactor.test.rs"]
mod tests;
