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
//! trigger's. What differs is [`Reacting`], what the step calls in place of
//! a policy's React and HandleRefusal:
//!
//! - **The verdict step.** Before every effect, the trigger's or the
//!   refusal's, ONE step takes a verdict, handed the trigger or the
//!   refusal and its key exactly as the effect would be. DELIVER runs the effect; SKIP runs
//!   none, and the outputs the verdict carries are the step's answer, sent
//!   under their usual reaction ids. A verdict that fails is the step's
//!   failure, retried and then handled under the failure setting, as an
//!   effect's is; an unset one, or a DELIVER carrying outputs, is the
//!   reactor's bug, INTERNAL `ANGZARR_REASON_REACTOR_VERDICT_INVALID`, the
//!   effect not run.
//! - **Who answers it** is configuration, chosen once at registration: the
//!   reactor's own [`ReactorVerdict`], or, for a reactor declared
//!   idempotent (`ReactorDescriptor.idempotent`), [`Delivers`], the local
//!   stub answering DELIVER with no call. The delivery path does not ask
//!   which.
//! - **Its outputs go to any aggregate**: each to the aggregate whose
//!   declaration takes its type, as every event handler's do.
//!
//! A reactor's private state is its own: the runtime hands it none and
//! writes none, though the store has a place for one, apart from every
//! stream's snapshot (`angzarr_ports::Write::reactor_state`). A restart, a rebuild of that state or another
//! component's catch-up hands it nothing its position has passed, so only
//! a new or redelivered trigger runs an effect.

use std::future::Future;
use std::sync::Arc;

use angzarr_ports::MaybeSend;
use angzarr_proto::ids;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, ComponentKind, EventRef, ReactorDescriptor,
};
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::reactor::{DynReactorComponent, DynReactorVerdict, ReactorVerdict};
use angzarr_router::router::PolicyComponent;

use super::hatch::of_kind;
use super::misconfigured::Misconfigured;

/// A registered reactor, as a policy's step calls it: its name, sources
/// and `sends` its descriptor's, its effects its own, and the verdict its
/// declaration chose.
pub(crate) struct Reacting {
    name: String,
    input_aggregates: Vec<String>,
    sends: Vec<String>,
    effects: Arc<dyn DynReactorComponent>,
    verdict: Arc<dyn DynReactorVerdict>,
}

/// The verdict of a reactor declared idempotent: DELIVER, answered at
/// once, in place of `ReactorService.Verdict`. Every effect of such a
/// reactor tolerates running again, so every delivery runs it.
pub(crate) struct Delivers;

impl ReactorVerdict for Delivers {
    fn verdict(
        &self,
        _: &cpb::VerdictRequest,
    ) -> impl Future<Output = Result<cpb::VerdictResponse, CodedError>> + MaybeSend {
        std::future::ready(Ok(cpb::VerdictResponse {
            verdicts: vec![cpb::ReactorVerdict::Deliver.into()],
            outputs: Vec::new(),
            state: None,
        }))
    }
}

/// What a verdict decided: run the effect, or answer the applied
/// effect's outputs.
enum Judged {
    Deliver,
    Skip(Vec<cpb::Output>),
}

impl Reacting {
    /// `effects` as `descriptor`, a reactor's, declares it, and what it
    /// declares; `verdict` is the reactor's own verdict, or none for one
    /// declared idempotent. Its verdict is chosen here, once:
    /// for one declared idempotent, [`Delivers`].
    /// Refused for a descriptor that is not a reactor's
    /// ([`Misconfigured::DescriptorNoKind`]) or breaks the
    /// coordinator's rules, and for a verdict that does not match the
    /// declaration ([`Misconfigured::DescriptorNotItsComponent`]): a reactor
    /// declared idempotent implements no verdict, and one not declared so
    /// must.
    pub(crate) fn new(
        descriptor: ComponentDescriptor,
        effects: Arc<dyn DynReactorComponent>,
        verdict: Option<Arc<dyn DynReactorVerdict>>,
    ) -> Result<(Reacting, ReactorDescriptor), Misconfigured> {
        of_kind(&descriptor, ComponentKind::Reactor)?;
        let Some(component_descriptor::Kind::Reactor(declared)) = descriptor.kind else {
            unreachable!("of_kind passed a reactor's descriptor");
        };
        let verdict: Arc<dyn DynReactorVerdict> = match (declared.idempotent, verdict) {
            (true, None) => Arc::new(Delivers),
            (false, Some(verdict)) => verdict,
            _ => {
                return Err(Misconfigured::DescriptorNotItsComponent {
                    component: descriptor.name,
                    kind: ComponentKind::Reactor.as_str_name().to_string(),
                })
            }
        };
        let reacting = Reacting {
            name: descriptor.name,
            input_aggregates: declared.input_aggregates.clone(),
            sends: declared.sends.clone(),
            effects,
            verdict,
        };
        Ok((reacting, declared))
    }

    /// The verdict on `cause`, judged: a failure is the verdict's own, its
    /// class kept; an answer neither DELIVER nor SKIP, or a DELIVER carrying
    /// outputs, is the reactor's bug ([`verdict_invalid`]).
    async fn judged(&self, cause: cpb::verdict_request::Cause) -> Result<Judged, CodedError> {
        let request = cpb::VerdictRequest { cause: Some(cause) };
        let answer = self.verdict.verdict(&request).await?;
        let verdict = answer.verdicts().next().unwrap_or_default();
        match (verdict, answer.outputs.is_empty()) {
            (cpb::ReactorVerdict::Deliver, true) => Ok(Judged::Deliver),
            (cpb::ReactorVerdict::Skip, _) => Ok(Judged::Skip(answer.outputs)),
            (verdict, _) => Err(verdict_invalid(&self.name, verdict)),
        }
    }
}

impl PolicyComponent for Reacting {
    fn name(&self) -> &str {
        &self.name
    }

    fn input_aggregates(&self) -> &[String] {
        &self.input_aggregates
    }

    fn sends(&self) -> &[String] {
        &self.sends
    }

    /// The verdict on the one stored event `req` hands, then its effect
    /// (`ReactorService.React`) on DELIVER, or the verdict's outputs on
    /// SKIP.
    async fn react(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        let book = req.events.clone().unwrap_or_default();
        let trigger = cpb::ReactorTrigger {
            keys: trigger_key(&book, &self.name).into_iter().collect(),
            trigger: Some(book),
            state: None,
        };
        let cause = cpb::verdict_request::Cause::Trigger(trigger.clone());
        match self.judged(cause).await? {
            Judged::Deliver => Ok(cpb::ReactResponse {
                outputs: self.effects.react(&trigger).await?.outputs,
            }),
            Judged::Skip(outputs) => Ok(cpb::ReactResponse { outputs }),
        }
    }

    /// The verdict on the refusal `req`, then its effect
    /// (`ReactorService.HandleRefusal`) on DELIVER, or the verdict's
    /// outputs on SKIP.
    async fn handle_refusal(
        &self,
        req: &angzarr_router::pb::RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let refusal = cpb::ReactorRefusal {
            key: refusal_key(req, &self.name),
            refusal: Some(req.clone()),
            state: None,
        };
        let cause = cpb::verdict_request::Cause::Refusal(refusal.clone());
        match self.judged(cause).await? {
            Judged::Deliver => self.effects.handle_refusal(&refusal).await,
            Judged::Skip(outputs) => Ok(cpb::HandleRefusalResponse {
                outputs,
                state: None,
            }),
        }
    }
}

/// The trigger's stable key for reactor `name` (reactors.md §2): the
/// reaction-id name of the stored event `book` holds, its first part's
/// stream and sequence, with no index netstring
/// ([`ids::trigger_fact_id`]): the same for every delivery of it, and
/// never an output's id.
fn trigger_key(book: &angzarr_proto::v1::EventBook, name: &str) -> Option<angzarr_proto::v1::Uuid> {
    let first = book.pages.first().and_then(|page| page.sequence);
    let trigger = EventRef {
        stream: book.cover.clone(),
        sequence: first.map(|at| angzarr_proto::v1::Sequence::at(at.sequence)),
    };
    ids::trigger_fact_id(&trigger, name).ok()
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

/// Reactor `component`'s verdict `verdict`, neither DELIVER nor SKIP, or a
/// DELIVER carrying outputs: its bug, INTERNAL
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
