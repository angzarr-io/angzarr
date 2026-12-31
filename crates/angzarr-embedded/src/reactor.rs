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
//! before the effect, but for its start where a broker feeds several copies
//! ([`super::starts`]). The step is handed one stored event at a time, so a verdict and an effect are each one
//! trigger's. What differs is [`Reacting`], what the step calls in place of
//! a policy's React and HandleRefusal:
//!
//! - **The verdict step** ([observe, then act]). Before every effect, the trigger's or the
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
//! angzarr keeps no state for a reactor: what one has to remember, it reports
//! as a fact. A restart or another component's catch-up hands it nothing its
//! position has passed, so only a new or redelivered trigger runs an effect.
//!
//! What a generated reactor's author sees of this is [`ReactorContext`] and
//! [`Verdict`]; its adapter reads them, the event and the refusal from the
//! service's messages.
//!
//! [observe, then act]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#observe-then-act

use std::sync::{Arc, LazyLock};

use angzarr_ports::BoxFuture;
use angzarr_proto::ids;
use angzarr_proto::v1::{
    component_descriptor, CommandBook, ComponentDescriptor, ComponentKind, EventBook, EventMeta,
    EventRef, ReactorDescriptor, RefusedCommand, Uuid,
};
use angzarr_proto::Any;
use angzarr_router::cpb;
use angzarr_router::cpb::verdict_request::Cause;
use angzarr_router::cpb::PolicyService;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::hatch::of_kind;
use super::markup::{AggregateRoot, DomainMessage, PolicyContext, Received};
use super::misconfigured::Misconfigured;
use super::policy::{or_no_callback, Cause as Because, Refused};
use super::starts::Acting;
use super::trace_steps;
use angzarr_ports::trace::{Traces, Untraced};

/// What a reactor's function reads beside its event or its refusal: all that a
/// policy's reads ([`PolicyContext`]), and the key ([`ReactorContext::key`]).
/// For a refusal, the event is the one that the refused command came of.
#[derive(Clone, PartialEq, Debug)]
pub struct ReactorContext {
    of: PolicyContext,
    key: Uuid,
    event: Option<Any>,
}

impl ReactorContext {
    /// `of` under `key`: how an author's own test makes one, the event itself
    /// beside it ([`ReactorContext::because_of`]).
    pub fn new(of: PolicyContext, key: Uuid) -> ReactorContext {
        let event = Some(Any::default());
        ReactorContext { of, key, event }
    }

    /// A context for a reactor's own unit tests: of the first event of the stream
    /// that `root` names ([`PolicyContext::about`]).
    pub fn about<R: AggregateRoot>(root: &R) -> ReactorContext {
        ReactorContext::new(PolicyContext::about(root), root.uuid().clone())
    }

    /// The same, of `event`.
    pub fn because_of<T: DomainMessage>(self, event: T) -> ReactorContext {
        let event = Some(super::markup::pack_message(event));
        ReactorContext { event, ..self }
    }

    /// The same, the event's stream deleted before the reactor is told of the
    /// refusal.
    pub fn because_deleted(self) -> ReactorContext {
        ReactorContext {
            event: None,
            ..self
        }
    }

    /// The event, whole, as the `T` that it is: for a refusal, the one that led to the
    /// refused command, and none where its stream was deleted meanwhile
    /// ([`event_deleted`](ReactorContext::event_deleted)), for a deleted stream's
    /// contents are given to nobody.
    ///
    /// # Errors
    ///
    /// The event is of another type, or cannot be read: a fault of the program.
    pub fn event<T: DomainMessage>(&self) -> Result<Option<Arc<T>>, super::PayloadError> {
        super::markup::event_of(self.event.as_ref())
    }

    /// Whether the stream of the event was deleted before the reactor was told of
    /// the refusal.
    pub fn event_deleted(&self) -> bool {
        self.event.is_none()
    }

    /// The key to act outside with: the same each time this event, or this
    /// refusal, is handed to this reactor, and never another's.
    pub fn key(&self) -> &Uuid {
        &self.key
    }
}

impl std::ops::Deref for ReactorContext {
    type Target = PolicyContext;

    fn deref(&self) -> &PolicyContext {
        &self.of
    }
}

/// Whether a reactor is to act: its author's answer, before each act.
#[derive(Clone, PartialEq, Debug)]
pub enum Verdict<T> {
    /// It was not done: act.
    Deliver,
    /// It was done already: do not act, and send this, what the act would have.
    Skip(T),
}

/// The event `book` hands, its first page's, its payload, and its metadata.
fn event_of(book: Option<&EventBook>) -> (EventRef, Option<&Any>, EventMeta) {
    let page = book.and_then(|book| book.pages.first());
    let event = EventRef {
        stream: book.and_then(|book| book.cover.clone()),
        sequence: page.and_then(|page| page.sequence),
    };
    let held = page.and_then(angzarr_router::page_event);
    let meta = page.and_then(|page| page.meta.clone());
    (event, held, meta.unwrap_or_default())
}

/// What led to `refused`'s command, as its reactor is told of it, and its
/// metadata.
fn because(refused: &RefusedCommand) -> (Because, EventMeta) {
    static NONE: LazyLock<CommandBook> = LazyLock::new(CommandBook::default);
    let (at, held, meta) = event_of(refused.trigger.as_ref());
    let command = refused.command.as_ref().unwrap_or(&NONE);
    (Because::of_refused(at, held, command), meta)
}

impl ReactorContext {
    /// The context of `cause`, recorded with `meta`, under `key`.
    fn of(cause: Because, meta: EventMeta, key: Option<&Uuid>) -> ReactorContext {
        ReactorContext {
            of: PolicyContext::of(cause.at, meta),
            key: key.cloned().unwrap_or_default(),
            event: cause.event,
        }
    }
}

impl From<&cpb::ReactorTrigger> for ReactorContext {
    fn from(trigger: &cpb::ReactorTrigger) -> ReactorContext {
        let (at, held, meta) = event_of(trigger.trigger.as_ref());
        let event = Some(held.cloned().unwrap_or_default());
        ReactorContext::of(Because { at, event }, meta, trigger.key.as_ref())
    }
}

impl From<&cpb::ReactorRefusal> for ReactorContext {
    fn from(refusal: &cpb::ReactorRefusal) -> ReactorContext {
        let none = RefusedCommand::default();
        let (cause, meta) = because(refusal.refusal.as_ref().unwrap_or(&none));
        ReactorContext::of(cause, meta, refusal.key.as_ref())
    }
}

/// The trigger's event; of no type where it names none.
impl<'a> From<&'a cpb::ReactorTrigger> for Received<'a> {
    fn from(trigger: &'a cpb::ReactorTrigger) -> Received<'a> {
        static NONE: LazyLock<Any> = LazyLock::new(Any::default);
        let page = trigger.trigger.as_ref().and_then(|book| book.pages.first());
        let event = page.and_then(angzarr_router::page_event).unwrap_or(&NONE);
        Received::packed(event)
    }
}

impl From<&cpb::ReactorRefusal> for Refused {
    fn from(refusal: &cpb::ReactorRefusal) -> Refused {
        let refused = refusal.refusal.clone().unwrap_or_default();
        let because = because(&refused);
        let command = refused.command.unwrap_or_default();
        Refused::caused(command, refused.refusal.unwrap_or_default(), because)
    }
}

/// A registered reactor, as a policy's step calls it, a [`PolicyService`]:
/// its name its descriptor's, its effects its own, and the verdict its
/// declaration chose.
pub(crate) struct Reacting {
    name: String,
    effects: Arc<dyn cpb::ReactorService>,
    /// Who its verdict is asked of: `effects`, or [`Delivers`].
    verdict: Arc<dyn cpb::ReactorService>,
    /// Declared idempotent.
    idempotent: bool,
}

/// What a policy or a reactor answered an event.
pub(crate) struct Reaction {
    pub(crate) outputs: Vec<cpb::Output>,
    /// A reactor's: it found its act done (SKIP).
    pub(crate) already_done: bool,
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
                component: descriptor.name.clone(),
                kind: ComponentKind::Reactor.as_str_name().to_string(),
                described: descriptor.name,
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
            idempotent,
        };
        Ok((reacting, declared))
    }

    /// The verdict on `cause`, judged (reactors.md §3): none to run the
    /// effect, or, for one applied already, the outputs to send in its place. A
    /// failure is the verdict's own, its class kept, but for a reactor that
    /// has no `Verdict`: its bug, naming the call. A verdict left unset, and
    /// outputs beside a DELIVER, are the reactor's bug ([`verdict_invalid`]).
    async fn judged(
        &self,
        cause: Cause,
        traces: &dyn Traces,
    ) -> Result<Option<Vec<cpb::Output>>, CodedError> {
        use cpb::ReactorVerdict::{Deliver, Skip};
        let request = cpb::VerdictRequest { cause: Some(cause) };
        let answer = self.verdict.verdict(&request, Deadline::NONE);
        let answer = trace_steps::sent(traces, answer).await;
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
        req: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            let outputs = self.reacted(req, (&Untraced, None)).await?.outputs;
            let sequence = req.event.sequence;
            Ok(cpb::ReactResponse { sequence, outputs })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        req: &'a RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(self.refused(req, (&Untraced, None)))
    }
}

impl Reacting {
    /// The reactor's own service, its verdict as it answers it.
    pub(crate) fn service(&self) -> &Arc<dyn cpb::ReactorService> {
        &self.effects
    }

    /// Whether several copies may act on one event at once, as it declares.
    pub(crate) fn is_idempotent(&self) -> bool {
        self.idempotent
    }

    /// The verdict on the event `req` hands, then its effect
    /// (`ReactorService.React`) on DELIVER, or the verdict's outputs on SKIP.
    /// An event of an edition is refused before either
    /// ([`angzarr_router::known_edition`]). Under a start, the effect is run by its
    /// `acting` ([`acted`]).
    pub(crate) async fn reacted(
        &self,
        req: &cpb::EventCall,
        (traces, acting): (&dyn Traces, Option<&Acting>),
    ) -> Result<Reaction, CodedError> {
        angzarr_router::known_edition([Some(&req.cover)])?;
        let event = EventBook {
            cover: Some(req.cover.clone()),
            pages: vec![req.event.clone()],
        };
        let of = (&*self.name, Some(&event));
        let trigger = cpb::ReactorTrigger {
            key: trigger_key(Some(&event), &self.name),
            trigger: Some(event.clone()),
        };
        let verdict = self.judged(Cause::Trigger(trigger.clone()), traces);
        let skipped = trace_steps::judged(of, verdict).await?;
        let already_done = skipped.is_some();
        let outputs = match skipped {
            Some(outputs) => outputs,
            None => {
                let act = self.effects.react(&trigger, Deadline::NONE);
                let act = trace_steps::acted(of, trace_steps::sent(traces, act));
                acted(acting, act).await?.outputs
            }
        };
        Ok(Reaction {
            outputs,
            already_done,
        })
    }

    /// The verdict on the refusal `req`, then its effect
    /// (`ReactorService.HandleRefusal`) on DELIVER, or on SKIP the compensation
    /// that the verdict brings ([`skipped`]). Refused as an event is, if the
    /// command's stream or its trigger's names an edition.
    pub(crate) async fn refused(
        &self,
        req: &RefusedCommand,
        (traces, acting): (&dyn Traces, Option<&Acting>),
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let command = req.command.as_ref().and_then(|book| book.cover.as_ref());
        let trigger = req.trigger.as_ref().and_then(|book| book.cover.as_ref());
        angzarr_router::known_edition([command, trigger])?;
        let refusal = cpb::ReactorRefusal {
            key: refusal_key(req, &self.name),
            refusal: Some(req.clone()),
        };
        let of = (&*self.name, req.trigger.as_ref());
        let verdict = self.judged(Cause::Refusal(refusal.clone()), traces);
        match trace_steps::judged(of, verdict).await? {
            None => {
                let act = self.effects.handle_refusal(&refusal, Deadline::NONE);
                let act = trace_steps::acted(of, trace_steps::sent(traces, act));
                acted(acting, act).await.map_err(|error| {
                    let callback = cpb::reactor_service_calls::HANDLE_REFUSAL;
                    or_no_callback(error, callback, req)
                })
            }
            Some(outputs) => skipped(outputs)
                .map_err(|()| verdict_invalid(&self.name, cpb::ReactorVerdict::Skip)),
        }
    }
}

/// What `effect` answers, begun only while the start that `acting` is of holds.
async fn acted<T>(
    acting: Option<&Acting>,
    effect: impl std::future::Future<Output = Result<T, CodedError>>,
) -> Result<T, CodedError> {
    let Some(acting) = acting else {
        return effect.await;
    };
    acting.begins()?;
    let answered = effect.await?;
    acting.answered();
    Ok(answered)
}

/// The compensation in `outputs`, a SKIP's on a refusal (reactors.md §5): none,
/// or one fact, whose Cover is not read, for the coordinator addresses it. Any
/// more is refused: a verdict brings what the callback may answer, and no more.
fn skipped(outputs: Vec<cpb::Output>) -> Result<cpb::HandleRefusalResponse, ()> {
    let mut outputs = outputs.into_iter();
    let output = match (outputs.next(), outputs.next()) {
        (None, _) => return Ok(cpb::HandleRefusalResponse::default()),
        (Some(output), None) => output,
        _ => return Err(()),
    };
    match output.body {
        Some(cpb::output::Body::Fact(fact)) => Ok(cpb::HandleRefusalResponse {
            compensation: Some(fact),
            serialization: output.serialization,
        }),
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
