//! A typed process manager (decisions 14.118 and 14.136): the one trait a
//! generated process manager's adapter implements, as a generated policy's
//! implements [`Policy`](super::Policy), and its table on angzarr-router's
//! `ProcessManagerDispatch`, which the registry registers as any process
//! manager ([`Registry::process_manager`](super::Registry::process_manager)).
//!
//! A process manager is an event handler with its own state and its own
//! stream: handed an event of one of its sources, it answers its own
//! events, folded into its state by its own `apply`, and the commands and
//! facts it sends; a refusal of a command it sent comes back to its one
//! refusal callback, which answers the same way. Its state is rebuilt from
//! its instance's stream, as an aggregate's is from its own.
//!
//! Which instance an event belongs to, whether it may start one, the
//! outbox and the stamping of its events and outputs are the kernel's
//! (process_manager.rs).

use std::sync::Arc;

use angzarr_proto::v1::{component_descriptor, ComponentDescriptor, ComponentKind, EventRef};
use angzarr_router::error::Bug;
use angzarr_router::process_manager::{ProcessManagerDispatch, Reaction};

use super::aggregate::State;
use super::markup::{PolicyContext, Received, RefusedBy};
use super::misconfigured::Misconfigured;
use super::payload::Payload;
use super::policy::{no_refusal_handler, EventSources, Refused};
use super::PageContext;

/// Events of its sources → its own events, and the commands and facts it
/// sends to any aggregate its descriptor's `sends` lists (decision 14.118).
/// It is its own state: each handler reads it as folded from its
/// instance's stream (`&self`), and its events are folded through
/// [`ProcessManager::apply`], each answered event folded before the next
/// trigger of the same book is handed over.
///
/// **Each output commits on its own, holding only its target.**
/// Its outputs for one trigger are dispatched in the order it answers them, each a step of
/// its own. One whose step fails past the kernel's retries and is held
/// to send again (a fact not recorded) stays owed in the outbox, never
/// dead-lettered, and holds only its own target: later outputs to that
/// target wait behind it, unsent, so a target records them in order,
/// while outputs to other targets, and the source stream's later events,
/// go on. It is resent at the next step, first, when the
/// subscription is next opened, and at each resend the host drives on
/// its own clock ([`Kernel::resend_owed`](crate::Kernel::resend_owed)). A process manager that needs one output committed
/// before another chains them: it sends the first, and sends the second
/// in its answer to the event that output records.
///
/// As a policy's, what it is declared as is its generated descriptor's,
/// never its Rust's (ruling R9): its name, its starting types, its own
/// events and its `sends`, each answer held to them by the kernel.
///
/// **Its handlers should not fail for business reasons**: as a policy's,
/// an `Err` is a bug, and the book it was handed is dead-lettered
/// (rejected_events; a refusal callback's request, rejected_refusal); one
/// it marks retryable
/// ([`Bug::retryable`](angzarr_router::error::Bug::retryable)), from either
/// handler, is run again with capped backoff first
/// ([`OnRetryable`](super::OnRetryable)).
pub trait ProcessManager: State + Sync {
    /// The aggregate its instances' streams are of: its descriptor's
    /// aggregate.
    const AGGREGATE: &'static str;

    /// Its own events: what its instances' streams store.
    type Event: Payload + Clone + Send + Sync + 'static;

    /// The aggregates whose events it handles ([`EventSources`]): one or
    /// several, as a tuple. Each event of each is handed to
    /// [`ProcessManager::on_event`], which answers `None` for one it does
    /// not handle.
    type Sources: EventSources;

    /// Fold one of its own events into its state, given where it sits.
    /// Pure, as an aggregate's `apply` is.
    fn apply(state: &mut Self, event: &Self::Event, page: &PageContext<'_>);

    /// Its answer to `event`, an event of a source as it is received (typed
    /// when the kernel holds it), on its state as folded so far: its own events, packed, and its outputs, each a root
    /// and a payload in the arm its type declares; `None` for an event it
    /// does not handle; or its bug, fatal or retryable.
    fn on_event(&self, event: &Received<'_>, ctx: &PolicyContext) -> Result<Option<Reaction>, Bug>;

    /// Its ONE refusal callback (angzarr's `RecordRefusal`, recorded
    /// through `CommandHandlerService.Record`, decision 14.168), for the
    /// refusal of a command it sent, or its target having moved past the
    /// sequence the command expected (`by` says which; decision 14.196), on
    /// its state as folded so far: answered as [`ProcessManager::on_event`] answers an
    /// event (the owner's ruling Q3), its outputs' ids derived from the
    /// refused command's (decision 14.145). By default it answers nothing
    /// but a bug ([`no_refusal_handler`], `ANGZARR_REASON_NO_REFUSAL_HANDLER`);
    /// either way a failure dead-letters the request whole, as
    /// rejected_refusal (decision 14.151). A bug it marks retryable is run
    /// again with capped backoff first ([`OnRetryable`](super::OnRetryable)),
    /// as `on_event`'s is, and at the cap dead-lettered under its status
    /// with its retries.
    fn on_refused(&self, refused: &Refused, _by: &RefusedBy) -> Result<Reaction, Bug> {
        Err(no_refusal_handler(refused))
    }
}

/// `P` as `descriptor`, its generated descriptor, declares it, each fresh
/// instance built by `fresh`: angzarr-router's table over its state,
/// folding through [`ProcessManager::apply`] and answering the
/// descriptor's rules version. Refused for a descriptor that is not a
/// process manager's ([`Misconfigured::DescriptorNoKind`]) and for
/// one naming another aggregate than `P::AGGREGATE` or a source `P` does
/// not read ([`Misconfigured::DescriptorNotItsComponent`]): the descriptor
/// of another process manager.
pub(crate) fn described<P: ProcessManager>(
    descriptor: &ComponentDescriptor,
    fresh: impl Fn() -> P + Send + Sync + 'static,
) -> Result<ProcessManagerDispatch<P>, Misconfigured> {
    let Some(component_descriptor::Kind::ProcessManager(declared)) = &descriptor.kind else {
        return Err(Misconfigured::DescriptorNoKind {
            component: descriptor.name.clone(),
        });
    };
    let sources = <P::Sources as EventSources>::sources();
    let unread = (declared.input_aggregates.iter())
        .any(|input| !sources.iter().any(|(source, _)| source == input));
    if declared.aggregate != P::AGGREGATE || unread {
        return Err(Misconfigured::DescriptorNotItsComponent {
            component: descriptor.name.clone(),
            kind: ComponentKind::ProcessManager.as_str_name().to_string(),
        });
    }
    let fresh: Arc<dyn Fn() -> P + Send + Sync> = Arc::new(fresh);
    let rebuilder = super::route::rebuilder::<P, P::Event>(fresh, P::apply);
    let mut table = ProcessManagerDispatch::new(&descriptor.name, P::AGGREGATE, rebuilder)
        .with_rules_version(&descriptor.rules_version);
    for event_type in sources.into_iter().flat_map(|(_, events)| events) {
        table = table.on_event(&event_type, |event, state: &P, page| {
            let trigger = EventRef {
                stream: page.cover.cloned(),
                sequence: Some(page.sequence),
            };
            let ctx = PolicyContext::of(trigger, page.meta.cloned().unwrap_or_default());
            let typed = super::route::handed(&page.sequence, &event.type_url);
            (state.on_event(&Received::of(event, typed), &ctx))
                .map(Option::unwrap_or_default)
                .map_err(angzarr_router::error::HandlerError::from)
        });
    }
    Ok(table.on_refused(|_command, by, state: &P, ctx| {
        let none = angzarr_proto::Any::default();
        let refusal = match by {
            RefusedBy::ByBusiness(refusal) => refusal,
            RefusedBy::Moved { .. } => &none,
        };
        state
            .on_refused(&Refused::of(refusal, ctx), by)
            .map_err(angzarr_router::error::HandlerError::from)
    }))
}

#[cfg(test)]
#[path = "managed.test.rs"]
mod tests;
