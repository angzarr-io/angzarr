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
//! a policy's React and ReactToRefusal, and where its outputs go:
//!
//! - **Its effect** is handed the trigger and its stable key
//!   (`ReactorTrigger.key`), which it may pass to the outside system as
//!   its idempotency key; a refusal of a command it sent likewise
//!   (`ReactorRefusal.key`).
//! - **Its outputs go to any aggregate**: each to the aggregate whose
//!   declaration takes its type, as a process manager's do; there is no
//!   one output aggregate.
//!
//! A reactor's private state is its own and never snapshotted: the runtime
//! holds none for it. A restart, a rebuild of that state or another
//! component's catch-up hands it nothing its position has passed, so only
//! a new or redelivered trigger runs an effect.

use std::sync::Arc;

use angzarr_proto::ids;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, ComponentKind, EventRef, ReactorDescriptor,
};
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::reactor::{DynReactorComponent, DynReactorVerdict};
use angzarr_router::router::PolicyComponent;

use super::hatch::of_kind;
use super::misconfigured::Misconfigured;

/// A registered reactor, as a policy's step calls it: its name, sources
/// and `sends` its descriptor's, its effects its own.
pub(crate) struct Reacting {
    name: String,
    input_aggregates: Vec<String>,
    sends: Vec<String>,
    effects: Arc<dyn DynReactorComponent>,
}

impl Reacting {
    /// `effects` as `descriptor`, a reactor's, declares it, with what it
    /// declares, given its verdict `verdict`, the reactor's own, or none
    /// for one declared idempotent. Refused for a descriptor that is not
    /// a reactor's ([`Misconfigured::DescriptorOfAnotherKind`]) or one
    /// held to the coordinator's rules fails, and for a verdict that does
    /// not match the declaration
    /// ([`Misconfigured::DescriptorNotItsComponent`]): a reactor declared
    /// idempotent implements no verdict, and one not declared so must.
    pub(crate) fn new(
        descriptor: ComponentDescriptor,
        effects: Arc<dyn DynReactorComponent>,
        verdict: Option<Arc<dyn DynReactorVerdict>>,
    ) -> Result<(Reacting, ReactorDescriptor), Misconfigured> {
        of_kind(&descriptor, ComponentKind::Reactor)?;
        let Some(component_descriptor::Kind::Reactor(declared)) = descriptor.kind else {
            unreachable!("of_kind passed a reactor's descriptor");
        };
        if declared.idempotent == verdict.is_some() {
            return Err(Misconfigured::DescriptorNotItsComponent {
                component: descriptor.name,
                kind: ComponentKind::Reactor.as_str_name().to_string(),
            });
        }
        let reacting = Reacting {
            name: descriptor.name,
            input_aggregates: declared.input_aggregates.clone(),
            sends: declared.sends.clone(),
            effects,
        };
        Ok((reacting, declared))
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

    /// The effect (`ReactorService.React`) on the one stored event `req`
    /// hands, with its key.
    async fn react(&self, req: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        let book = req.events.clone().unwrap_or_default();
        let trigger = cpb::ReactorTrigger {
            key: trigger_key(&book, &self.name),
            trigger: Some(book),
        };
        self.effects.react(&trigger).await
    }

    /// The effect (`ReactorService.ReactToRefusal`) on the refusal `req`.
    async fn react_to_refusal(
        &self,
        req: &angzarr_router::pb::RefusedCommand,
    ) -> Result<cpb::ReactResponse, CodedError> {
        let refusal = cpb::ReactorRefusal {
            key: refusal_key(req, &self.name),
            refusal: Some(req.clone()),
        };
        self.effects.react_to_refusal(&refusal).await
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

#[cfg(test)]
#[path = "reactor.test.rs"]
mod tests;
