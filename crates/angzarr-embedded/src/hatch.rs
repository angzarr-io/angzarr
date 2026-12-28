//! The escape hatch: a component written by hand, on its service's
//! generated trait, registered by the name its proto gives it.
//!
//! The proto is the only place a declaration lives (ruling R9). A
//! component generated from it is registered as generated; one written by
//! hand (an [`Aggregate`](super::Aggregate) and its router handlers,
//! a `cpb::PolicyService` or `cpb::ProjectorService`) takes its
//! declarations from its generated descriptor, found by its component name
//! in the table that angzarr-build generates, `descriptors` ([`GeneratedDescriptors`]):
//! its kind, rules version, commands' `emits` and `refuses`, a policy's
//! sources and `sends`, a projector's sources. What the
//! Rust says of itself is not read. Nothing narrows the hatch at compile
//! time; the kernel's run-time checks (UNDECLARED_EVENT, UNDECLARED_REFUSAL,
//! UNDECLARED_OUTPUT) hold it to that descriptor.
//!
//! - an aggregate: [`Registry::register`](super::Registry::register),
//!   or, untyped, [`Registry::command_handler`](super::Registry::command_handler);
//! - a policy: [`Registry::described_policy`](super::Registry::described_policy);
//! - a projector: [`Registry::described_projector`](super::Registry::described_projector);
//! - an ingester: [`Registry::described_ingester`](super::Registry::described_ingester).
//!
//! A service's calls are not `async fn`s: each takes its request and the
//! time its caller leaves it, and answers a boxed future that may borrow
//! both the component and the request, so the lifetimes are written out. A
//! projector counting what it is handed, whole:
//!
//! ```
//! use std::sync::atomic::{AtomicUsize, Ordering};
//!
//! use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
//! use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor, ProjectorDescriptor};
//! use angzarr_embedded::{BoxFuture, CodedError, Deadline, ProjectorService, Registry};
//!
//! #[derive(Default)]
//! struct Counter {
//!     events: AtomicUsize,
//! }
//!
//! impl ProjectorService for Counter {
//!     fn project<'a>(
//!         &'a self,
//!         request: &'a ProjectRequest,
//!         _deadline: Deadline,
//!     ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
//!         Box::pin(async move {
//!             let book = request.events.as_ref();
//!             let handed = book.map_or(0, |book| book.pages.len());
//!             self.events.fetch_add(handed, Ordering::Relaxed);
//!             Ok(ProjectResponse::default())
//!         })
//!     }
//! }
//!
//! // An application reads it from its generated table (`GeneratedDescriptors`).
//! let descriptor = ComponentDescriptor {
//!     name: "projector-account-counter".to_string(),
//!     rules_version: "v1".to_string(),
//!     kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
//!         input_aggregates: vec!["account".to_string()],
//!         ..ProjectorDescriptor::default()
//!     })),
//! };
//! let mut registry = Registry::new();
//! registry.described_projector(descriptor, Counter::default())?;
//! # Ok::<(), angzarr_embedded::Misconfigured>(())
//! ```
//!
//! The calls a service gives a default are those the spec asks of some
//! components alone (a policy's refusal
//! callback): one that has to answer such a call and leaves it out is a bug
//! naming the call, found when it is first asked.

use std::sync::Arc;

use angzarr_ports::BoxFuture;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, ComponentKind, IngesterDescriptor, PolicyDescriptor,
    ProjectorDescriptor,
};
use angzarr_router::cpb::{ProjectRequest, ProjectResponse, ProjectorService};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use prost::Message;

use super::misconfigured::{kind_of, validate_descriptor, Misconfigured};

/// angzarr-build's generated descriptors (`descriptors::DESCRIPTORS` of the
/// crate's generated code: each component's `ComponentDescriptor`, encoded, by its
/// component name), read by name.
pub trait GeneratedDescriptors {
    /// `component`'s descriptor. Refused for a name the table does not
    /// hold ([`Misconfigured::UnknownComponent`]) and for bytes that are no
    /// descriptor ([`Misconfigured::DescriptorUndecodable`]).
    fn descriptor(&self, component: &str) -> Result<ComponentDescriptor, Misconfigured>;
}

impl GeneratedDescriptors for [(&str, &[u8])] {
    fn descriptor(&self, component: &str) -> Result<ComponentDescriptor, Misconfigured> {
        let (_, bytes) = self
            .iter()
            .find(|(name, _)| *name == component)
            .ok_or_else(|| Misconfigured::UnknownComponent {
                component: component.to_string(),
            })?;
        ComponentDescriptor::decode(*bytes).map_err(|error| Misconfigured::DescriptorUndecodable {
            component: component.to_string(),
            ext_err_txt: error.to_string(),
        })
    }
}

/// `descriptor`, held to the coordinator's rules, when it is of
/// `expected`'s kind.
pub(crate) fn of_kind(
    descriptor: &ComponentDescriptor,
    expected: ComponentKind,
) -> Result<(), Misconfigured> {
    validate_descriptor(descriptor)?;
    let kind = kind_of(descriptor);
    if kind == expected {
        return Ok(());
    }
    Err(Misconfigured::DescriptorNoKind {
        component: descriptor.name.clone(),
    })
}

/// What `descriptor`, a policy's, declares: refused for one of another
/// kind, or one the coordinator's rules refuse.
pub(crate) fn policy_of(
    descriptor: &ComponentDescriptor,
) -> Result<PolicyDescriptor, Misconfigured> {
    of_kind(descriptor, ComponentKind::Policy)?;
    let Some(component_descriptor::Kind::Policy(declared)) = &descriptor.kind else {
        unreachable!("of_kind passed a policy's descriptor");
    };
    Ok(declared.clone())
}

/// What `descriptor`, a projector's, declares, as [`policy_of`].
pub(crate) fn projector_of(
    descriptor: &ComponentDescriptor,
) -> Result<ProjectorDescriptor, Misconfigured> {
    of_kind(descriptor, ComponentKind::Projector)?;
    let Some(component_descriptor::Kind::Projector(declared)) = &descriptor.kind else {
        unreachable!("of_kind passed a projector's descriptor");
    };
    Ok(declared.clone())
}

/// A projector as a runtime runs it: its component name and the service it
/// serves (its generated trait, so one in this process and one in another
/// are held alike). A clone is the same projector.
#[derive(Clone)]
pub struct Projector {
    name: String,
    service: Arc<dyn ProjectorService>,
}

impl Projector {
    /// The projector `name`.
    pub fn new(name: impl Into<String>, service: impl ProjectorService + 'static) -> Projector {
        let name = name.into();
        let of = name.clone();
        Projector {
            name,
            service: Arc::new(Unpublished { of, service }),
        }
    }

    /// Its component name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Its service.
    pub(crate) fn service(&self) -> &Arc<dyn ProjectorService> {
        &self.service
    }
}

/// A projector of name `of`, whose answers are held to what is done with them:
/// nothing here publishes, so a message it answers to be published is its bug,
/// INTERNAL `ANGZARR_REASON_UNDECLARED_OUTPUT` naming its type, and never
/// dropped without a word.
struct Unpublished<P> {
    of: String,
    service: P,
}

impl<P: ProjectorService> ProjectorService for Unpublished<P> {
    fn project<'a>(
        &'a self,
        req: &'a ProjectRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        use angzarr_proto::v1::{reason_args as args, AngzarrReason};
        Box::pin(async move {
            let answer = self.service.project(req, deadline).await?;
            let Some(message) = answer.publish.first() else {
                return Ok(answer);
            };
            let output_type = super::payload::type_name(&message.type_url).to_string();
            let named = [
                (args::COMPONENT.to_string(), self.of.clone()),
                (args::OUTPUT_TYPE.to_string(), output_type),
            ];
            Err(super::route::spec_coded(
                AngzarrReason::UndeclaredOutput,
                named,
            ))
        })
    }
}

/// What `descriptor`, an ingester's, declares (decision 14.173): refused
/// for one of another kind, or one the coordinator's rules refuse.
pub(crate) fn ingester_of(
    descriptor: &ComponentDescriptor,
) -> Result<IngesterDescriptor, Misconfigured> {
    of_kind(descriptor, ComponentKind::Ingester)?;
    let Some(component_descriptor::Kind::Ingester(declared)) = &descriptor.kind else {
        unreachable!("of_kind passed an ingester's descriptor");
    };
    Ok(declared.clone())
}

#[cfg(test)]
#[path = "hatch.test.rs"]
mod tests;
