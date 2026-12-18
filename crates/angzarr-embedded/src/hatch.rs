//! The escape hatch: a component written by hand, on the untyped kernel
//! traits, registered by the name its proto gives it.
//!
//! The proto is the only place a declaration lives (ruling R9). A
//! component generated from it is registered as generated; one written by
//! hand (an [`Aggregate`](super::Aggregate) and its router handlers,
//! angzarr-router's `PolicyComponent` or `ProjectorHandler`) takes its
//! declarations from its generated descriptor, found by its component name
//! in angzarr-build's `angzarr-descriptors.rs` table ([`GeneratedDescriptors`]):
//! its kind, rules version, commands' `emits` and `refuses`, a policy's
//! sources, output aggregate and `sends`, a projector's sources. What the
//! Rust says of itself is not read. Nothing narrows the hatch at compile
//! time; the kernel's run-time checks (UNDECLARED_EVENT, UNDECLARED_REFUSAL,
//! UNDECLARED_OUTPUT) hold it to that descriptor.
//!
//! - an aggregate or process manager: [`Registry::register`](super::Registry::register),
//!   or, untyped, [`Registry::command_handler`](super::Registry::command_handler);
//! - a policy: [`Registry::described_policy`](super::Registry::described_policy);
//! - a projector: [`Registry::described_projector`](super::Registry::described_projector);
//! - an ingester: [`Registry::described_ingester`](super::Registry::described_ingester).

use std::future::Future;

use angzarr_ports::MaybeSend;
use angzarr_proto::v1::{
    component_descriptor, ComponentDescriptor, ComponentKind, IngesterDescriptor,
    ProjectorDescriptor,
};
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::router::{PolicyComponent, ProjectorHandler};
use prost::Message;

use super::misconfigured::{kind_of, validate_descriptor, Misconfigured};

/// angzarr-build's generated descriptors (`angzarr-descriptors.rs`'s
/// `DESCRIPTORS`: each component's `ComponentDescriptor`, encoded, by its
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
    Err(Misconfigured::DescriptorOfAnotherKind {
        component: descriptor.name.clone(),
        kind: kind.as_str_name().to_string(),
        expected: expected.as_str_name().to_string(),
    })
}

/// A hand-written policy as its descriptor declares it: its name, input
/// aggregates and `sends` the descriptor's, its reactions its own.
pub(crate) struct DescribedPolicy<P> {
    name: String,
    input_aggregates: Vec<String>,
    sends: Vec<String>,
    policy: P,
}

impl<P> DescribedPolicy<P> {
    /// `policy` as `descriptor`, a policy's, declares it, with its output
    /// aggregate.
    pub(crate) fn new(
        descriptor: ComponentDescriptor,
        policy: P,
    ) -> Result<(DescribedPolicy<P>, String), Misconfigured> {
        of_kind(&descriptor, ComponentKind::Policy)?;
        let Some(component_descriptor::Kind::Policy(declared)) = descriptor.kind else {
            unreachable!("of_kind passed a policy's descriptor");
        };
        let described = DescribedPolicy {
            name: descriptor.name,
            input_aggregates: declared.input_aggregates,
            sends: declared.sends,
            policy,
        };
        Ok((described, declared.output_aggregate))
    }
}

impl<P: PolicyComponent> PolicyComponent for DescribedPolicy<P> {
    fn name(&self) -> &str {
        &self.name
    }

    fn input_aggregates(&self) -> &[String] {
        &self.input_aggregates
    }

    fn sends(&self) -> &[String] {
        &self.sends
    }

    fn react(
        &self,
        req: &cpb::ReactRequest,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend {
        self.policy.react(req)
    }

    fn react_to_refusal(
        &self,
        req: &angzarr_router::pb::RefusedCommand,
    ) -> impl Future<Output = Result<cpb::ReactResponse, CodedError>> + MaybeSend {
        self.policy.react_to_refusal(req)
    }
}

/// A hand-written projector as its descriptor declares it: its name the
/// descriptor's, its projection its own.
pub(crate) struct DescribedProjector<P> {
    name: String,
    projector: P,
}

impl<P> DescribedProjector<P> {
    /// `projector` as `descriptor`, a projector's, declares it, with what
    /// it declares: its sources and whether it accepts resequenced events.
    pub(crate) fn new(
        descriptor: ComponentDescriptor,
        projector: P,
    ) -> Result<(DescribedProjector<P>, ProjectorDescriptor), Misconfigured> {
        of_kind(&descriptor, ComponentKind::Projector)?;
        let Some(component_descriptor::Kind::Projector(declared)) = descriptor.kind else {
            unreachable!("of_kind passed a projector's descriptor");
        };
        let described = DescribedProjector {
            name: descriptor.name,
            projector,
        };
        Ok((described, declared))
    }
}

impl<P: ProjectorHandler> ProjectorHandler for DescribedProjector<P> {
    fn name(&self) -> &str {
        &self.name
    }

    fn dispatch(
        &self,
        req: &cpb::ProjectRequest,
    ) -> impl Future<Output = Result<cpb::ProjectResponse, CodedError>> + MaybeSend {
        self.projector.dispatch(req)
    }

    fn keeper(&self) -> Option<&dyn angzarr_router::router::PositionKeeper> {
        self.projector.keeper()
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
