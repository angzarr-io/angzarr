//! A test's hand-built policy or projector registered as angzarr-build's
//! generated descriptor would declare it (ruling R9: the kernel reads a
//! component's declarations from its descriptor alone): the descriptor is
//! built from what the hand-built component says of itself, standing in for
//! the one its proto would generate.
use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
use angzarr_embedded::v1::{component_descriptor, ComponentDescriptor};
use angzarr_embedded::v1::{PolicyDescriptor, ProjectorDescriptor};
use angzarr_embedded::{Misconfigured, Registry};

/// The rules version a test component's descriptor carries.
const RULES: &str = "test";

/// Registering a hand-built test component by the descriptor it stands in
/// for.
pub(crate) trait Described {
    /// `table` as a policy, its name, sources, target and sends its own.
    fn dispatch_policy(&mut self, table: PolicyDispatch) -> Result<&mut Registry, Misconfigured>;

    /// `projector` as a projector of `sources`, its name its own.
    fn handler_projector(
        &mut self,
        sources: &[&str],
        projector: impl ProjectorService + Named + 'static,
    ) -> Result<&mut Registry, Misconfigured>;
}

/// What a hand-written projector's descriptor would say of it, were there
/// a proto to generate it from.
pub(crate) trait Named {
    fn name(&self) -> &str;

    /// Whether it keeps its own position (decision 14.172).
    fn keeps_position(&self) -> bool {
        false
    }
}

impl Described for Registry {
    fn dispatch_policy(&mut self, table: PolicyDispatch) -> Result<&mut Registry, Misconfigured> {
        let descriptor = ComponentDescriptor {
            name: table.name().to_string(),
            rules_version: RULES.to_string(),
            kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
                input_aggregates: table.input_aggregates().to_vec(),
                sends: table.sends().to_vec(),
                per_call: 0,
            })),
        };
        self.described_policy(descriptor, table)
    }

    fn handler_projector(
        &mut self,
        sources: &[&str],
        projector: impl ProjectorService + Named + 'static,
    ) -> Result<&mut Registry, Misconfigured> {
        let descriptor = ComponentDescriptor {
            name: projector.name().to_string(),
            rules_version: RULES.to_string(),
            kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                input_aggregates: sources.iter().map(|s| s.to_string()).collect(),
                accepts_resequenced: false,
                keeps_position: projector.keeps_position(),
                per_call: 0,
            })),
        };
        self.described_projector(descriptor, projector)
    }
}
