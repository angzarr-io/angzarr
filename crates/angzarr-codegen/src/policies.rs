//! A generation of policies alone (decision 14.153): the policies, and the
//! reactors, of an application split into one crate per aggregate, generated in a
//! wiring crate of their own, which depends on every aggregate's crate while none
//! of those depends on another. A reactor is generated as a policy is, and is one
//! wherever this says so. Each policy's two ends are references, read from their
//! own crates' public domain layers at the paths the generation names; nothing
//! of an aggregate or projector is generated here, and nothing is skipped: an
//! end the descriptor set does not hold fails the generation.

use crate::error::{CodegenError, MarkupError};
use crate::model::{self, Component};

/// A wiring crate's whole generated layer, each file as source.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PolicyLayer {
    /// The wiring layer, for `crate::domain`: the layer's handler context
    /// and `Bug`, and per policy its interface, its markers
    /// (`<Policy>Sends`) and its refusal choices
    /// (`<Policy>Command`, `<Policy>Refusal`), every type of its ends named
    /// at its package's layer.
    pub domain: String,
    /// The module `adapters`: each policy's adapter over its
    /// implementation, `crate::default_<policy>::Default<Policy>` unless
    /// another is named, its ends named by their domain layers'
    /// `<Aggregate>Event`.
    pub adapters: String,
    /// Each policy's `register_<policy>(registry, implementation)` and
    /// `register(registry)`, over every policy's first implementation, with
    /// their generated descriptors.
    pub register: String,
}

/// The policies and the reactors declared in `files`, and nothing else (decision
/// 14.153): [`PolicyLayer`]. Every aggregate the descriptor set declares (in `files` or
/// what they import) is a reference: its types are read at its package's layer,
/// which `domain` names (a package to the Rust path of its public domain layer,
/// `::approvals::domain`). Aggregates and projectors in `files` are not
/// generated, and draw no warning; nor is one named in `by_hand`, which its author
/// writes on the runtime's own traits.
///
/// Refused: two policies of one name, which the one wiring layer cannot
/// hold both of ([`crate::UseError::PolicyNameTaken`]); a policy following
/// an event that no aggregate of the descriptor set emits
/// ([`MarkupError::EventWithoutSource`]); an end whose package `domain` names
/// no path for ([`crate::UseError::NoDomainPath`]).
pub fn policies(
    descriptor_set: &[u8],
    files: &[&str],
    domain: &[(&str, &str)],
    by_hand: &[&str],
    rules_version: &str,
) -> Result<PolicyLayer, CodegenError> {
    let declared = model::components(descriptor_set, files)?;
    let pool = model::pool_components(descriptor_set)?;
    let generated = |c: &&Component| c.is_wired() && !by_hand.contains(&c.component_name.as_str());
    let policies: Vec<&Component> = declared.iter().filter(generated).collect();
    crate::scaffold::one_component_of_each_name(&policies)?;
    for policy in &policies {
        owned_ends(policy)?;
    }
    let paths = crate::Paths::of(&[], domain)?;
    Ok(PolicyLayer {
        domain: crate::scaffold::wiring_layer(&policies, &pool, &paths)?,
        adapters: crate::scaffold::wiring_adapters(&policies, &pool, &paths, files)?,
        register: crate::register::policies(descriptor_set, files, by_hand, rules_version)?,
    })
}

/// Each event `policy` follows emitted by an aggregate of the descriptor set:
/// refused at the first that is not.
fn owned_ends(policy: &Component) -> Result<(), MarkupError> {
    match policy.elsewhere.first() {
        Some(event) => Err(MarkupError::EventWithoutSource {
            component: policy.marker.full_name().to_string(),
            event: event.full_name().to_string(),
        }),
        None => Ok(()),
    }
}
