//! A generation of policies alone (decision 14.153): the policies of an
//! application split into one crate per aggregate, generated in a wiring
//! crate of their own, which depends on every aggregate's crate while none
//! of those depends on another. Each policy's two ends are references,
//! read from their own crates' public domain layers at the paths the
//! generation names; nothing of an aggregate, process manager or projector
//! is generated here, and nothing is skipped: an end the descriptor set
//! does not hold fails the generation.

use crate::error::{CodegenError, MarkupError, UseError};
use crate::model::{self, ALL_KINDS, Component, ComponentKind};

/// A wiring crate's whole generated layer, each file as source.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PolicyLayer {
    /// The wiring layer, for `crate::domain`: the layer's handler context
    /// and `Bug`, and per policy its interface, its markers
    /// (`<Policy>Sends`, `<Policy>RefusalSends`) and its refusal choices
    /// (`<Policy>Command`, `<Policy>Refusal`), every type of its ends named
    /// at its package's layer.
    pub domain: String,
    /// The module `adapters`: each policy's adapter over its
    /// implementation, `crate::default_<policy>::Default<Policy>` unless
    /// another is named, its ends named by their domain layers'
    /// `<Aggregate>Event` and `<Aggregate>Output`.
    pub adapters: String,
    /// Each policy's `register_<policy>(registry, implementation)` and
    /// `register(registry)`, over every policy's first implementation, with
    /// their generated descriptors.
    pub register: String,
}

/// The policies declared in `files`, and nothing else (decision 14.153):
/// [`PolicyLayer`]. Every aggregate and process manager the descriptor set
/// declares (in `files` or what they import) is a reference: its types are
/// read at its package's layer, which `domain` names (a package to the Rust
/// path of its public domain layer, `::approvals::domain`). Aggregates,
/// process managers and projectors in `files` are not generated, and draw
/// no warning.
///
/// Refused: two policies of one name, which the one wiring layer cannot
/// hold both of ([`UseError::PolicyNameTaken`]); a policy whose target or
/// source no aggregate or process manager of the descriptor set owns
/// ([`MarkupError::UnownedAggregate`]); an end whose package `domain` names
/// no path for ([`UseError::NoDomainPath`]).
pub fn policies(
    descriptor_set: &[u8],
    files: &[&str],
    domain: &[(&str, &str)],
    rules_version: &str,
) -> Result<PolicyLayer, CodegenError> {
    let declared = model::components(descriptor_set, files, ALL_KINDS)?;
    let pool = model::pool_components(descriptor_set)?;
    let policies: Vec<&Component> = (declared.iter())
        .filter(|c| c.kind == ComponentKind::Policy)
        .collect();
    one_of_each_name(&policies)?;
    for policy in &policies {
        owned_ends(policy, &pool)?;
    }
    let paths = crate::Paths::of(&[], domain);
    Ok(PolicyLayer {
        domain: crate::scaffold::wiring_layer(&policies, &pool, &paths)?,
        adapters: crate::scaffold::wiring_adapters(&policies, &pool, &paths, files)?,
        register: crate::register::policies(descriptor_set, files, rules_version)?,
    })
}

/// `policy`'s target and each of its sources owned by an aggregate or a
/// process manager of `pool`: refused, naming the first that is not.
fn owned_ends(policy: &Component, pool: &[Component]) -> Result<(), MarkupError> {
    policy.target(pool)?;
    match (policy.sources.iter()).find(|source| model::owner(pool, source).is_none()) {
        Some(aggregate) => Err(MarkupError::UnownedAggregate {
            policy: policy.anchor.full_name().to_string(),
            aggregate: aggregate.clone(),
        }),
        None => Ok(()),
    }
}

/// `policies` each of its own name: the wiring layer is one flat
/// `crate::domain`, so two policies of one name, from two packages, would
/// declare its items twice. Refused, naming the first two.
fn one_of_each_name(policies: &[&Component]) -> Result<(), UseError> {
    for (at, second) in policies.iter().enumerate() {
        if let Some(first) = policies[..at].iter().find(|p| p.name == second.name) {
            return Err(UseError::PolicyNameTaken {
                name: second.name.clone(),
                first: first.anchor.full_name().to_string(),
                second: second.anchor.full_name().to_string(),
            });
        }
    }
    Ok(())
}
