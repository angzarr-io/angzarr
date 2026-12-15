//! The kinds fixture on angzarr-embedded: its wire types, domain layer,
//! adapters and register() generated, its components the scaffold's
//! interfaces and implementations, bodies written; and a policy and a
//! projector written by hand, registered in place of the generated ones by
//! their generated descriptors.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/kinds.v1.rs"));
}
pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/kinds.v1.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
/// Each component's generated ComponentDescriptor, by its name: what a
/// component written by hand registers by.
pub mod descriptors {
    include!(concat!(env!("OUT_DIR"), "/angzarr-descriptors.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));
/// Each component's name in the application, as the generator gives it
/// (`angzarr_build::component_names`).
pub mod names {
    include!(concat!(env!("OUT_DIR"), "/names.rs"));
}

pub mod default_audit;
pub mod default_ledger;
pub mod default_ledger_audit_policy;
pub mod default_ledger_view;
pub mod default_tally;
pub mod hand_written;

/// The application's registration: the generated components, through
/// angzarr-embedded's public API only.
pub fn register_all(
    registry: &mut angzarr_embedded::Registry,
) -> Result<(), angzarr_embedded::Misconfigured> {
    register(registry)
}

/// The same application with the generated policy and tally swapped for
/// ones written by hand, each registered by the generated one's
/// descriptor, found by its name: its name, sources (and a policy's target
/// and sends) are the descriptor's. The generated components registered
/// one by one, each by its own descriptor, then the hand-written ones.
pub fn register_swapped(
    registry: &mut angzarr_embedded::Registry,
) -> Result<(), angzarr_embedded::Misconfigured> {
    use angzarr_embedded::GeneratedDescriptors as _;
    let described = |name: &str| descriptors::DESCRIPTORS.descriptor(name);
    registry
        .aggregate::<adapters::Ledger>(described(names::LEDGERSTATE)?, <adapters::Ledger>::default)?
        .aggregate::<adapters::Audit>(described(names::AUDITSTATE)?, <adapters::Audit>::default)?
        .projector(
            described(names::LEDGERVIEW)?,
            <adapters::LedgerView>::default(),
        )?
        .described_policy(
            described(names::LEDGERAUDITPOLICY)?,
            hand_written::ledger_audit(),
        )?
        .described_projector(described(names::TALLY)?, hand_written::Tally)?;
    Ok(())
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
