//! The kinds fixture on angzarr-embedded: its wire types, domain layer,
//! adapters and register() generated, its components the scaffold's
//! interfaces and implementations, bodies written, and one projector
//! written by hand.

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

pub mod audit_state_impl;
pub mod hand_written;
pub mod ledger_audit_policy_impl;
pub mod ledger_state_impl;
pub mod ledger_view_impl;

/// The application's registration: the generated components, then the
/// projector written by hand, through angzarr-embedded's public API only.
pub fn register_all(
    registry: &mut angzarr_embedded::Registry,
) -> Result<(), angzarr_embedded::Misconfigured> {
    register(registry)?;
    registry.projector_handler(&["ledger"], hand_written::Tally)?;
    Ok(())
}

/// The same application with the generated policy swapped for the one
/// written by hand, registered by the generated one's name: its name,
/// sources, target and sends are its generated descriptor's. The generated
/// components registered one by one, then the hand-written ones.
pub fn register_swapped(
    registry: &mut angzarr_embedded::Registry,
) -> Result<(), angzarr_embedded::Misconfigured> {
    use angzarr_embedded::GeneratedDescriptors as _;
    let ledger_audit = descriptors::DESCRIPTORS.descriptor(names::LEDGERAUDITPOLICY)?;
    registry
        .aggregate::<adapters::LedgerState>(adapters::LedgerState::default)?
        .aggregate::<adapters::AuditState>(adapters::AuditState::default)?
        .projector(adapters::LedgerView::default())?
        .described_policy(ledger_audit, hand_written::ledger_audit())?
        .projector_handler(&["ledger"], hand_written::Tally)?;
    Ok(())
}
