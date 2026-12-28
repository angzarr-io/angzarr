//! The kinds fixture on angzarr-embedded: its wire types, domain layer,
//! adapters and `Components` generated, its components the scaffold's
//! interfaces and implementations, bodies written; and a policy and a
//! projector written by hand, registered in place of the generated ones by
//! their generated descriptors.

angzarr_embedded::include_generated!();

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
    registry.with(Components {
        audit: default_audit::DefaultAudit,
        ledger: default_ledger::DefaultLedger,
        ledger_audit_policy: default_ledger_audit_policy::DefaultLedgerAuditPolicy,
        ledger_view: default_ledger_view::DefaultLedgerView::default(),
        tally: default_tally::DefaultTally,
    })?;
    Ok(())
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
        .aggregate::<adapters::Ledger>(described("ledger")?, <adapters::Ledger>::default)?
        .aggregate::<adapters::Audit>(described("audit")?, <adapters::Audit>::default)?
        .projector(
            described("projector-ledger-view")?,
            <adapters::LedgerView>::default(),
        )?
        .described_policy(
            described("policy-ledger-audit")?,
            hand_written::ledger_audit(),
        )?
        .described_projector(described("projector-tally")?, hand_written::Tally)?;
    Ok(())
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
