//! DefaultLedgerAuditPolicy: the first implementation of `LedgerAuditPolicy`, the generated domain layer's
//! interface, written once by `angzarr scaffold rust` and yours from then on:
//! `--missing` adds the required methods it lacks, each `todo!()`.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultLedgerAuditPolicy;

impl LedgerAuditPolicy for DefaultLedgerAuditPolicy {
    /// Audits the ledger's root.
    fn noted(
        &self,
        _event: &Noted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<LedgerAuditPolicySends>, Bug> {
        let audit = AuditRoot::of(ctx.source_root().clone());
        Ok(Outputs::new().send_to(audit, RunAudit {}))
    }

    /// A refused RunAudit is the ledger's Arrived, to the ledger it came
    /// from; the refusal, the choice of RunAudit's two types, is printed as
    /// it is handed over.
    fn refused(
        &self,
        _command: LedgerAuditPolicyCommand,
        refusal: LedgerAuditPolicyRefusal,
        ctx: &Refused,
    ) -> Result<Outputs<LedgerAuditPolicyRefusalSends>, Bug> {
        println!("audit refused: {refusal:?}");
        let ledger = LedgerRoot::of(ctx.source_root());
        Ok(Outputs::new().send_to(ledger, Arrived {}))
    }
}
