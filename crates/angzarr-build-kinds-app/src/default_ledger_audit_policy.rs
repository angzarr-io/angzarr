//! DefaultLedgerAuditPolicy: the first implementation of `LedgerAuditPolicy`, the generated domain layer's
//! interface, written once by `angzarr scaffold components` and yours from then on:
//! `--missing` adds the functions it lacks. One that is not written yet warns when
//! it is built, and fails when it is run.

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
        Ok(Outputs::new().run_audit(audit).send())
    }

    /// A refused RunAudit is compensated with the ledger's Arrived; the refusal, the choice of RunAudit's two types, is printed as
    /// it is handed over.
    fn refused(
        &self,
        _command: LedgerAuditPolicyCommand,
        refusal: LedgerAuditPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<Arrived>, Bug> {
        println!("audit refused: {refusal:?}");
        Ok(Compensation::new().arrived().send()?)
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<LedgerAuditPolicySends>, Bug> {
        // Copies of a deleted stream are yours to erase.
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<LedgerAuditPolicySends>, Bug> {
        Ok(Outputs::new())
    }
}
