//! DefaultAudit: the first implementation of `Audit`, the generated domain layer's
//! interface, written once by `angzarr scaffold components` and yours from then on:
//! `--missing` adds the functions it lacks. One that is not written yet warns when
//! it is built, and fails when it is run.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultAudit;

impl Audit for DefaultAudit {
    /// Audits every root but 2, which it refuses with one of its two
    /// refusal types: the policy that sent it translates the refusal.
    fn run_audit(
        &self,
        _cmd: &RunAudit,
        ctx: &Context,
    ) -> Result<RunAuditEmits<Self>, Failed<RunAuditRefuses>> {
        let root = ctx
            .command
            .cover
            .as_ref()
            .and_then(|cover| cover.root.as_ref())
            .map(|root| root.value.to_vec());
        if root == Some(vec![2; 16]) {
            return Err(Failed::rejected(RunAuditRefuses::from(Unreasoned {
                reason: Tone::Loud,
            })));
        }
        Ok(Audited {}.into())
    }

    fn apply_audited(_state: &mut Self, _event: &Audited, _page: &PageContext<'_>) {}
}
