//! DefaultSchedulerApprovalsPolicy: a slot fired is recorded on the
//! approval of the same root, a fact of the other crate's aggregate.

use angzarr_build_wiring_approvals_app::domain::{ApprovalsOutputs as _, ApprovalsRoot};
use angzarr_build_wiring_scheduler_app::domain::Fired;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultSchedulerApprovalsPolicy;

impl SchedulerApprovalsPolicy for DefaultSchedulerApprovalsPolicy {
    fn fired(
        &self,
        event: &Fired,
        ctx: &PolicyContext,
    ) -> Result<Outputs<SchedulerApprovalsPolicySends>, Bug> {
        let approval = ApprovalsRoot::of(ctx.source_root().clone());
        Ok(Outputs::new()
            .record_fired(approval)
            .slot(event.slot)
            .send())
    }
}
