//! DefaultApprovalsSchedulerPolicy: an approval requested schedules its
//! slot on the scheduler's stream of the approval's root; a refused
//! Schedule is recorded back on the approval, a compensation to the other
//! crate's aggregate.

use angzarr_build_wiring_approvals_app::domain::{
    ApprovalRequested, ApprovalsRoot, RecordScheduleRefused,
};
use angzarr_build_wiring_scheduler_app::domain::{Schedule, SchedulerRoot};

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultApprovalsSchedulerPolicy;

impl ApprovalsSchedulerPolicy for DefaultApprovalsSchedulerPolicy {
    fn approval_requested(
        &self,
        event: &ApprovalRequested,
        ctx: &PolicyContext,
    ) -> Result<Outputs<ApprovalsSchedulerPolicySends>, Bug> {
        let scheduler = SchedulerRoot::of(ctx.source_root().clone());
        Ok(Outputs::new().send_to(scheduler, Schedule { slot: event.slot }))
    }

    fn refused(
        &self,
        _command: ApprovalsSchedulerPolicyCommand,
        refusal: ApprovalsSchedulerPolicyRefusal,
        ctx: &Refused,
    ) -> Result<Outputs<ApprovalsSchedulerPolicySends>, Bug> {
        let ApprovalsSchedulerPolicyRefusal::ScheduleRefused(refused) = refusal else {
            // It sends no command expecting a sequence, so none moves.
            return Err(Bug::new("target-moved-unexpected"));
        };
        let approval = ApprovalsRoot::of(ctx.source_root());
        Ok(Outputs::new().send_to(
            approval,
            RecordScheduleRefused {
                reason: refused.reason,
            },
        ))
    }
}
