//! DefaultApprovalsSchedulerPolicy: an approval requested schedules its
//! slot on the scheduler's stream of the approval's root; a refused
//! Schedule is recorded back on the approval, its compensation a fact of the
//! other crate's aggregate.

use angzarr_build_wiring_approvals_app::domain::{
    ApprovalRequested, ApprovalsCompensations as _, RecordScheduleRefused,
};
use angzarr_build_wiring_scheduler_app::domain::{SchedulerOutputs as _, SchedulerRoot};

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
        Ok(Outputs::new().schedule(scheduler).slot(event.slot).send())
    }

    fn refused(
        &self,
        _command: ApprovalsSchedulerPolicyCommand,
        refusal: ApprovalsSchedulerPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<RecordScheduleRefused>, Bug> {
        let ApprovalsSchedulerPolicyRefusal::ScheduleRefused(refused) = refusal;
        Ok(Compensation::new()
            .record_schedule_refused()
            .reason(refused.reason)
            .send()?)
    }
}
