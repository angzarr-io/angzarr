//! DefaultSlotRenewer: an approval that fired at the last slot, 9, is renewed at
//! the slot after it, which is no slot: the scheduler refuses it, and the
//! refusal is recorded back on the approval.

use angzarr_build_wiring_approvals_app::domain::{
    ApprovalsCompensations as _, FireRecorded, RecordScheduleRefused,
};
use angzarr_build_wiring_scheduler_app::domain::{SchedulerOutputs as _, SchedulerRoot};

use crate::domain::*;

const LAST: i32 = 9;

#[derive(Clone, Debug, Default)]
pub struct DefaultSlotRenewer;

impl SlotRenewer for DefaultSlotRenewer {
    async fn fire_recorded_verdict(
        &self,
        event: &FireRecorded,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<SlotRenewerSends>>, Bug> {
        Ok(match event.slot {
            LAST => Verdict::Deliver,
            _ => Verdict::Skip(Outputs::new()),
        })
    }

    async fn fire_recorded(
        &self,
        event: &FireRecorded,
        ctx: &ReactorContext,
    ) -> Result<Outputs<SlotRenewerSends>, Bug> {
        let scheduler = SchedulerRoot::of(ctx.source_root().clone());
        let slot = (event.slot + 1) % (LAST + 1);
        Ok(Outputs::new().schedule(scheduler).slot(slot).send())
    }

    async fn refused_verdict(
        &self,
        _command: SlotRenewerCommand,
        _refusal: SlotRenewerRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Option<RecordScheduleRefused>>, Bug> {
        Ok(Verdict::Deliver)
    }

    async fn refused(
        &self,
        _command: SlotRenewerCommand,
        refusal: SlotRenewerRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Option<RecordScheduleRefused>, Bug> {
        let SlotRenewerRefusal::ScheduleRefused(refused) = refusal;
        Ok(Compensation::new()
            .record_schedule_refused()
            .reason(refused.reason)
            .send()?)
    }
}
