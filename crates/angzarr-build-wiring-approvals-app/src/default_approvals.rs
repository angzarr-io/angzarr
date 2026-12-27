//! DefaultApprovals: the scaffold of `Approvals`'s implementation,
//! bodies written: an approval records its slot, and what the scheduler
//! answered, its slot fired or its schedule refused.

use crate::domain::*;

/// The state the `apply_` methods fold: its domain type.
#[derive(Clone, Debug, Default)]
pub struct DefaultApprovals {
    pub state: ApprovalsState,
}

impl Approvals for DefaultApprovals {
    fn request_approval(
        &self,
        cmd: &RequestApproval,
        _ctx: &Context,
    ) -> Result<RequestApprovalEmits<Self>, Failed<Unrefusable>> {
        Ok(ApprovalRequested { slot: cmd.slot }.into())
    }

    fn record_fired(&self, fact: &RecordFired, _ctx: &Context) -> Result<RecordFiredEmits, Bug> {
        Ok(FireRecorded { slot: fact.slot }.into())
    }

    fn record_schedule_refused(
        &self,
        fact: &RecordScheduleRefused,
        _ctx: &Context,
    ) -> Result<RecordScheduleRefusedEmits, Bug> {
        Ok(ScheduleRefusalRecorded {
            reason: fact.reason.clone(),
        }
        .into())
    }

    fn apply_approval_requested(
        state: &mut Self,
        event: &ApprovalRequested,
        _page: &PageContext<'_>,
    ) {
        state.state.slot = event.slot;
    }

    fn apply_fire_recorded(state: &mut Self, _event: &FireRecorded, _page: &PageContext<'_>) {
        state.state.fired = true;
    }

    fn apply_schedule_refusal_recorded(
        state: &mut Self,
        event: &ScheduleRefusalRecorded,
        _page: &PageContext<'_>,
    ) {
        state.state.refused = event.reason.clone();
    }

    fn snapshot(&self) -> Option<ApprovalsState> {
        Some(self.state.clone())
    }

    fn restore(&mut self, state: ApprovalsState) -> Result<(), Report> {
        self.state = state;
        Ok(())
    }
}
