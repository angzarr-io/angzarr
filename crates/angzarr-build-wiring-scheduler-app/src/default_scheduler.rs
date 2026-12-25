//! DefaultScheduler: the scaffold of `Scheduler`'s implementation,
//! bodies written: a slot is scheduled and fires at once; slot 0 is no
//! slot, refused.

use crate::domain::*;

/// The state the `apply_` methods fold: its domain type.
#[derive(Clone, Debug, Default)]
pub struct DefaultScheduler {
    pub state: SchedulerState,
}

impl Scheduler for DefaultScheduler {
    fn schedule(
        &self,
        cmd: &Schedule,
        _ctx: &Context,
    ) -> Result<ScheduleEmits<Self>, Failed<ScheduleRefused>> {
        if cmd.slot == 0 {
            return Err(ScheduleRefused {
                reason: "no slot".to_string(),
            }
            .into());
        }
        Ok(ScheduleEmits::Each(vec![
            Scheduled { slot: cmd.slot }.into(),
            Fired { slot: cmd.slot }.into(),
        ]))
    }

    fn apply_scheduled(state: &mut Self, event: &Scheduled, _page: &PageContext<'_>) {
        state.state.slot = event.slot;
    }

    fn apply_fired(_state: &mut Self, _event: &Fired, _page: &PageContext<'_>) {}

    fn snapshot(&self) -> Option<SchedulerState> {
        Some(self.state.clone())
    }

    fn restore(&mut self, state: SchedulerState) -> Result<(), Report> {
        self.state = state;
        Ok(())
    }
}
