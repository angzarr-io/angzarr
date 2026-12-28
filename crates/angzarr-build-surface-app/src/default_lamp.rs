//! DefaultLamp: the smallest aggregate. Its command cannot refuse, and it
//! declares no state, so it takes no snapshots (decision 14.170).
//! It is aimed at a stream by its `Cover`, angzarr-proto's own type, and
//! it keeps where and when it was lit, read from the page it folds.

use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultLamp {
    pub on: bool,
    pub aimed_at: Option<angzarr_embedded::v1::Cover>,
    /// The sequence of the event that lit it, and when it was recorded.
    pub lit: Option<(u64, angzarr_embedded::Timestamp)>,
}

impl Lamp for DefaultLamp {
    fn switch_on(
        &self,
        _cmd: &SwitchOn,
        _ctx: &Context,
    ) -> Result<SwitchOnEmits<Self>, Failed<Unrefusable>> {
        Ok(match self.on {
            true => SwitchOnEmits::none(),
            false => SwitchedOn {}.into(),
        })
    }

    fn aim(&self, cmd: &Aim, _ctx: &Context) -> Result<AimEmits<Self>, Failed<Unrefusable>> {
        Ok(Aimed { at: cmd.at.clone() }.into())
    }

    fn warn(&self, cmd: &Warn, _ctx: &Context) -> Result<WarnEmits<Self>, Failed<LampDark>> {
        let severity = cmd.severity;
        match self.on {
            true => Ok(Warned { severity }.into()),
            false => Err(LampDark { severity }.into()),
        }
    }

    fn apply_switched_on(state: &mut Self, _event: &SwitchedOn, page: &PageContext<'_>) {
        state.on = true;
        let recorded_at = page.recorded_at();
        state.lit = recorded_at.map(|at| (page.sequence.sequence, at));
    }

    fn apply_aimed(state: &mut Self, event: &Aimed, _page: &PageContext<'_>) {
        state.aimed_at = Some(event.at.clone());
    }

    fn apply_warned(_state: &mut Self, _event: &Warned, _page: &PageContext<'_>) {}
}

#[cfg(test)]
#[path = "default_lamp.test.rs"]
mod tests;
