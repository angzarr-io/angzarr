//! DefaultLamp: the smallest aggregate. Its command cannot refuse, and it
//! keeps its interface's `snapshot` and `restore`, so it takes no snapshots.
//! It is aimed at a stream by its `Cover`, angzarr-proto's own type.

use crate::domain::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultLamp {
    pub on: bool,
    pub aimed_at: Option<angzarr_embedded::v1::Cover>,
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

    fn apply_switched_on(state: &mut Self, _event: &SwitchedOn) {
        state.on = true;
    }

    fn apply_aimed(state: &mut Self, event: &Aimed) {
        state.aimed_at = Some(event.at.clone());
    }
}

#[cfg(test)]
#[path = "default_lamp.test.rs"]
mod tests;
