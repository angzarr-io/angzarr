//! DefaultLamp: the smallest aggregate. Its command cannot refuse, and it
//! keeps its interface's `snapshot` and `restore`, so it takes no snapshots.

use crate::domain::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultLamp {
    pub on: bool,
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

    fn apply_switched_on(state: &mut Self, _event: &SwitchedOn) {
        state.on = true;
    }
}

#[cfg(test)]
#[path = "default_lamp.test.rs"]
mod tests;
