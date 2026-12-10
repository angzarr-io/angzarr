//! LampStateImpl: the smallest aggregate. Its command cannot refuse, and it
//! keeps its interface's `snapshot` and `restore`, so it takes no snapshots.

use crate::domain::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LampStateImpl {
    pub on: bool,
}

impl LampStateInterface for LampStateImpl {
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
#[path = "lamp_state_impl.test.rs"]
mod tests;
