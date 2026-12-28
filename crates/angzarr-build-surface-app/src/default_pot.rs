//! DefaultPot: a STRICT stake beside an AGGREGATE_HANDLES settle, which is
//! handed its window and answers through it.

use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultPot {
    pub cents: i64,
}

impl Pot for DefaultPot {
    fn stake(&self, cmd: &Stake, _ctx: &Context) -> Result<StakeEmits<Self>, Failed<Unrefusable>> {
        Ok(Staked {
            cents: cmd.cents,
            window: 0,
        }
        .into())
    }

    /// A stake of nothing, naming how many events its window held.
    fn settle(
        &self,
        _cmd: &Settle,
        window: Window<PotEvent>,
        _ctx: &Context,
    ) -> Result<Resolved<SettleEmits<Self>>, Failed<Unrefusable>> {
        let seen = u32::try_from(window.events().len()).unwrap_or(u32::MAX);
        Ok(window.resolve(
            Staked {
                cents: 0,
                window: seen,
            }
            .into(),
        ))
    }

    fn apply_staked(state: &mut Self, event: &Staked, _page: &PageContext<'_>) {
        state.cents += event.cents;
    }
}

#[cfg(test)]
#[path = "default_pot.test.rs"]
mod tests;
