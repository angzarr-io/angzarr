//! BuyInStateImpl: the scaffold of `BuyInState`'s implementation, bodies written.

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct BuyInStateImpl {
    pub state: crate::wire::BuyInState,
}

impl BuyInStateInterface for BuyInStateImpl {
    fn start_buy_in(
        &self,
        cmd: &StartBuyIn,
        _ctx: &Context,
    ) -> Result<StartBuyInEmits<Self>, Failed<BuyInRefused>> {
        Ok(BuyInStarted {
            wallet: cmd.wallet.clone(),
            cents: cmd.cents,
        }
        .into())
    }

    fn record_held(
        &self,
        cmd: &RecordHeld,
        _ctx: &Context,
    ) -> Result<RecordHeldEmits<Self>, Failed<BuyInRefused>> {
        Ok(BuyInHeld { cents: cmd.cents }.into())
    }

    fn hold_lost(&self, fact: &HoldLost, _ctx: &Context) -> Result<HoldLostEmits, Bug> {
        Ok(BuyInFailed { short: fact.short }.into())
    }

    fn apply_buy_in_started(state: &mut Self, _event: &BuyInStarted) {
        state.state.started = true;
    }

    fn apply_buy_in_held(state: &mut Self, event: &BuyInHeld) {
        state.state.held += event.cents;
    }

    fn apply_buy_in_failed(state: &mut Self, _event: &BuyInFailed) {
        state.state.failed = true;
    }
}

impl BuyInStateImpl {
    pub fn held(&self) -> i64 {
        self.state.held
    }

    pub fn failed(&self) -> bool {
        self.state.failed
    }
}
