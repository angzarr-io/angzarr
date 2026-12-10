//! WalletStateImpl: the scaffold of `WalletState`'s implementation, bodies written.

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct WalletStateImpl {
    pub state: crate::wire::WalletState,
}

impl WalletStateInterface for WalletStateImpl {
    fn deposit(
        &self,
        cmd: &Deposit,
        _ctx: &Context,
    ) -> Result<DepositEmits<Self>, Failed<DepositRefused>> {
        Ok(Deposited { cents: cmd.cents }.into())
    }

    fn hold(
        &self,
        cmd: &Hold,
        _ctx: &Context,
    ) -> Result<HoldEmits<Self>, Failed<InsufficientFunds>> {
        let available = self.state.balance - self.state.held;
        if cmd.cents > available {
            return Err(InsufficientFunds {
                short: cmd.cents - available,
            }
            .into());
        }
        Ok(Held {
            cents: cmd.cents,
            buy_in: cmd.buy_in.clone(),
        }
        .into())
    }

    fn record_buy_in_refused(
        &self,
        fact: &RecordBuyInRefused,
        _ctx: &Context,
    ) -> Result<RecordBuyInRefusedEmits, Bug> {
        Ok(BuyInRefusalRecorded {
            reason: fact.reason.clone(),
        }
        .into())
    }

    fn apply_buy_in_refusal_recorded(_state: &mut Self, _event: &BuyInRefusalRecorded) {}

    fn apply_deposited(state: &mut Self, event: &Deposited) {
        state.state.balance += event.cents;
    }

    fn apply_held(state: &mut Self, event: &Held) {
        state.state.held += event.cents;
    }
}

impl WalletStateImpl {
    pub fn balance(&self) -> i64 {
        self.state.balance
    }

    pub fn held(&self) -> i64 {
        self.state.held
    }
}
