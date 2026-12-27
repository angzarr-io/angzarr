//! DefaultWallet: the scaffold of `Wallet`'s implementation, bodies written.

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct DefaultWallet {
    pub state: WalletState,
}

impl Wallet for DefaultWallet {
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

    fn capture_held(&self, fact: &CaptureHeld, _ctx: &Context) -> Result<CaptureHeldEmits, Bug> {
        Ok(Captured {
            cents: fact.cents,
            table: fact.table.clone(),
        }
        .into())
    }

    fn refund_captured(
        &self,
        fact: &RefundCaptured,
        _ctx: &Context,
    ) -> Result<RefundCapturedEmits, Bug> {
        Ok(Refunded { cents: fact.cents }.into())
    }

    fn apply_deposited(state: &mut Self, event: &Deposited, _page: &PageContext<'_>) {
        state.state.balance += event.cents;
    }

    fn apply_held(state: &mut Self, event: &Held, _page: &PageContext<'_>) {
        state.state.held += event.cents;
    }

    fn apply_captured(state: &mut Self, event: &Captured, _page: &PageContext<'_>) {
        state.state.balance -= event.cents;
        state.state.held -= event.cents;
    }

    fn apply_refunded(state: &mut Self, event: &Refunded, _page: &PageContext<'_>) {
        state.state.balance += event.cents;
    }

    fn snapshot(&self) -> Option<WalletState> {
        Some(self.state.clone())
    }

    fn restore(&mut self, state: WalletState) -> Result<(), Report> {
        self.state = state;
        Ok(())
    }
}

impl DefaultWallet {
    pub fn balance(&self) -> i64 {
        self.state.balance
    }

    pub fn held(&self) -> i64 {
        self.state.held
    }
}
