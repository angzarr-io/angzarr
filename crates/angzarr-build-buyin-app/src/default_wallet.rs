//! DefaultWallet: the scaffold of `WalletState`'s implementation, bodies written.

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct DefaultWallet {
    pub state: crate::wire::WalletState,
    /// The buy-in refusals it recorded.
    pub refusals: u32,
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
        Ok(Held { cents: cmd.cents }.into())
    }

    fn record_buy_in_refused(
        &self,
        fact: &RecordBuyInRefused,
        _ctx: &Context,
    ) -> Result<RecordBuyInRefusedEmits, Bug> {
        Ok(BuyInRefusalRecorded { short: fact.short }.into())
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

    fn apply_buy_in_refusal_recorded(
        state: &mut Self,
        _event: &BuyInRefusalRecorded,
        _page: &PageContext<'_>,
    ) {
        state.refusals += 1;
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
}

impl DefaultWallet {
    pub fn balance(&self) -> i64 {
        self.state.balance
    }

    pub fn held(&self) -> i64 {
        self.state.held
    }

    pub fn refusals(&self) -> u32 {
        self.refusals
    }
}
