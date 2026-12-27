//! DefaultBuyIn: the scaffold of `BuyIn`'s implementation, bodies
//! written: an integration aggregate, which joins the table and the wallet.
//! The policies feed it its facts and send what follows its events; it
//! records what it is told.

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct DefaultBuyIn {
    pub state: BuyInState,
}

impl BuyIn for DefaultBuyIn {
    fn record_seat_requested(
        &self,
        fact: &RecordSeatRequested,
        _ctx: &Context,
    ) -> Result<RecordSeatRequestedEmits, Bug> {
        Ok(BuyInStarted {
            wallet: fact.wallet.clone(),
            cents: fact.cents,
            table: fact.table.clone(),
        }
        .into())
    }

    fn record_held(&self, fact: &RecordHeld, _ctx: &Context) -> Result<RecordHeldEmits, Bug> {
        Ok(BuyInHeld {
            wallet: self.state.wallet.clone(),
            cents: fact.cents,
            table: self.state.table.clone(),
        }
        .into())
    }

    fn record_hold_refused(
        &self,
        fact: &RecordHoldRefused,
        _ctx: &Context,
    ) -> Result<RecordHoldRefusedEmits, Bug> {
        Ok(BuyInFailed { short: fact.short }.into())
    }

    fn apply_buy_in_started(state: &mut Self, event: &BuyInStarted, _page: &PageContext<'_>) {
        state.state.started = true;
        state.state.wallet = event.wallet.clone();
        state.state.table = event.table.clone();
    }

    fn apply_buy_in_held(state: &mut Self, event: &BuyInHeld, _page: &PageContext<'_>) {
        state.state.held += event.cents;
    }

    fn apply_buy_in_failed(state: &mut Self, _event: &BuyInFailed, _page: &PageContext<'_>) {
        state.state.failed = true;
    }

    fn snapshot(&self) -> Option<BuyInState> {
        Some(self.state.clone())
    }

    fn restore(&mut self, state: BuyInState) -> Result<(), Report> {
        self.state = state;
        Ok(())
    }
}

impl DefaultBuyIn {
    pub fn held(&self) -> i64 {
        self.state.held
    }

    pub fn failed(&self) -> bool {
        self.state.failed
    }
}
