//! DefaultBuyIn: the scaffold of `BuyInState`'s implementation, bodies written.
//! A process manager (decision 14.118): it handles the table's and the wallet's
//! events, records
//! its own and sends the wallet its Hold, and answers a refused Hold with its
//! failure and the compensation its sends lists.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

/// The state: what every handler reads and the `apply_` functions fold.
#[derive(Clone, Debug, Default)]
pub struct DefaultBuyIn {
    pub state: crate::wire::BuyInState,
}

impl DefaultBuyIn {
    /// The wallet its seat request named: where it sends.
    fn wallet(&self) -> WalletRoot {
        WalletRoot::of(Uuid {
            value: self.state.wallet.clone().into(),
        })
    }
}

impl BuyIn for DefaultBuyIn {
    /// A seat request starts the buy-in, which holds its stake on the wallet
    /// the request names.
    fn seat_requested(
        &self,
        event: &SeatRequested,
        ctx: &PolicyContext,
    ) -> Result<Managed<BuyInEvent, BuyInSends>, Bug> {
        let started = BuyInStarted {
            wallet: event.wallet.clone(),
            cents: event.cents,
            table: ctx.source_root().value.to_vec(),
        };
        let wallet = WalletRoot::of(Uuid {
            value: event.wallet.clone().into(),
        });
        Ok(Managed::new()
            .record(started)
            .send_to(wallet, Hold { cents: event.cents }))
    }

    fn held(
        &self,
        event: &Held,
        _ctx: &PolicyContext,
    ) -> Result<Managed<BuyInEvent, BuyInSends>, Bug> {
        Ok(Managed::new().record(BuyInHeld {
            wallet: self.state.wallet.clone(),
            cents: event.cents,
            table: self.state.table.clone(),
        }))
    }

    /// A refused Hold fails the buy-in, and the wallet records the refusal.
    fn refused(
        &self,
        command: BuyInCommand,
        refusal: BuyInRefusal,
        _ctx: &Refused,
    ) -> Result<Managed<BuyInEvent, BuyInSends>, Bug> {
        let BuyInCommand::Hold(_) = command;
        let BuyInRefusal::InsufficientFunds(InsufficientFunds { short }) = refusal else {
            // It sends no command expecting a sequence, so none moves.
            return Err(Bug::new("target-moved-unexpected"));
        };
        Ok(Managed::new()
            .record(BuyInFailed { short })
            .send_to(self.wallet(), RecordBuyInRefused { short }))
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
}

impl DefaultBuyIn {
    pub fn held(&self) -> i64 {
        self.state.held
    }

    pub fn failed(&self) -> bool {
        self.state.failed
    }
}

#[cfg(test)]
#[path = "default_buy_in.test.rs"]
mod tests;
