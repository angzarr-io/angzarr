//! DefaultWalletBuyInPolicy: the scaffold of `WalletBuyInPolicy`'s
//! implementation, bodies written: a held stake is recorded on the buy-in
//! it is held for. A fact is never refused, so it has no refusal callback.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultWalletBuyInPolicy;

impl WalletBuyInPolicy for DefaultWalletBuyInPolicy {
    fn held(
        &self,
        event: &Held,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<WalletBuyInPolicySends>, Bug> {
        let buy_in = BuyInRoot::of(Uuid {
            value: event.buy_in.clone().into(),
        });
        Ok(Outputs::new().send_to(buy_in, RecordHeld { cents: event.cents }))
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<WalletBuyInPolicySends>, Bug> {
        // Copies of a deleted stream are yours to erase.
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<WalletBuyInPolicySends>, Bug> {
        Ok(Outputs::new())
    }
}
