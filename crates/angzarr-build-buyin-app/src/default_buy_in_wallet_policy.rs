//! DefaultBuyInWalletPolicy: the scaffold of `BuyInWalletPolicy`'s implementation,
//! bodies written: a buy-in holding its stake has the wallet it names capture
//! it. Its source is a process manager's stream; a fact is never refused, so
//! it has no refusal callback.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultBuyInWalletPolicy;

impl BuyInWalletPolicy for DefaultBuyInWalletPolicy {
    fn buy_in_held(
        &self,
        event: &BuyInHeld,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let wallet = WalletRoot::of(Uuid {
            value: event.wallet.clone().into(),
        });
        let capture = CaptureHeld {
            cents: event.cents,
            table: event.table.clone(),
        };
        Ok(Outputs::new().send_to(wallet, capture))
    }
}
