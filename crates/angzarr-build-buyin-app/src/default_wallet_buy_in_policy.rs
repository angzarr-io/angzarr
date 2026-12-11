//! DefaultWalletBuyInPolicy: the scaffold of `WalletBuyInPolicy`'s implementation,
//! bodies written. The buy-in's root is the one the Hold carried; a refused
//! RecordHeld is answered with RecordBuyInRefused.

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

    fn refused(
        &self,
        command: WalletBuyInPolicyCommand,
        refusal: WalletBuyInPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<WalletFact, Bug> {
        let WalletBuyInPolicyCommand::RecordHeld(_) = command;
        let WalletBuyInPolicyRefusal::BuyInRefused(refusal) = refusal;
        Ok(RecordBuyInRefused {
            reason: refusal.reason,
        }
        .into())
    }
}
