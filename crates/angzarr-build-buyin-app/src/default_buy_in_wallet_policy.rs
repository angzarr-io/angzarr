//! DefaultBuyInWalletPolicy: the scaffold of `BuyInWalletPolicy`'s implementation,
//! its one `refused` callback over the Hold it sends and its refusal, bodies
//! written: a refused Hold is answered with HoldLost, to the buy-in it came from.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultBuyInWalletPolicy;

impl BuyInWalletPolicy for DefaultBuyInWalletPolicy {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let wallet = WalletRoot::of(Uuid {
            value: event.wallet.clone().into(),
        });
        let hold = Hold {
            cents: event.cents,
            buy_in: ctx.source_root().value.to_vec(),
        };
        Ok(Outputs::new().send_to(wallet, hold))
    }

    fn refused(
        &self,
        command: BuyInWalletPolicyCommand,
        refusal: BuyInWalletPolicyRefusal,
        ctx: &Refused,
    ) -> Result<Outputs<BuyInWalletPolicyRefusalSends>, Bug> {
        let BuyInWalletPolicyCommand::Hold(_) = command;
        let BuyInWalletPolicyRefusal::InsufficientFunds(refusal) = refusal;
        let buy_in = BuyInRoot::of(ctx.source_root());
        let lost = HoldLost {
            short: refusal.short,
        };
        Ok(Outputs::new().send_to(buy_in, lost))
    }
}
