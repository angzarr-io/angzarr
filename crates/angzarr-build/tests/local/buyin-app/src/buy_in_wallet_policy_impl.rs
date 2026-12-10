//! BuyInWalletPolicyImpl: the scaffold of `BuyInWalletPolicy`'s implementation,
//! its one `refused` callback over the Hold it sends and its refusal, bodies
//! written: a refused Hold is answered with HoldLost.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct BuyInWalletPolicyImpl;

impl BuyInWalletPolicyInterface for BuyInWalletPolicyImpl {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<Self>, Bug> {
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
        _ctx: &Refused,
    ) -> Result<BuyInStateFact, Bug> {
        let BuyInWalletPolicyCommand::Hold(_) = command;
        let BuyInWalletPolicyRefusal::InsufficientFunds(refusal) = refusal;
        Ok(HoldLost {
            short: refusal.short,
        }
        .into())
    }
}
