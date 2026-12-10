//! BuyInWalletPolicyImpl: the scaffold of `BuyInWalletPolicy`'s implementation,
//! its one `refused` callback over the Hold it sends and its refusal, bodies
//! written: a refused Hold is answered with HoldLost.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct BuyInWalletPolicyImpl;

impl BuyInWalletPolicyInterface for BuyInWalletPolicyImpl {
    fn buy_in_started(
        &self,
        source: &[u8],
        event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Vec<(Vec<u8>, BuyInWalletPolicyOutput)>, Bug> {
        Ok(vec![(
            event.wallet.clone(),
            Hold {
                cents: event.cents,
                buy_in: source.to_vec(),
            }
            .into(),
        )])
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
