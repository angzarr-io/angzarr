//! WalletBuyInPolicyImpl: the scaffold of `WalletBuyInPolicy`'s implementation,
//! bodies written. The buy-in's root is the one the Hold carried; a refused
//! RecordHeld is answered with RecordBuyInRefused.

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct WalletBuyInPolicyImpl;

impl WalletBuyInPolicyInterface for WalletBuyInPolicyImpl {
    fn held(
        &self,
        _source: &[u8],
        event: &Held,
        _ctx: &PolicyContext,
    ) -> Result<Vec<(Vec<u8>, WalletBuyInPolicyOutput)>, Bug> {
        Ok(vec![(
            event.buy_in.clone(),
            RecordHeld { cents: event.cents }.into(),
        )])
    }

    fn refused(
        &self,
        command: WalletBuyInPolicyCommand,
        refusal: WalletBuyInPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<WalletStateFact, Bug> {
        let WalletBuyInPolicyCommand::RecordHeld(_) = command;
        let WalletBuyInPolicyRefusal::BuyInRefused(refusal) = refusal;
        Ok(RecordBuyInRefused {
            reason: refusal.reason,
        }
        .into())
    }
}
