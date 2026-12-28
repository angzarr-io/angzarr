//! DefaultPotWalletPolicy: a stake on the pot is withdrawn from the wallet of the
//! pot's root. The pot takes no fact, so a refusal has no compensation.

use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultPotWalletPolicy;

impl PotWalletPolicy for DefaultPotWalletPolicy {
    fn staked(
        &self,
        event: &Staked,
        ctx: &PolicyContext,
    ) -> Result<Outputs<PotWalletPolicySends>, Bug> {
        let wallet = WalletRoot::of(ctx.source_root().clone());
        let cents = event.cents;
        Ok(Outputs::new().send_to(wallet, Withdraw { cents }))
    }

    fn refused(
        &self,
        _command: PotWalletPolicyCommand,
        _refusal: PotWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<(), Bug> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "default_pot_wallet_policy.test.rs"]
mod tests;
