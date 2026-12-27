//! DefaultPotCollector: the pot's policy ([`crate::default_pot_wallet_policy`])
//! as a reactor.

use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultPotCollector;

impl PotCollector for DefaultPotCollector {
    async fn staked_verdict(
        &self,
        _event: &Staked,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<PotCollectorSends>>, Bug> {
        Ok(Verdict::Deliver)
    }

    async fn staked(
        &self,
        event: &Staked,
        ctx: &ReactorContext,
    ) -> Result<Outputs<PotCollectorSends>, Bug> {
        let wallet = WalletRoot::of(ctx.source_root().clone());
        let cents = event.cents;
        Ok(Outputs::new().send_to(wallet, Withdraw { cents }))
    }

    async fn refused_verdict(
        &self,
        _command: PotCollectorCommand,
        _refusal: PotCollectorRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<()>, Bug> {
        Ok(Verdict::Skip(()))
    }

    async fn refused(
        &self,
        _command: PotCollectorCommand,
        _refusal: PotCollectorRefusal,
        _ctx: &ReactorContext,
    ) -> Result<(), Bug> {
        Ok(())
    }
}
