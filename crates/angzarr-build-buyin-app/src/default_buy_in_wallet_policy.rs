//! DefaultBuyInWalletPolicy: the scaffold of `BuyInWalletPolicy`'s implementation,
//! bodies written: a started buy-in has the wallet it names hold its stake,
//! and one holding it has that wallet capture it. A refused hold is told to
//! the buy-in.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultBuyInWalletPolicy;

/// The wallet a buy-in names.
fn wallet(root: &[u8]) -> WalletRoot {
    WalletRoot::of(Uuid {
        value: root.to_vec().into(),
    })
}

impl BuyInWalletPolicy for DefaultBuyInWalletPolicy {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let hold = Hold {
            cents: event.cents,
            buy_in: ctx.source_root().value.to_vec(),
        };
        Ok(Outputs::new().send_to(wallet(&event.wallet), hold))
    }

    fn buy_in_held(
        &self,
        event: &BuyInHeld,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let capture = CaptureHeld {
            cents: event.cents,
            table: event.table.clone(),
        };
        Ok(Outputs::new().send_to(wallet(&event.wallet), capture))
    }

    /// A refused hold fails the buy-in that asked for it.
    fn refused(
        &self,
        command: BuyInWalletPolicyCommand,
        refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<RecordHoldRefused>, Bug> {
        let BuyInWalletPolicyCommand::Hold(_) = command;
        let BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short }) = refusal;
        Ok(Some(RecordHoldRefused { short }))
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        // Copies of a deleted stream are yours to erase.
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        Ok(Outputs::new())
    }
}
