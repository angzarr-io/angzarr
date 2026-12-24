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
        ctx: &Refused,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let BuyInWalletPolicyCommand::Hold(_) = command;
        let BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short }) = refusal
        else {
            // It sends no command expecting a sequence, so none moves.
            return Err(Bug::new("target-moved-unexpected"));
        };
        let buy_in = BuyInRoot::of(ctx.source_root());
        Ok(Outputs::new().send_to(buy_in, RecordHoldRefused { short }))
    }
}
