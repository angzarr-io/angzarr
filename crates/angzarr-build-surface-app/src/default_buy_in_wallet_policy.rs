//! DefaultBuyInWalletPolicy: a started buy-in holds its stake on the wallet it
//! names, the hold's root its wallet field; its one refusal callback answers
//! a refused hold with the buy-in's `HoldLost`, sent back to the buy-in it
//! came from, or fails with its bug.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

/// The short a wallet cannot be: the callback's bug.
pub const IMPOSSIBLE_SHORT: i64 = 23;

#[derive(Clone, Debug, Default)]
pub struct DefaultBuyInWalletPolicy;

impl BuyInWalletPolicy for DefaultBuyInWalletPolicy {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        // Hold names its wallet in its (root) field: sent with no root,
        // it lands on that wallet's stream.
        let wallet = Uuid {
            value: event.wallet.clone().into(),
        };
        Ok(Outputs::new().send(Hold {
            cents: event.cents,
            wallet,
        }))
    }

    /// Insufficient funds is the buy-in's `HoldLost`, to the trigger's
    /// buy-in (a compensation its sends lists), but a short of
    /// [`IMPOSSIBLE_SHORT`], which cannot happen: the callback's bug,
    /// naming the refused command by the id its book carries. A closed
    /// wallet has no fact of the buy-in's: its bug, as there is no
    /// declining.
    fn refused(
        &self,
        command: BuyInWalletPolicyCommand,
        refusal: BuyInWalletPolicyRefusal,
        ctx: &Refused,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let BuyInWalletPolicyCommand::Hold(_) = command;
        match refusal {
            BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short })
                if short == IMPOSSIBLE_SHORT =>
            {
                let page = ctx.command_book().page.as_ref();
                let id = page.and_then(|page| page.command_id.clone());
                Err(Bug::new("surface-impossible-short")
                    .arg("short", short)
                    .arg("command", id.unwrap_or_default()))
            }
            BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short }) => {
                let buy_in = BuyInRoot::of(ctx.source_root());
                Ok(Outputs::new().send_to(buy_in, HoldLost { short }))
            }
            // It sends no command expecting a sequence, so none moves.
            BuyInWalletPolicyRefusal::WalletClosed(_)
            | BuyInWalletPolicyRefusal::TargetMoved { .. } => Err(Bug::new("surface-untranslated")),
        }
    }
}

#[cfg(test)]
#[path = "default_buy_in_wallet_policy.test.rs"]
mod tests;
