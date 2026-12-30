//! DefaultBuyInWalletPolicy: a started buy-in holds its stake on the wallet it
//! names, the hold's root its wallet field; its one refusal callback answers
//! a refused hold with the buy-in's `HoldLost`, its compensation, or fails with
//! its bug.

use angzarr_embedded::v1::Uuid;

use crate::domain::surface::v1::*;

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
        // Hold names its wallet in its (root) field: built with no root,
        // it lands on that wallet's stream.
        let wallet = Uuid {
            value: event.wallet.clone().into(),
        };
        Ok(Outputs::new()
            .hold()
            .cents(event.cents)
            .wallet(wallet)
            .send())
    }

    /// Insufficient funds is compensated with the buy-in's `HoldLost`, but a short of
    /// [`IMPOSSIBLE_SHORT`], which cannot happen: the callback's bug,
    /// naming the refused command by the id its book carries. A closed
    /// wallet leaves the whole stake short, as the buy-in's start says; of a
    /// buy-in deleted meanwhile there is nothing to tell.
    fn refused(
        &self,
        command: BuyInWalletPolicyCommand,
        refusal: BuyInWalletPolicyRefusal,
        ctx: &Refused,
    ) -> Result<Option<HoldLost>, Bug> {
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
                Ok(Compensation::new().hold_lost().short(short).send()?)
            }
            // None where the buy-in was deleted meanwhile.
            BuyInWalletPolicyRefusal::WalletClosed(_) => {
                let started = ctx.event::<BuyInStarted>()?;
                Ok(started.map(|started| HoldLost {
                    short: started.cents,
                }))
            }
        }
    }
}

#[cfg(test)]
#[path = "default_buy_in_wallet_policy.test.rs"]
mod tests;
