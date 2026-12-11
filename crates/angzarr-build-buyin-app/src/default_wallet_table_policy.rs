//! DefaultWalletTablePolicy: the scaffold of `WalletTablePolicy`'s
//! implementation, bodies written: a captured stake seats the player at the
//! table it names, and a refused seat refunds the wallet.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultWalletTablePolicy;

impl WalletTablePolicy for DefaultWalletTablePolicy {
    fn captured(
        &self,
        event: &Captured,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<WalletTablePolicySends>, Bug> {
        let table = TableRoot::of(Uuid {
            value: event.table.clone().into(),
        });
        Ok(Outputs::new().send_to(table, SeatPlayer { cents: event.cents }))
    }

    /// A full table refunds the wallet the seat was paid from.
    fn refused(
        &self,
        command: WalletTablePolicyCommand,
        _refusal: WalletTablePolicyRefusal,
        ctx: &Refused,
    ) -> Result<Outputs<WalletTablePolicyRefusalSends>, Bug> {
        let WalletTablePolicyCommand::SeatPlayer(SeatPlayer { cents }) = command;
        let wallet = WalletRoot::of(ctx.source_root());
        Ok(Outputs::new().send_to(wallet, RefundCaptured { cents }))
    }
}
