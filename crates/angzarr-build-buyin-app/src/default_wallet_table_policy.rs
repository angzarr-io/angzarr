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
        Ok(Outputs::new().seat_player(table).cents(event.cents).send())
    }

    /// A full table refunds the wallet the seat was paid from.
    fn refused(
        &self,
        command: WalletTablePolicyCommand,
        _refusal: WalletTablePolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Option<RefundCaptured>, Bug> {
        let WalletTablePolicyCommand::SeatPlayer(SeatPlayer { cents }) = command;
        Ok(Compensation::new().refund_captured().cents(cents).send()?)
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<WalletTablePolicySends>, Bug> {
        // Copies of a deleted stream are yours to erase.
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<WalletTablePolicySends>, Bug> {
        Ok(Outputs::new())
    }
}
