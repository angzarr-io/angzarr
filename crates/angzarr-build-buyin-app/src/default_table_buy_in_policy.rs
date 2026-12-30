//! DefaultTableBuyInPolicy: the scaffold of `TableBuyInPolicy`'s
//! implementation, bodies written: a seat request starts the buy-in it
//! names. A fact is never refused, so it has no refusal callback.

use angzarr_embedded::v1::Uuid;

use crate::domain::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultTableBuyInPolicy;

impl TableBuyInPolicy for DefaultTableBuyInPolicy {
    fn seat_requested(
        &self,
        event: &SeatRequested,
        ctx: &PolicyContext,
    ) -> Result<Outputs<TableBuyInPolicySends>, Bug> {
        let buy_in = BuyInRoot::of(Uuid {
            value: event.buy_in.clone().into(),
        });
        // Sent whole: a field that is added to the message fails the build here.
        let requested = RecordSeatRequested {
            wallet: event.wallet.clone(),
            cents: event.cents,
            table: ctx.source_root().value.to_vec(),
        };
        Ok(Outputs::new().send_to(buy_in, requested))
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<TableBuyInPolicySends>, Bug> {
        // Copies of a deleted stream are yours to erase.
        Ok(Outputs::new())
    }

    fn stream_ended(&self, _ctx: &PolicyContext) -> Result<Outputs<TableBuyInPolicySends>, Bug> {
        Ok(Outputs::new())
    }
}
