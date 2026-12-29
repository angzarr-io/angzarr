//! DefaultReservation: an order placed asks the item's stock for its quantity, and
//! a refusal is recorded on the order.

use crate::domain::shop::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultReservation;

impl Reservation for DefaultReservation {
    fn order_placed(
        &self,
        event: &OrderPlaced,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<ReservationSends>, Bug> {
        Ok(Outputs::new().send(ReserveStock {
            item: event.item.clone(),
            quantity: event.quantity,
        }))
    }

    fn refused(
        &self,
        _command: ReservationCommand,
        refusal: ReservationRefusal,
        _ctx: &Refused,
    ) -> Result<Option<RecordShortage>, Bug> {
        let ReservationRefusal::TooLittle(refused) = refusal;
        Ok(Some(RecordShortage { left: refused.left }))
    }
}
