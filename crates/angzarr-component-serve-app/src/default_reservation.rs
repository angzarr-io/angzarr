//! DefaultReservation: an order placed asks the item's stock for its quantity, and
//! a refusal is recorded on the order. The stock of an item that is recalled is deleted.

use angzarr_embedded::markup::Rooted as _;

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

    fn item_recalled(
        &self,
        event: &ItemRecalled,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<ReservationSends>, Bug> {
        let stock = ReceiveStock {
            item: event.item.clone(),
            quantity: 0,
        };
        let root = stock.root();
        let root = root.map_err(|error| Bug::new("item-unnamed").arg("ext_err_txt", error))?;
        Ok(Outputs::new().delete(StockRoot::of(root)))
    }

    fn stream_deleted(&self, _ctx: &PolicyContext) -> Result<Outputs<ReservationSends>, Bug> {
        // What an order reserved is the stock's.
        Ok(Outputs::new())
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
