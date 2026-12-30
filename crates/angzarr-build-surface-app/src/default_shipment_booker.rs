//! DefaultShipmentBooker: an order placed is booked with a carrier, outside,
//! once; its stock is reserved and the booking recorded on the order. Where the
//! stock is refused, the booking is called off, and the order is told.

use angzarr_embedded::v1::Uuid;

use crate::carrier::Carrier;
use crate::domain::surface::v1::*;

/// The root of the stock that every order takes from.
pub const STOCK: [u8; 16] = [0x05; 16];

#[derive(Clone, Debug, Default)]
pub struct DefaultShipmentBooker {
    pub carrier: Carrier,
}

/// What the order and the stock are told of `booking`.
fn told(ctx: &ReactorContext, booking: String) -> Outputs<ShipmentBookerSends> {
    let order = OrderRoot::of(ctx.source_root().clone());
    let stock = StockRoot::of(Uuid::from_bytes(STOCK));
    Outputs::new()
        .reserve_stock(stock)
        .booking(&booking)
        .send()
        .record_booking(order)
        .booking(booking)
        .send()
}

/// The compensation of `booking`, whose stock was refused.
fn short(booking: String) -> Result<Option<ShipmentBookerCompensation>, Bug> {
    let short = Compensation::new().record_stock_short().booking(booking);
    Ok(short.send()?)
}

impl ShipmentBooker for DefaultShipmentBooker {
    async fn order_placed_verdict(
        &self,
        _event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> {
        Ok(match self.carrier.find(ctx.key()).await {
            None => Verdict::Deliver,
            Some(booking) => Verdict::Skip(told(ctx, booking)),
        })
    }

    async fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Outputs<ShipmentBookerSends>, Bug> {
        let booking = self.carrier.book(ctx.key(), &event.address).await;
        Ok(told(ctx, booking))
    }

    async fn refused_verdict(
        &self,
        command: ShipmentBookerCommand,
        refusal: ShipmentBookerRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Option<ShipmentBookerCompensation>>, Bug> {
        let ShipmentBookerCommand::ReserveStock(ReserveStock { booking }) = command;
        let ShipmentBookerRefusal::OutOfStock(OutOfStock {}) = refusal;
        Ok(match self.carrier.is_called_off(&booking).await {
            false => Verdict::Deliver,
            true => Verdict::Skip(short(booking)?),
        })
    }

    async fn refused(
        &self,
        command: ShipmentBookerCommand,
        refusal: ShipmentBookerRefusal,
        _ctx: &ReactorContext,
    ) -> Result<Option<ShipmentBookerCompensation>, Bug> {
        let ShipmentBookerCommand::ReserveStock(ReserveStock { booking }) = command;
        let ShipmentBookerRefusal::OutOfStock(OutOfStock {}) = refusal;
        self.carrier.call_off(&booking).await;
        short(booking)
    }
}

#[cfg(test)]
#[path = "default_shipment_booker.test.rs"]
mod tests;
