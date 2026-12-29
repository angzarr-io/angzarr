//! DefaultReservations: a line on the program's output for each reservation.

use crate::domain::shop::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultReservations;

impl Reservations for DefaultReservations {
    async fn stock_reserved(
        &mut self,
        event: &StockReserved,
        _ctx: &ProjectionContext,
    ) -> Result<(), Bug> {
        println!("reserved {} of {}", event.quantity, event.item);
        Ok(())
    }
}
