//! DefaultReservations: a line on the program's output for each reservation, and for
//! each stock that is deleted.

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

    async fn stream_deleted(&mut self, _ctx: &ProjectionContext) -> Result<(), Bug> {
        println!("deleted a stock");
        Ok(())
    }
}
