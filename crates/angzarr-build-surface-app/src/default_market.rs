//! DefaultMarket: a market that takes every delivery and every sale.

use crate::domain::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultMarket;

impl Market for DefaultMarket {
    fn restock(
        &self,
        cmd: &Restock,
        _ctx: &Context,
    ) -> Result<RestockEmits<Self>, Failed<Unrefusable>> {
        let Restock {
            call,
            note,
            shelves,
            counts,
            ..
        } = cmd.clone();
        let restocked = Restocked {
            call,
            note,
            shelves,
            counts,
        };
        Ok(restocked.into())
    }

    fn record_sale(&self, fact: &RecordSale, _ctx: &Context) -> Result<RecordSaleEmits, Bug> {
        Ok(SaleRecorded { cents: fact.cents }.into())
    }

    fn apply_restocked(_state: &mut Self, _event: &Restocked, _page: &PageContext<'_>) {}

    fn apply_sale_recorded(_state: &mut Self, _event: &SaleRecorded, _page: &PageContext<'_>) {}
}
