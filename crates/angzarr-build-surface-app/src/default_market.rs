//! DefaultMarket: a market that takes every delivery and every sale.

use crate::domain::surface::v1::*;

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

    fn cmp(&self, cmd: &Cmp, _ctx: &Context) -> Result<CmpEmits<Self>, Failed<Unrefusable>> {
        let restocked = Restocked {
            call: cmd.from_str.clone(),
            note: None,
            shelves: Vec::new(),
            counts: Default::default(),
        };
        Ok(restocked.into())
    }

    fn http_get(
        &self,
        cmd: &HTTPGet,
        _ctx: &Context,
    ) -> Result<HTTPGetEmits<Self>, Failed<Unrefusable>> {
        let restocked = Restocked {
            call: format!("{}{}{}", cmd.r#gen, cmd.foo_bar, cmd.left),
            note: Some(cmd.subject.r#gen.clone()),
            shelves: cmd.upper.clone(),
            counts: Default::default(),
        };
        Ok(restocked.into())
    }

    fn record_sale(&self, fact: &RecordSale, _ctx: &Context) -> Result<RecordSaleEmits, Bug> {
        Ok(SaleRecorded { cents: fact.cents }.into())
    }

    fn apply_restocked(_state: &mut Self, _event: &Restocked, _page: &PageContext<'_>) {}

    fn apply_sale_recorded(_state: &mut Self, _event: &SaleRecorded, _page: &PageContext<'_>) {}
}
