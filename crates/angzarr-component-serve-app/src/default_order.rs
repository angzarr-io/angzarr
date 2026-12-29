//! DefaultOrder: an order is placed as it was asked for, and records that the
//! stock had too little for it.

use crate::domain::shop::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultOrder;

impl Order for DefaultOrder {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _ctx: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        Ok(OrderPlaced {
            item: cmd.item.clone(),
            quantity: cmd.quantity,
        }
        .into())
    }

    fn recall_item(
        &self,
        cmd: &RecallItem,
        _ctx: &Context,
    ) -> Result<RecallItemEmits<Self>, Failed<Unrefusable>> {
        Ok(ItemRecalled {
            item: cmd.item.clone(),
        }
        .into())
    }

    fn record_shortage(
        &self,
        fact: &RecordShortage,
        _ctx: &Context,
    ) -> Result<RecordShortageEmits, Bug> {
        Ok(OrderShort { left: fact.left }.into())
    }

    fn apply_order_placed(_state: &mut Self, _event: &OrderPlaced, _page: &PageContext<'_>) {}

    fn apply_item_recalled(_state: &mut Self, _event: &ItemRecalled, _page: &PageContext<'_>) {}

    fn apply_order_short(_state: &mut Self, _event: &OrderShort, _page: &PageContext<'_>) {}
}
