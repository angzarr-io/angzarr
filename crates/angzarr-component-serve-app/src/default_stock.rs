//! DefaultStock: an item's stock is what was received less what was reserved, and
//! no more than that is.

use crate::domain::shop::v1::*;

#[derive(Clone, Debug, Default)]
pub struct DefaultStock {
    left: u32,
}

impl Stock for DefaultStock {
    fn receive_stock(
        &self,
        cmd: &ReceiveStock,
        _ctx: &Context,
    ) -> Result<ReceiveStockEmits<Self>, Failed<Unrefusable>> {
        Ok(StockReceived {
            quantity: cmd.quantity,
        }
        .into())
    }

    fn reserve_stock(
        &self,
        cmd: &ReserveStock,
        _ctx: &Context,
    ) -> Result<ReserveStockEmits<Self>, Failed<TooLittle>> {
        if cmd.quantity > self.left {
            return Err(TooLittle { left: self.left }.into());
        }
        Ok(StockReserved {
            item: cmd.item.clone(),
            quantity: cmd.quantity,
        }
        .into())
    }

    fn apply_stock_received(state: &mut Self, event: &StockReceived, _page: &PageContext<'_>) {
        state.left += event.quantity;
    }

    fn apply_stock_reserved(state: &mut Self, event: &StockReserved, _page: &PageContext<'_>) {
        state.left -= event.quantity;
    }
}
