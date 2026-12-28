//! DefaultStock: the stock of one thing, which [`IN_STOCK`] reservations empty.

use crate::domain::surface::alarms::v1::RecordAlarm;
use crate::domain::surface::v1::*;

/// How many reservations a stock takes.
pub const IN_STOCK: u32 = 2;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultStock {
    pub reserved: u32,
}

impl Stock for DefaultStock {
    fn reserve_stock(
        &self,
        cmd: &ReserveStock,
        _ctx: &Context,
    ) -> Result<ReserveStockEmits<Self>, Failed<OutOfStock>> {
        if self.reserved == IN_STOCK {
            return Err(OutOfStock {}.into());
        }
        let booking = cmd.booking.clone();
        Ok(StockReserved { booking }.into())
    }

    fn record_alarm(
        &self,
        fact: &RecordAlarm,
        _ctx: &Context,
    ) -> Result<StockRecordAlarmEmits, Bug> {
        let booking = fact.note.clone();
        Ok(StockReserved { booking }.into())
    }

    fn apply_stock_reserved(state: &mut Self, _event: &StockReserved, _page: &PageContext<'_>) {
        state.reserved += 1;
    }
}
