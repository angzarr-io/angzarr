//! DefaultOrder: an order, placed as often as its customer places one, on
//! which what was booked, was short, was labelled and was paid for it is recorded.

use crate::domain::surface::v1::*;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DefaultOrder;

impl Order for DefaultOrder {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _ctx: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        let address = cmd.address.clone();
        Ok(OrderPlaced { address }.into())
    }

    fn record_booking(
        &self,
        fact: &RecordBooking,
        _ctx: &Context,
    ) -> Result<RecordBookingEmits, Bug> {
        let booking = fact.booking.clone();
        Ok(BookingRecorded { booking }.into())
    }

    fn record_stock_short(
        &self,
        fact: &RecordStockShort,
        _ctx: &Context,
    ) -> Result<RecordStockShortEmits, Bug> {
        let booking = fact.booking.clone();
        Ok(StockShort { booking }.into())
    }

    fn record_label(&self, _fact: &RecordLabel, _ctx: &Context) -> Result<RecordLabelEmits, Bug> {
        Ok(LabelRecorded {}.into())
    }

    fn record_paid(&self, fact: &RecordPaid, _ctx: &Context) -> Result<RecordPaidEmits, Bug> {
        let cents = fact.cents;
        Ok(PaidRecorded { cents }.into())
    }

    fn apply_order_placed(_state: &mut Self, _event: &OrderPlaced, _page: &PageContext<'_>) {}

    fn apply_booking_recorded(
        _state: &mut Self,
        _event: &BookingRecorded,
        _page: &PageContext<'_>,
    ) {
    }

    fn apply_stock_short(_state: &mut Self, _event: &StockShort, _page: &PageContext<'_>) {}

    fn apply_label_recorded(_state: &mut Self, _event: &LabelRecorded, _page: &PageContext<'_>) {}

    fn apply_paid_recorded(_state: &mut Self, _event: &PaidRecorded, _page: &PageContext<'_>) {}
}
