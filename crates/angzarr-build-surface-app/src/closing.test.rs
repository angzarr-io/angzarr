//! An aggregate that ends its own stream (AGG-OVER-001): `and_end()` on the answer
//! to a command, to a fact, and of a step, with events before it or none.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::block_on_ready;
use angzarr_embedded::v1::{Cover, FactOrigin, FactPage, ReferenceBook, fact_page};
use angzarr_embedded::{Failure, Kernel, KernelError, Registry, Settings, type_name};

use crate::domain::surface::v1::*;
use crate::fixtures::*;

/// An order that is over once its label is recorded, or a booking for it, or if it
/// has no address.
#[derive(Clone, Debug, Default, PartialEq)]
struct Closing {
    address: String,
}

impl Order for Closing {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _ctx: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        let address = cmd.address.clone();
        let placed = PlaceOrderEmits::from(OrderPlaced { address });
        Ok(placed.then(|state: &Self, _: &Context| {
            Ok(match state.address.is_empty() {
                true => PlaceOrderEmits::none().and_end().into(),
                false => PlaceOrderEmits::none(),
            })
        }))
    }

    fn record_booking(
        &self,
        _fact: &RecordBooking,
        _ctx: &Context,
    ) -> Result<RecordBookingEmits, Bug> {
        Ok(RecordBookingEmits::none().and_end().into())
    }

    /// The other order, which the wire allows to a business process in another
    /// language: here only by taking the ended answer for one that is not.
    fn record_stock_short(
        &self,
        fact: &RecordStockShort,
        _ctx: &Context,
    ) -> Result<RecordStockShortEmits, Bug> {
        let ended = RecordStockShortEmits::from(RecordStockShortEmits::none().and_end());
        let booking = fact.booking.clone();
        Ok(ended.and(StockShort { booking }))
    }

    fn record_paid(&self, fact: &RecordPaid, _ctx: &Context) -> Result<RecordPaidEmits, Bug> {
        let cents = fact.cents;
        Ok(PaidRecorded { cents }.into())
    }

    fn record_label(&self, _fact: &RecordLabel, _ctx: &Context) -> Result<RecordLabelEmits, Bug> {
        Ok(RecordLabelEmits::from(LabelRecorded {}).and_end().into())
    }

    fn apply_order_placed(state: &mut Self, event: &OrderPlaced, _page: &PageContext<'_>) {
        state.address = event.address.clone();
    }

    fn apply_booking_recorded(_: &mut Self, _: &BookingRecorded, _page: &PageContext<'_>) {}

    fn apply_stock_short(_: &mut Self, _: &StockShort, _page: &PageContext<'_>) {}

    fn apply_paid_recorded(_state: &mut Self, _event: &PaidRecorded, _page: &PageContext<'_>) {}

    fn apply_label_recorded(_: &mut Self, _: &LabelRecorded, _page: &PageContext<'_>) {}
}

/// The order, and what its kernel keeps.
struct Orders {
    store: Mem,
    kernel: Kernel,
}

impl Orders {
    fn new() -> Orders {
        let mut registry = Registry::new();
        registry
            .with(crate::adapters::Order(Closing::default()))
            .unwrap();
        Orders {
            store: Mem::new(),
            kernel: Kernel::new(Settings::new(Arc::new(registry))),
        }
    }

    /// Command `n`, that the order is placed to `address`, and its failure, if any.
    fn place(&self, n: u8, address: &str) -> Option<String> {
        let address = address.to_string();
        let book = send("order", n, any(PlaceOrder { address }), None);
        let handled = self.kernel.handle_any(&self.store, book, now(n));
        block_on_ready(handled).err().map(key)
    }

    /// `fact` recorded on it, and its failure, if any.
    fn record<M: angzarr_embedded::markup::DomainMessage>(&self, fact: M) -> Option<String> {
        let provenance = fact_page::Provenance::External(FactOrigin {
            external_id: "carrier-1".to_string(),
            ..FactOrigin::default()
        });
        let book = ReferenceBook {
            cover: Some(cover()),
            page: Some(FactPage {
                payload: Some(any(fact)),
                provenance: Some(provenance),
                ..FactPage::default()
            }),
        };
        let recorded = self.kernel.record_any(&self.store, book, now(9));
        block_on_ready(recorded).err().map(key)
    }

    /// The type of each event that it holds.
    fn holds(&self) -> Vec<String> {
        let pages = pages(&self.store, &cover()).unwrap_or_default();
        let events = pages.iter().map(|page| page_event(page).expect("an event"));
        let name = |event: &angzarr_embedded::Any| type_name(&event.type_url).to_string();
        events.map(name).collect()
    }
}

fn cover() -> Cover {
    send("order", 1, any(RecordLabel {}), None).cover.unwrap()
}

fn key(failure: Failure<std::convert::Infallible>) -> String {
    match failure {
        Failure::Kernel(KernelError::Router(coded)) => coded.key,
        other => panic!("a coded failure, not {other:?}"),
    }
}

const PLACED: &str = "surface.v1.OrderPlaced";
const ENDED: &str = "io.angzarr.v1.StreamEnded";

/// Why (C-1334): the author ends the stream from whichever answer it is that
/// finishes it, and what he answered before the end is recorded with it.
#[test]
fn each_kind_of_answer_can_end_the_stream() {
    let over = || Some("ANGZARR_REASON_STREAM_ENDED".to_string());

    let labelled = Orders::new();
    assert_eq!(labelled.place(1, "Main Street"), None);
    assert_eq!(labelled.record(RecordLabel {}), None);
    assert_eq!(
        labelled.holds(),
        [PLACED, "surface.v1.LabelRecorded", ENDED]
    );
    assert_eq!(labelled.place(2, "Side Street"), over());

    let booking = "b-1".to_string();
    let booked = Orders::new();
    assert_eq!(booked.place(1, "Main Street"), None);
    assert_eq!(booked.record(RecordBooking { booking }), None);
    assert_eq!(booked.holds(), [PLACED, ENDED], "only the end");

    let nowhere = Orders::new();
    assert_eq!(nowhere.place(1, ""), None);
    assert_eq!(nowhere.holds(), [PLACED, ENDED], "decided by a step");
    assert_eq!(nowhere.place(2, "Main Street"), over());
}

/// Why (C-1334, decision 14.177): an event after the end is kept in its place, so
/// that the bug is told of: dropped or put before the end, the author would never
/// learn that his answer was wrong.
#[test]
fn an_event_that_is_added_after_the_end_records_nothing() {
    let orders = Orders::new();
    assert_eq!(orders.place(1, "Main Street"), None);
    let booking = "b-1".to_string();
    let refused = orders.record(RecordStockShort { booking });
    let not_last = "ANGZARR_REASON_TERMINAL_EVENT_NOT_LAST";
    assert_eq!(refused.as_deref(), Some(not_last));
    assert_eq!(orders.holds(), [PLACED]);
    assert_eq!(orders.place(2, "Main Street"), None, "it goes on");
}
