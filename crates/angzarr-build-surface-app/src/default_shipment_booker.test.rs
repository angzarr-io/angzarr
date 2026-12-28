//! A reactor written against its generated interface alone, run by the kernel
//! as an application runs it: its verdict and its act, what a crash between the
//! act and its messages leaves, a refusal, and a delete or an end that no
//! author answered (rulings 463 to 477).

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context as Task, Waker};

use angzarr_embedded::testing::{Attended, block_on_ready};
use angzarr_embedded::v1::{CommandBook, Cover, EventRef, Uuid};
use angzarr_embedded::{Any, Kernel, Registry, Settings, Timestamp};

use super::*;
use crate::adapters;
use crate::default_label_printer::DefaultLabelPrinter;
use crate::ends::{ENDS, Over, is_unwritten};
use crate::fixtures::*;

/// The order, the stock and `reactor`, registered as the generated code does.
fn with(reactor: impl ShipmentBooker) -> Arc<Registry> {
    let mut registry = aggregates();
    registry
        .with(crate::adapters::ShipmentBooker(reactor))
        .unwrap();
    Arc::new(registry)
}

fn aggregates() -> Registry {
    let mut registry = Registry::new();
    registry
        .with(crate::adapters::Order(crate::default_order::DefaultOrder))
        .unwrap();
    registry
        .with(crate::adapters::Stock(
            crate::default_stock::DefaultStock::default(),
        ))
        .unwrap();
    registry
}

/// The order that the tests place, at [`root`].
fn order() -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(root()),
        edition: None,
    }
}

/// `address`, placed as command `n`.
fn placing(n: u8, address: &str) -> CommandBook {
    let address = address.to_string();
    send("order", n, any(PlaceOrder { address }), None)
}

fn place(store: &Mem, registry: &Arc<Registry>, n: u8, address: &str) {
    let placed = handle::<adapters::Order>(store, registry, n, placing(n, address));
    placed.expect("the order is placed");
}

/// What the stream at `cover` recorded.
fn recorded(store: &Mem, cover: &Cover) -> Vec<Any> {
    let pages = pages(store, cover).unwrap_or_default();
    let events = pages.iter();
    events
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .cloned()
        .collect()
}

/// The bookings whose stock was reserved, in order.
fn reserved(store: &Mem) -> Vec<Any> {
    let stock = Cover {
        aggregate: "stock".to_string(),
        root: Some(Uuid::from_bytes(STOCK)),
        edition: None,
    };
    recorded(store, &stock)
}

fn placed(address: &str) -> Any {
    let address = address.to_string();
    any(OrderPlaced { address })
}

fn booked(at: u32) -> Any {
    let booking = format!("booking-{at}");
    any(BookingRecorded { booking })
}

fn reserves(at: u32) -> Any {
    let booking = format!("booking-{at}");
    any(StockReserved { booking })
}

/// A call to a reactor: which, for what address or booking, under which key.
type Call = (&'static str, String, Uuid);

/// The first implementation, each call to it told in `calls`. An act in `halts` is done and never
/// answers: the process stops there.
#[derive(Clone, Default)]
struct Watched {
    booker: DefaultShipmentBooker,
    calls: Arc<Mutex<Vec<Call>>>,
    halts: Option<&'static str>,
}

impl Watched {
    fn halting(booker: &DefaultShipmentBooker, act: &'static str) -> Watched {
        Watched {
            booker: booker.clone(),
            halts: Some(act),
            ..Watched::default()
        }
    }

    fn told(&self, call: &'static str, of: &str, ctx: &ReactorContext) {
        let call = (call, of.to_string(), ctx.key().clone());
        self.calls.lock().unwrap().push(call);
    }

    async fn halt(&self, act: &'static str) {
        if self.halts == Some(act) {
            std::future::pending::<()>().await;
        }
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

impl ShipmentBooker for Watched {
    async fn order_placed_verdict(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> {
        self.told("verdict", &event.address, ctx);
        self.booker.order_placed_verdict(event, ctx).await
    }

    async fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Outputs<ShipmentBookerSends>, Bug> {
        self.told("act", &event.address, ctx);
        let outputs = self.booker.order_placed(event, ctx).await;
        self.halt("act").await;
        outputs
    }

    async fn refused_verdict(
        &self,
        command: ShipmentBookerCommand,
        refusal: ShipmentBookerRefusal,
        ctx: &ReactorContext,
    ) -> Result<Verdict<Option<ShipmentBookerCompensation>>, Bug> {
        let ShipmentBookerCommand::ReserveStock(refused) = &command;
        self.told("refused verdict", &refused.booking, ctx);
        self.booker.refused_verdict(command, refusal, ctx).await
    }

    async fn refused(
        &self,
        command: ShipmentBookerCommand,
        refusal: ShipmentBookerRefusal,
        ctx: &ReactorContext,
    ) -> Result<Option<ShipmentBookerCompensation>, Bug> {
        let ShipmentBookerCommand::ReserveStock(refused) = &command;
        self.told("refused", &refused.booking, ctx);
        let compensation = self.booker.refused(command, refusal, ctx).await;
        self.halt("refused").await;
        compensation
    }
}

/// A process with `reactor` that takes the order `book` and stops where
/// `reactor` halts, `reached` said of the carrier: dropped there, nothing after
/// it is done.
fn crashes(store: &Mem, reactor: Watched, book: CommandBook, reached: impl Fn(&Carrier) -> bool) {
    let carrier = reactor.booker.carrier.clone();
    let kernel = Attended::new(Kernel::new(Settings::new(with(reactor))));
    let mut call = std::pin::pin!(kernel.handle::<adapters::Order, _>(store, book, now(9)));
    let mut task = Task::from_waker(Waker::noop());
    for _ in 0..100 {
        assert!(call.as_mut().poll(&mut task).is_pending(), "it halts");
    }
    assert!(reached(&carrier), "it got as far as it halts");
}

/// Why (ruling 463; test 1 of 477): an author who writes the interface and
/// nothing else has a reactor that runs. Its verdict and its act are handed the
/// event as its own type and one key, by which the carrier knows a booking
/// again; it books once; and both messages arrive.
#[test]
fn an_order_placed_is_booked_once_and_both_messages_arrive() {
    let (store, watched) = (Mem::new(), Watched::default());
    place(&store, &with(watched.clone()), 1, "Elm Street 1");

    let [(first, of, key), (second, of_act, key_of_act)] = &watched.calls()[..] else {
        panic!("a verdict and an act, not {:?}", watched.calls());
    };
    assert_eq!([*first, *second], ["verdict", "act"]);
    assert_eq!([of, of_act], ["Elm Street 1"; 2]);
    assert_eq!(key, key_of_act);
    let books = watched.booker.carrier.books();
    assert_eq!(books.booked, [(key.clone(), "Elm Street 1".to_string())]);
    assert_eq!(
        recorded(&store, &order()),
        [placed("Elm Street 1"), booked(0)]
    );
    assert_eq!(reserved(&store), [reserves(0)]);
    assert_eq!(letters(&store), []);
}

/// Why (test 2 of 477): a process can stop with the carrier booked and nobody
/// told. The event comes again under the key it had; the author's verdict finds
/// the booking and brings its messages. Were the act run again, the order would
/// be shipped twice; were nothing sent, it would never be told.
#[test]
fn after_a_crash_behind_the_act_the_verdict_brings_its_messages() {
    let (store, booker) = (Mem::new(), DefaultShipmentBooker::default());
    let first = Watched::halting(&booker, "act");
    let booked_one = |carrier: &Carrier| carrier.books().booked.len() == 1;
    crashes(
        &store,
        first.clone(),
        placing(1, "Elm Street 1"),
        booked_one,
    );
    assert_eq!(recorded(&store, &order()), [placed("Elm Street 1")]);
    assert_eq!(reserved(&store), []);

    // The next event of the order has the first handed again.
    let again = Watched {
        booker: booker.clone(),
        ..Watched::default()
    };
    place(&store, &with(again.clone()), 2, "Oak Street 2");

    let calls = again.calls();
    let called: Vec<_> = (calls.iter())
        .map(|(call, of, _)| (*call, of.as_str()))
        .collect();
    assert_eq!(
        called,
        [
            ("verdict", "Elm Street 1"),
            ("verdict", "Oak Street 2"),
            ("act", "Oak Street 2"),
        ]
    );
    assert_eq!(calls[0].2, first.calls()[0].2, "the key it had");
    assert_ne!(calls[0].2, calls[1].2, "each event its own");
    assert_eq!(booker.carrier.books().booked.len(), 2, "each booked once");
    assert_eq!(
        recorded(&store, &order()),
        [
            placed("Elm Street 1"),
            placed("Oak Street 2"),
            booked(0),
            booked(1)
        ]
    );
    assert_eq!(reserved(&store), [reserves(0), reserves(1)]);
    assert_eq!(letters(&store), []);
}

/// Two orders, which take the stock there is.
fn sold_out(store: &Mem, booker: &DefaultShipmentBooker) {
    let registry = with(booker.clone());
    place(store, &registry, 1, "Elm Street 1");
    place(store, &registry, 2, "Oak Street 2");
}

fn short(at: u32) -> Any {
    let booking = format!("booking-{at}");
    any(StockShort { booking })
}

/// Why (rulings 509, 518; C-1042): what a refusal leads to is an act outside
/// too, with a verdict of its own; and its compensation, one of the two facts
/// that the order takes and the reactor sends, names no order: it goes to the
/// one whose event caused the command.
#[test]
fn a_refused_reservation_calls_the_booking_off_and_tells_the_order() {
    let (store, watched) = (Mem::new(), Watched::default());
    sold_out(&store, &watched.booker);
    place(&store, &with(watched.clone()), 3, "Ash Street 3");

    let calls: Vec<_> = (watched.calls().into_iter())
        .map(|(call, _, key)| (call, key))
        .collect();
    let [verdict, act, refused_verdict, refused] = &calls[..] else {
        panic!("four calls, not {calls:?}");
    };
    assert_eq!((verdict.0, act.0), ("verdict", "act"));
    assert_eq!(
        (refused_verdict.0, refused.0),
        ("refused verdict", "refused")
    );
    assert_eq!(refused_verdict.1, refused.1, "one key for the refusal");
    assert_ne!(refused.1, act.1, "and not the event's");
    assert_eq!(watched.booker.carrier.books().called_off, ["booking-2"]);
    let told = recorded(&store, &order());
    assert_eq!(told.iter().filter(|event| **event == short(2)).count(), 1);
    assert_eq!(letters(&store), []);
}

/// Why (ruling 518): a process can stop with the booking called off and the
/// order not told. The refusal comes again, and its verdict brings the one fact
/// there is to tell; the carrier is not asked twice.
#[test]
fn after_a_crash_behind_a_refusals_act_its_verdict_brings_the_compensation() {
    let (store, booker) = (Mem::new(), DefaultShipmentBooker::default());
    sold_out(&store, &booker);
    let halting = Watched::halting(&booker, "refused");
    let called_off = |carrier: &Carrier| carrier.books().called_off.len() == 1;
    crashes(&store, halting, placing(3, "Ash Street 3"), called_off);
    let told = recorded(&store, &order());
    assert!(!told.contains(&short(2)), "nobody told the order");

    let again = Watched {
        booker: booker.clone(),
        ..Watched::default()
    };
    place(&store, &with(again), 4, "Fir Street 4");
    let books = booker.carrier.books();
    assert_eq!(books.called_off, ["booking-2", "booking-3"], "each once");
    let told = recorded(&store, &order());
    for at in [2, 3] {
        let of_it = told.iter().filter(|event| **event == short(at));
        assert_eq!(of_it.count(), 1, "booking {at}");
    }
    assert_eq!(letters(&store), []);
}

/// Why (C-2142, test 4 of 477): a reactor whose every act may run again is asked
/// for no verdict, by the compiler or by the kernel, and runs without one.
#[test]
fn a_reactor_declared_idempotent_runs_without_a_verdict() {
    let printer = DefaultLabelPrinter::default();
    let mut registry = aggregates();
    registry
        .with(crate::adapters::LabelPrinter(printer.clone()))
        .unwrap();
    let store = Mem::new();
    place(&store, &Arc::new(registry), 1, "Elm Street 1");
    assert_eq!(printer.carrier.books().printed, ["Elm Street 1"]);
    assert_eq!(
        recorded(&store, &order()),
        [placed("Elm Street 1"), any(LabelRecorded {})]
    );
    assert_eq!(letters(&store), []);
}

/// The order placed and booked by `reactor`, then `over`.
fn over(reactor: impl ShipmentBooker + Clone, over: Over) -> Mem {
    let (store, registry) = (Mem::new(), with(reactor));
    place(&store, &registry, 1, "Elm Street 1");
    let kernel = Attended::new(Kernel::new(Settings::new(registry)));
    block_on_ready(kernel.during(&store, over.is(&store, &order(), 2)));
    store
}

/// Why (GEN-ANSWER-003, C-2144): what the carrier has of an order that was
/// deleted stays unless the reactor's author says otherwise. Passed over in
/// silence, nobody would know. It fails as unimplemented and leaves its dead
/// letter, and no verdict is asked of the author: until there is an act, there
/// is nothing to skip.
#[test]
fn a_delete_or_an_end_that_no_author_answered_is_its_dead_letter() {
    for (how, name) in [(Over::Deleted, ENDS[0]), (Over::Ended, ENDS[1])] {
        let store = over(DefaultShipmentBooker::default(), how);
        let letters = letters(&store);
        assert_eq!(letters.len(), 1, "{how:?}: {letters:?}");
        is_unwritten(&format!("{:?}", letters[0].latest), name);
    }
}

/// The first implementation, but that a delete of the order calls its booking
/// off, and that an end was dealt with already.
#[derive(Clone, Default)]
struct Settling(DefaultShipmentBooker);

impl ShipmentBooker for Settling {
    async fn order_placed_verdict(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> {
        self.0.order_placed_verdict(event, ctx).await
    }

    async fn order_placed(
        &self,
        event: &OrderPlaced,
        ctx: &ReactorContext,
    ) -> Result<Outputs<ShipmentBookerSends>, Bug> {
        self.0.order_placed(event, ctx).await
    }

    async fn refused_verdict(
        &self,
        command: ShipmentBookerCommand,
        refusal: ShipmentBookerRefusal,
        ctx: &ReactorContext,
    ) -> Result<Verdict<Option<ShipmentBookerCompensation>>, Bug> {
        self.0.refused_verdict(command, refusal, ctx).await
    }

    async fn refused(
        &self,
        command: ShipmentBookerCommand,
        refusal: ShipmentBookerRefusal,
        ctx: &ReactorContext,
    ) -> Result<Option<ShipmentBookerCompensation>, Bug> {
        self.0.refused(command, refusal, ctx).await
    }

    async fn stream_deleted(
        &self,
        _ctx: &ReactorContext,
    ) -> Result<Outputs<ShipmentBookerSends>, Bug> {
        self.0.carrier.call_off("booking-0").await;
        Ok(Outputs::new())
    }

    async fn stream_ended_verdict(
        &self,
        _ctx: &ReactorContext,
    ) -> Result<Verdict<Outputs<ShipmentBookerSends>>, Bug> {
        Ok(Verdict::Skip(Outputs::new()))
    }
}

/// Why (ruling 477): an author who answers a delete need not say more: its
/// verdict is to act, unless they write one. One they write is asked: the end
/// here, whose act nobody wrote, is skipped and leaves no letter.
#[test]
fn a_delete_or_an_end_is_answered_as_its_author_wrote_it() {
    let settling = Settling::default();
    let store = over(settling.clone(), Over::Deleted);
    assert_eq!(settling.0.carrier.books().called_off, ["booking-0"]);
    assert_eq!(letters(&store), []);
    assert_eq!(letters(&over(settling, Over::Ended)), []);
}

/// Why (test 9 of 477): whoever writes a reactor tests what it asks of the
/// outside without angzarr: they call its functions with a context of their own
/// making, under a key they choose.
#[test]
fn an_author_tests_a_reactor_with_a_key_of_their_choosing() {
    let booker = DefaultShipmentBooker::default();
    let key = Uuid::from_bytes([0x33; 16]);
    let of = EventRef {
        stream: Some(order()),
        sequence: None,
    };
    let policy = PolicyContext::new(of, Uuid::from_bytes([0x44; 16]), Timestamp::default());
    let ctx = ReactorContext::new(policy, key.clone());
    let event = OrderPlaced {
        address: "Elm Street 1".to_string(),
    };
    let of_it = ctx.clone().because_of(event.clone());
    assert_eq!(of_it.event().unwrap().as_deref(), Some(&event));
    let deleted = ctx.clone().because_deleted();
    assert!(deleted.event_deleted());
    assert_eq!(deleted.event::<OrderPlaced>(), Ok(None));
    let verdict = || block_on_ready(booker.order_placed_verdict(&event, &ctx));
    assert!(matches!(verdict(), Ok(Verdict::Deliver)));
    let outputs = block_on_ready(booker.order_placed(&event, &ctx)).unwrap();
    assert_eq!(outputs.into_outputs().unwrap().len(), 2);
    assert_eq!(booker.carrier.books().booked[0].0, key);
    assert!(matches!(verdict(), Ok(Verdict::Skip(_))));
}

/// Why (C-0994, component-options.md section 4): the order records more than a
/// reactor names. The generated code answers for it: there is no act, so its
/// verdict skips, with nothing to send, and none of the author's functions is
/// called.
#[test]
fn an_event_that_a_reactor_does_not_name_is_skipped_without_its_author() {
    use angzarr_embedded::Deadline;
    use angzarr_embedded::angzarr_router::cpb::{
        ReactorService as _, ReactorTrigger, ReactorVerdict, VerdictRequest, verdict_request,
    };
    let store = Mem::new();
    place(&store, &with(Watched::default()), 1, "Elm Street 1");
    let pages = pages(&store, &order()).expect("the booking is recorded");
    let unnamed = ReactorTrigger {
        trigger: Some(angzarr_embedded::v1::EventBook {
            cover: Some(order()),
            pages: pages[1..].to_vec(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let watched = Watched::default();
    let reactor = adapters::ShipmentBooker(watched.clone());
    let request = VerdictRequest {
        cause: Some(verdict_request::Cause::Trigger(unnamed.clone())),
    };
    let verdict = block_on_ready(reactor.verdict(&request, Deadline::NONE)).unwrap();
    assert_eq!(verdict.verdict(), ReactorVerdict::Skip);
    assert_eq!(verdict.outputs, []);
    let acted = block_on_ready(reactor.react(&unnamed, Deadline::NONE)).unwrap();
    assert_eq!(acted.outputs, []);
    assert_eq!(watched.calls(), []);
}
