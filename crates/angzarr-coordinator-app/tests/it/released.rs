//! What a caller sees of a release: the order's old pod ends while it is called, and a
//! new one, which is ready, has taken its place at the address that the callers know.

use std::net::SocketAddr;
use std::time::Duration;

use angzarr_component_serve_app::adapters;
use angzarr_component_serve_app::domain::shop::v1::{
    AwaitPayment, AwaitPaymentEmits, Bug, Context, Failed, ItemRecalled, Order, OrderLapsed,
    OrderPaid, OrderPlaced, OrderRecordAlarmEmits, OrderShort, PageContext, PaymentAwaited,
    PlaceOrder, PlaceOrderEmits, RecallItem, RecallItemEmits, RecordAlarm, RecordPaid,
    RecordPaidEmits, RecordShortage, RecordShortageEmits, Unrefusable,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::callers::Callers;
use crate::world::{Broker, World};

const NEXT: &str = "next-order";

/// What the order takes its time for.
const SLOW: &str = "sideboard";

/// Longer than a pod that ends is still called for.
const LONG: Duration = Duration::from_secs(4);

/// The usual order, which takes its time for one item.
#[derive(Clone, Debug, Default)]
struct Slow;

impl Order for Slow {
    fn place_order(
        &self,
        cmd: &PlaceOrder,
        _: &Context,
    ) -> Result<PlaceOrderEmits<Self>, Failed<Unrefusable>> {
        if cmd.item == SLOW {
            // The callers are on this runtime too.
            tokio::task::block_in_place(|| std::thread::sleep(LONG));
        }
        let (item, quantity) = (cmd.item.clone(), cmd.quantity);
        Ok(OrderPlaced { item, quantity }.into())
    }

    fn recall_item(
        &self,
        cmd: &RecallItem,
        _: &Context,
    ) -> Result<RecallItemEmits<Self>, Failed<Unrefusable>> {
        let item = cmd.item.clone();
        Ok(ItemRecalled { item }.into())
    }

    fn record_shortage(
        &self,
        fact: &RecordShortage,
        _: &Context,
    ) -> Result<RecordShortageEmits, Bug> {
        Ok(OrderShort { left: fact.left }.into())
    }

    fn record_paid(&self, fact: &RecordPaid, _: &Context) -> Result<RecordPaidEmits, Bug> {
        Ok(OrderPaid { cents: fact.cents }.into())
    }

    fn await_payment(
        &self,
        cmd: &AwaitPayment,
        _: &Context,
    ) -> Result<AwaitPaymentEmits<Self>, Failed<Unrefusable>> {
        Ok(PaymentAwaited { pay_by: cmd.pay_by }.into())
    }

    fn record_alarm(&self, _: &RecordAlarm, _: &Context) -> Result<OrderRecordAlarmEmits, Bug> {
        Ok(OrderRecordAlarmEmits::none())
    }

    fn apply_payment_awaited(_: &mut Self, _: &PaymentAwaited, _: &PageContext<'_>) {}

    fn apply_order_lapsed(_: &mut Self, _: &OrderLapsed, _: &PageContext<'_>) {}

    fn apply_order_paid(_: &mut Self, _: &OrderPaid, _: &PageContext<'_>) {}

    fn apply_order_placed(_: &mut Self, _: &OrderPlaced, _: &PageContext<'_>) {}

    fn apply_item_recalled(_: &mut Self, _: &ItemRecalled, _: &PageContext<'_>) {}

    fn apply_order_short(_: &mut Self, _: &OrderShort, _: &PageContext<'_>) {}
}

/// The one address of a component's pods, as a Service of Kubernetes is: a connection
/// goes to the pod that it is for as it is made, and stays there.
struct Service {
    at: SocketAddr,
    pod: watch::Sender<SocketAddr>,
}

impl Service {
    async fn of(pod: SocketAddr) -> Service {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
        let at = listener.local_addr().expect("bound");
        let (pod, now) = watch::channel(pod);
        tokio::spawn(async move {
            while let Ok((mut caller, _)) = listener.accept().await {
                let pod = *now.borrow();
                tokio::spawn(async move {
                    // One that a pod does not take is closed at once.
                    let Ok(mut pod) = TcpStream::connect(pod).await else {
                        return;
                    };
                    let at_once = (caller.set_nodelay(true)).and(pod.set_nodelay(true));
                    at_once.expect("a connection");
                    let _ = tokio::io::copy_bidirectional(&mut caller, &mut pod).await;
                });
            }
        });
        Service { at, pod }
    }
}

/// How soon a caller asks again, and how often at most.
const AGAIN: Duration = Duration::from_millis(50);
const TRIES: usize = 3;

/// What `call` was told each time that it was not answered; none, once it was.
async fn told(call: impl AsyncFn() -> Result<(), String>) -> Result<Vec<String>, Vec<String>> {
    let mut told = Vec::new();
    while told.len() < TRIES {
        match call().await {
            Ok(()) => return Ok(told),
            Err(why) => told.push(why),
        }
        tokio::time::sleep(AGAIN).await;
    }
    Err(told)
}

/// `call`, given how many there were before, made one after another until `over`: how many,
/// and what those were told that had to be asked again.
async fn all_through(
    over: watch::Receiver<bool>,
    call: impl AsyncFn(u32) -> Result<(), String>,
) -> (u32, Vec<String>) {
    let (mut calls, mut again) = (0, Vec::new());
    while !*over.borrow() {
        match told(async || call(calls).await).await {
            Ok(told) => again.extend(told),
            Err(told) => panic!("call {calls} was not answered: {told:?}"),
        }
        calls += 1;
    }
    (calls, again)
}

/// Why: a program that reads or orders keeps its connection, and a release is nothing that
/// it did. Were its old pod to refuse it while a new one is ready, each release would shut
/// it out for as long as the old one has something in hand. What the pod has as it ends is
/// answered, and so is what comes while it ends. Only a call that is sent in the very moment
/// in which its connection ends may be lost with it, and is answered when it is asked again.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_shuts_no_caller_out() {
    let mut world = World::open("released", Broker::nats()).await;
    world.adds(NEXT, "order", Vec::new()).await;
    world.stand_in("order", adapters::Order(Slow));
    let service = Service::of(world.calls("order")).await;
    let callers = Callers::at(service.at, world.calls("stock"));
    callers.receives("lamp", 1_000_000).await;
    callers.orders(1, "lamp", 1).await;

    let (is_over, over) = watch::channel(false);
    let released = async {
        service.pod.send_replace(world.calls(NEXT));
        let mut drain = world.drain("order");
        tokio::time::sleep(LONG / 2).await;
        let slow = callers.adds(3, SLOW, 3).await;
        assert!(drain.ended().await.success());
        assert!(world.terminate("order").await.success());
        tokio::time::sleep(Duration::from_millis(500)).await;
        is_over.send_replace(true);
        slow
    };
    let ((reads, unread), (orders, unordered), slow) = tokio::join!(
        all_through(over.clone(), async |_| callers.finds(1).await),
        all_through(over, async |n| callers.adds(100 + n, "lamp", 100 + n).await),
        released,
    );
    println!("{reads} reads, asked again after {unread:?}");
    println!("{orders} orders, asked again after {unordered:?}");
    assert_eq!(slow, Ok(()), "what it had in hand");
    let stopped = |why: &&String| why.contains("COMPONENT_STOPPED");
    assert_eq!(unread.iter().chain(&unordered).find(stopped), None);
}
