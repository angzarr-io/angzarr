//! A coordinator with a second program beside it, its component's upcaster, and an order
//! from the time when the shop took one of an item: the order's, which has the event stored
//! so, and the policy's, for which it waited in the broker so.

use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve_app::domain::shop::v1::OrderPlaced;
use angzarr_component_serve_app::wire::shop::v0::OrderPlaced as OldOrderPlaced;
use angzarr_component_serve_app::{adapters, default_order::DefaultOrder};
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService, handle_response::Answer};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::markup::decode_message;
use angzarr_embedded::v1::{RuntimeCondition, component_descriptor::Kind};
use angzarr_embedded::{BoxFuture, Logic, Misconfigured, Register as _, Registry, pack};
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};

use crate::callers::{id, of_long_ago, says};
use crate::program::{Lines, health, until};
use crate::world::{Broker, World};

const PLACED: &str = "shop.v1.OrderPlaced";
const AWAY: RuntimeCondition = RuntimeCondition::UpcasterUnavailable;
const REFUSED: &str = "ANGZARR_REASON_DESCRIPTOR_NO_KIND";

/// The first event of order `n` as it would have been stored in the old form: `world`'s
/// order does not run.
async fn stored_long_ago(world: &World, n: u32) {
    let mut database = PgConnection::connect(&world.database("order")).await;
    let database = database.as_mut().expect("Postgres answers");
    let root = id(n).value.to_vec();
    let page = sqlx::query_scalar("SELECT page FROM events WHERE root = $1 AND sequence = 0");
    let page: Vec<u8> = (page.bind(&root).fetch_one(&mut *database).await).expect("an event");
    let change = sqlx::query("UPDATE events SET page = $1 WHERE root = $2 AND sequence = 0");
    let change = change.bind(of_long_ago(&page)).bind(&root);
    change.execute(&mut *database).await.expect("changed");
    let forget = sqlx::query("DELETE FROM snapshots WHERE root = $1").bind(&root);
    forget.execute(database).await.expect("forgotten");
}

/// How many alerts for `reason` are among `lines`.
fn alerts(lines: &Lines, reason: &str) -> usize {
    let is_one = |line: &&String| line.starts_with("ERROR") && line.contains(reason);
    lines.all().iter().filter(is_one).count()
}

/// C-2525, and what an outage of the upcaster is: the order's coordinator is ready without
/// it, and says that it is away. An order of today goes on; the old one waits, and goes on
/// once the upcaster is there, with no restart. So again when it was killed.
///
/// Why: Kubernetes starts the two in no promised moment and restarts each by itself. Were
/// all orders refused meanwhile, a fault in a program that few of them need would close
/// the shop.
// @spec C-2525
#[tokio::test(flavor = "multi_thread")]
async fn only_an_old_order_waits_for_the_upcaster() {
    let mut world = World::open("upcaster", Broker::nats()).await;
    world.callers.receives("lamp", 100).await;
    for n in [1, 2] {
        world.callers.orders(n, "lamp", 1).await;
    }
    assert_eq!(world.reserved("lamp", 2).await, [1, 1]);
    world.stop("order").await;
    stored_long_ago(&world, 1).await;

    let beside = world.socket_of("order-upcaster");
    let named = beside.to_string_lossy().to_string();
    world.settings.push(("ANGZARR_UPCASTER_SOCKET", named));
    world.start("order");
    world.works("order").await;
    let at = world.management("order");
    let mut command = 1000;
    for outage in 1..=2 {
        let away = async || says(at, AWAY).await.filter(|away| *away);
        until("it says that its upcaster is away", away).await;
        assert_eq!(health(at, "angzarr-readiness").await, Some(true));
        let today = world.callers.adds(2, "lamp", command).await;
        assert_eq!(today, Ok(()), "one of today");
        assert!(
            world.callers.adds(1, "lamp", command + 1).await.is_err(),
            "it waits"
        );
        assert_eq!(world.callers.events(1).await, None, "nor is it read");

        let upcaster = world.program("agg-order-upcaster", &beside);
        let taken = async || world.callers.adds(1, "lamp", command + 1).await.ok();
        until("the old order goes on", taken).await;
        assert_eq!(says(at, AWAY).await, Some(false));
        let events = world.callers.events(1).await.expect("read");
        assert_eq!(events, vec![PLACED; outage + 1], "each as of today");
        drop(upcaster);
        command += 10;
    }
    world.close().await;
}

/// C-2526: whatever is at the address of the other is refused with one alert that says
/// why. An upcaster in the place of the order's own program: the coordinator is not ready.
/// That program in the place of the upcaster: it is.
///
/// Why: both are addresses in one pod, and a deployment can mix them up. The coordinator
/// would else send orders to a program that decides nothing, or old events to one that
/// does not know them.
// @spec C-2526
#[tokio::test(flavor = "multi_thread")]
async fn a_program_in_the_others_place_is_refused() {
    let mut world = World::open("misplaced", Broker::nats()).await;
    let at = world.management("order");
    let beside = world.socket_of("order-upcaster");
    let named = beside.to_string_lossy().to_string();

    let business = world.program("agg-order", &beside);
    world.settings = vec![("ANGZARR_UPCASTER_SOCKET", named.clone())];
    let lines = Lines::default();
    world.restart_coordinator("order", &lines).await;
    let refused = async |lines: &Lines| {
        let refused = async || (alerts(lines, REFUSED) > 0).then_some(());
        until("it is refused", refused).await;
        assert_eq!(alerts(lines, REFUSED), 1);
    };
    refused(&lines).await;
    assert_eq!(health(at, "angzarr-readiness").await, Some(true));
    assert_eq!(says(at, AWAY).await, Some(true));
    drop(business);

    let _upcaster = world.program("agg-order-upcaster", &beside);
    world.settings = vec![("ANGZARR_SOCKET", named)];
    let lines = Lines::default();
    world.replace_coordinator("order", &lines).await;
    refused(&lines).await;
    assert_eq!(health(at, "angzarr-readiness").await, Some(false));
}

/// The order's logic as it was when the shop took one of an item.
struct OfThen(Arc<dyn CommandHandlerService>);

impl CommandHandlerService for OfThen {
    fn handle<'a>(
        &'a self,
        call: &'a cpb::HandleCall,
        within: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            let mut response = self.0.handle(call, within).await?;
            if let Some(Answer::Accepted(accepted)) = &mut response.answer {
                for event in &mut accepted.events {
                    let placed = decode_message::<OrderPlaced>(event).expect("decoded");
                    let item = placed.expect("an OrderPlaced").item.clone();
                    *event = pack(&OldOrderPlaced { item });
                }
            }
            Ok(response)
        })
    }

    fn record<'a>(
        &'a self,
        call: &'a cpb::RecordCall,
        within: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        self.0.record(call, within)
    }
}

/// The order's program of the release before, which records the old form.
fn of_then(registry: &mut Registry) -> Result<(), Misconfigured> {
    const OLD: &str = "shop.v0.OrderPlaced";
    let mut usual = Registry::new();
    adapters::Order(DefaultOrder::default()).register(&mut usual)?;
    let mut descriptor = usual.descriptors()[0].clone();
    let Some(Kind::Aggregate(order)) = &mut descriptor.kind else {
        panic!("an aggregate");
    };
    let events = order.events.iter_mut().map(|event| &mut event.type_name);
    let emits = order
        .commands
        .iter_mut()
        .flat_map(|command| &mut command.emits);
    for name in events.chain(emits).filter(|name| *name == PLACED) {
        *name = OLD.to_string();
    }
    let Some(Logic::Aggregate(logic)) = usual.logic() else {
        panic!("an aggregate");
    };
    let added = registry.described_handler("order", OfThen(logic), descriptor);
    added.map(drop)
}

/// C-2522: an order was placed in the old form, and waits in the broker while the policy's
/// pod is replaced by one whose program knows the form of today alone. That release's
/// upcaster, which comes last, brings it the order as one of today.
///
/// Why: the policy would answer an event that it does not know with nothing, its place in
/// the stream would move on, and no stock would ever be reserved for the order: nobody
/// would hear of it.
async fn an_order_that_waited_over_a_release_is_reserved(name: &str, broker: Broker) {
    const POLICY: &str = "policy-order-stock";
    let mut world = World::open(name, broker).await;
    world.callers.receives("lamp", 100).await;
    world.callers.orders(1, "lamp", 3).await;
    assert_eq!(world.reserved("lamp", 1).await, [3]);

    world.stop(POLICY).await;
    world.stand_in("order", of_then);
    world.callers.orders(2, "lamp", 5).await;
    let beside = world.socket_of("policy-upcaster");
    let named = beside.to_string_lossy().to_string();
    world.settings.push(("ANGZARR_UPCASTER_SOCKET", named));
    world.start(POLICY);
    world.works(POLICY).await;
    let at = world.management(POLICY);
    let away = async || says(at, AWAY).await.filter(|away| *away);
    until("it says that its upcaster is away", away).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(world.reserved("lamp", 1).await, [3], "the old order waits");

    let _upcaster = world.program("policy-order-stock-upcaster", &beside);
    // Of old, an order was one of its item.
    assert_eq!(world.reserved("lamp", 2).await, [1, 3]);
    assert_eq!(says(at, AWAY).await, Some(false));
    world.close().await;
}

// @spec C-2522
#[tokio::test(flavor = "multi_thread")]
async fn an_order_that_waited_over_a_release_is_reserved_over_nats() {
    an_order_that_waited_over_a_release_is_reserved("waited_nats", Broker::nats()).await;
}

// @spec C-2522
#[tokio::test(flavor = "multi_thread")]
async fn an_order_that_waited_over_a_release_is_reserved_over_rabbitmq() {
    an_order_that_waited_over_a_release_is_reserved("waited_rabbitmq", Broker::RabbitMq).await;
}
