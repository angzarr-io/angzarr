//! The order's coordinator with a second program beside it, the order's upcaster: an order
//! whose event was stored in the form of a time when the shop took one of an item.

use angzarr_embedded::v1::RuntimeCondition;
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

/// C-2510, and what an outage of the upcaster is: the order's coordinator is ready without
/// it, and says that it is away. An order of today goes on; the old one waits, and goes on
/// once the upcaster is there, with no restart. So again when it was killed.
///
/// Why: Kubernetes starts the two in no promised moment and restarts each by itself. Were
/// all orders refused meanwhile, a fault in a program that few of them need would close
/// the shop.
// @spec C-2510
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
        assert!(world.callers.adds(2, "lamp", command).await, "one of today");
        assert!(
            !world.callers.adds(1, "lamp", command + 1).await,
            "it waits"
        );
        assert_eq!(world.callers.events(1).await, None, "nor is it read");

        let upcaster = world.program("agg-order-upcaster", &beside);
        let taken = async || (world.callers.adds(1, "lamp", command + 1).await).then_some(());
        until("the old order goes on", taken).await;
        assert_eq!(says(at, AWAY).await, Some(false));
        let events = world.callers.events(1).await.expect("read");
        assert_eq!(events, vec![PLACED; outage + 1], "each as of today");
        drop(upcaster);
        command += 10;
    }
    world.close().await;
}

/// C-2511: whatever is at the address of the other is refused with one alert that says
/// why. An upcaster in the place of the order's own program: the coordinator is not ready.
/// That program in the place of the upcaster: it is.
///
/// Why: both are addresses in one pod, and a deployment can mix them up. The coordinator
/// would else send orders to a program that decides nothing, or old events to one that
/// does not know them.
// @spec C-2511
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
