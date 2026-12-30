//! The program that is built to delete.

use std::net::SocketAddr;
use std::sync::Arc;

use angzarr_component_serve_app::adapters;
use angzarr_component_serve_app::domain::shop::v1::{
    Bug, OrderPlaced, Outputs, ReactorContext, Receipts, ReceiptsSends, Verdict,
};
use angzarr_embedded::angzarr_ports::{RuntimeStore as _, Suspended, Suspension};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::EndStreamRequest;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::delete_stream_response::Outcome;
use angzarr_embedded::{StreamRef, Timestamp};
use angzarr_embedded_host::TokioTime;
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection, PgPool};
use angzarr_store_postgres::{PostgresConnections, PostgresStore, Settings};
use tokio::io::copy;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use super::*;
use crate::callers::stock;

const RECEIPTS: &str = "reactor-order-receipt";
const DELETED: &str = "io.angzarr.v1.StreamDeleted";

/// A reactor that says which stream it was told is deleted.
struct Told(mpsc::UnboundedSender<Cover>);

impl Receipts for Told {
    async fn order_placed_verdict(
        &self,
        _: &OrderPlaced,
        _: &ReactorContext,
    ) -> Result<Verdict<Outputs<ReceiptsSends>>, Bug> {
        Ok(Verdict::Deliver)
    }

    async fn order_placed(
        &self,
        _: &OrderPlaced,
        _: &ReactorContext,
    ) -> Result<Outputs<ReceiptsSends>, Bug> {
        Ok(Outputs::new())
    }

    async fn stream_deleted(&self, ctx: &ReactorContext) -> Result<Outputs<ReceiptsSends>, Bug> {
        let stream = ctx.trigger().stream.clone().expect("a stream");
        self.0.send(stream).expect("the test runs");
        Ok(Outputs::new())
    }
}

/// Whether `text` is anywhere in the rows of the database at `url`, whatever its table:
/// Postgres writes bytes as hexadecimal.
async fn holds(url: &str, text: &str) -> bool {
    let mut database = PgConnection::connect(url).await.expect("Postgres answers");
    let tables = "SELECT quote_ident(table_name) FROM information_schema.tables \
                  WHERE table_schema = current_schema()";
    let tables = sqlx::query_scalar(tables).fetch_all(&mut database).await;
    let tables: Vec<String> = tables.expect("the tables");
    let hex: String = text.bytes().map(|byte| format!("{byte:02x}")).collect();
    for table in tables {
        let rows = format!("SELECT EXISTS (SELECT 1 FROM {table} r WHERE r::text LIKE '%{hex}%')");
        let rows = sqlx::query_scalar(sqlx::AssertSqlSafe(rows));
        if rows.fetch_one(&mut database).await.expect("read") {
            return true;
        }
    }
    false
}

/// The projector wrote that a stock is deleted.
async fn shown(world: &World) {
    let told = async || {
        let lines = world.written.all();
        lines
            .iter()
            .any(|line| line == "deleted a stock")
            .then_some(())
    };
    until("the projector is told", told).await;
}

/// Why (AGG-DELETE-001): a person asks that his data go. It is to be gone from the
/// database, and each handler, in a pod of its own, is to hear of it, or it would show
/// for good what is deleted. Asked again, it is still done.
#[tokio::test(flavor = "multi_thread")]
async fn an_operator_removes_a_stream_and_each_handler_is_told() {
    let mut world = World::open("deleted", Broker::nats()).await;
    world.adds(RECEIPTS, RECEIPTS, Vec::new()).await;
    let (reactor, mut reactors) = mpsc::unbounded_channel();
    world.stand_in(RECEIPTS, adapters::Receipts(Told(reactor)));
    world.callers.orders(1, "samovar", 3).await;
    world.callers.receives("lamp", 5).await;
    let database = world.database("order");
    assert!(holds(&database, "samovar").await);

    for (component, stream) in [
        ("order", order(1)),
        ("order", order(1)),
        ("stock", stock("lamp")),
    ] {
        let answered = asked(world.management(component), request(stream)).await;
        let outcome = answered.expect("it deletes").outcome;
        assert!(matches!(outcome, Some(Outcome::Deleted(_))), "{outcome:?}");
    }
    assert_eq!(world.callers.events(1).await.expect("read"), [DELETED]);
    let gone = async || (!holds(&database, "samovar").await).then_some(());
    until("no row holds it", gone).await;
    let told = tokio::time::timeout(crate::program::SAFETY_NET, reactors.recv()).await;
    assert_eq!(told.expect("the reactor is told"), Some(order(1)));
    shown(&world).await;
}

/// Why (BUS-STUCK-008, STORE-DELETE-001): the stock that an order asks for may be over, in
/// another pod, and no wait brings it back: each order after it is to go on, with a dead
/// letter for a person. That has the order's event in it, in the policy's own database,
/// which the order's delete does not reach: it is to go with what the broker tells of the
/// delete, though the policy is suspended and handed nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_of_a_stock_that_is_over_holds_none_up_and_goes_with_its_delete() {
    let world = World::open("over", Broker::nats()).await;
    for item in ["lamp", "rug", "chair"] {
        world.callers.receives(item, 5).await;
    }
    let ends = EndStreamRequest {
        stream: Some(stock("lamp")),
        request_id: Some(Uuid::from_bytes([8; 16])),
        ..Default::default()
    };
    let mut admin = StreamAdminServiceClient::new(channel(world.management("stock")));
    admin.end_stream(ends).await.expect("ended");
    let deleted = asked(world.management("stock"), request(stock("rug"))).await;
    deleted.expect("deleted");

    world.callers.orders(1, "lamp", 3).await;
    world.callers.orders(2, "rug", 3).await;
    for n in [1, 2] {
        let added = world.callers.adds(n, "chair", 100 + n).await;
        assert_eq!(added, Ok(()));
    }
    assert_eq!(world.reserved("chair", 2).await, [1, 1], "each goes on");
    let database = world.database(POLICY);
    let counts = dead_letters_and_position(&world).await;
    assert_eq!(counts, (2, 2), "one for each stock that is over");
    for item in ["lamp", "rug"] {
        assert!(holds(&database, item).await, "{item}");
    }

    let pool = PgPool::connect(&database).await.expect("Postgres answers");
    let connections = PostgresConnections::new(pool, Arc::new(TokioTime::new()));
    let store = PostgresStore::open(connections, Settings::default()).await;
    let suspended = order(1);
    let suspended = StreamRef::try_from(&suspended).expect("a stream");
    let suspended = Suspended {
        suspension: Suspension::of_stream(suspended, POLICY),
        since: Timestamp::UNIX_EPOCH,
    };
    let store = store.expect("opened");
    (store.suspend(&suspended).await).expect("suspended");
    for (n, item) in [(1, "lamp"), (2, "rug")] {
        let deleted = asked(world.management("order"), request(order(n))).await;
        deleted.expect("deleted");
        let gone = async || (!holds(&database, item).await).then_some(());
        until("the policy's database has nothing of it", gone).await;
    }
    assert_eq!(dead_letters_and_position(&world).await.0, 0);
    world.close().await;
}

/// Why (HANDLER-DELETE-001): a policy's answer may be a delete, wherever the stream is.
/// It takes the road of the policy's commands, and the stock's own handler hears of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_policys_delete_removes_a_stream_of_another_pod() {
    let world = World::open("policys", Broker::nats()).await;
    world.callers.receives("lamp", 5).await;
    world.callers.recalls(1, "lamp").await;
    let deleted = async || (world.callers.all_of("lamp").await).filter(|all| all == &[DELETED]);
    until("the stock is deleted", deleted).await;
    shown(&world).await;
    // An operator's is not taken there by this program either.
    let refused = asked(world.calls("order"), request(order(1))).await;
    let refused = refused.expect_err("an operator's");
    assert_eq!(refused.key, "angzarr-coordinator-app-operators-call");
    world.close().await;
}

/// A way to `there` that hands on what is sent, and nothing that is answered before it
/// is `open`: its address.
async fn silent_way(there: SocketAddr, open: watch::Receiver<bool>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bound");
    let at = listener.local_addr().expect("an address");
    tokio::spawn(async move {
        while let Ok((mut caller, _)) = listener.accept().await {
            let mut open = open.clone();
            tokio::spawn(async move {
                // Refused while nobody is there, and the caller hears that it is closed.
                let Ok(mut called) = TcpStream::connect(there).await else {
                    return;
                };
                let (mut asks, mut hears) = caller.split();
                let (mut answers, mut takes) = called.split();
                let answered = async {
                    if *open.borrow_and_update() {
                        return copy(&mut answers, &mut hears).await;
                    }
                    // Heard by nobody: read to its end, which is the coordinator's.
                    copy(&mut answers, &mut tokio::io::sink()).await
                };
                tokio::select! {
                    _ = copy(&mut asks, &mut takes) => {}
                    _ = answered => {}
                }
            });
        }
    });
    at
}

/// Why: the target may die with the stream deleted and nothing said of it. The policy
/// cannot know, and asks again: it is to hear that it is done, not that there is nothing
/// to delete it from, and no dead letter is left.
#[tokio::test(flavor = "multi_thread")]
async fn a_target_that_dies_before_it_answers_has_the_delete_done() {
    let mut world = World::open("unanswered", Broker::nats()).await;
    world.callers.receives("lamp", 5).await;
    let (opens, open) = watch::channel(false);
    let way = silent_way(world.calls("stock"), open).await;
    let address = ("ANGZARR_COORDINATOR_ADDRESS_STOCK", format!("http://{way}"));
    world.settings = vec![address];
    world.restart_coordinator(POLICY, &Lines::default()).await;
    world.callers.recalls(1, "lamp").await;
    let deleted = async || (world.callers.all_of("lamp").await).filter(|all| all == &[DELETED]);
    until(
        "the stock is deleted, and the policy has not heard",
        deleted,
    )
    .await;
    assert_eq!(
        dead_letters_and_position(&world).await,
        (0, 0),
        "the policy waits for the answer"
    );

    world.settings.clear();
    world.kill("stock");
    opens.send_replace(true);
    world.start("stock");
    world.works("stock").await;
    let done = async || (dead_letters_and_position(&world).await == (0, 1)).then_some(());
    until("the policy's event is handled", done).await;
    let all = world.callers.all_of("lamp").await.expect("read");
    assert_eq!(all, [DELETED], "deleted once");
}

/// How many dead letters the policy has, and how many streams it has a position on.
async fn dead_letters_and_position(world: &World) -> (i64, i64) {
    let database = world.database(POLICY);
    let mut database = PgConnection::connect(&database)
        .await
        .expect("Postgres answers");
    let mut counts = Vec::new();
    for table in ["dead_letters", "positions"] {
        let count = format!("SELECT count(*) FROM {table}");
        let count = sqlx::query_scalar(sqlx::AssertSqlSafe(count)).fetch_one(&mut database);
        counts.push(count.await.expect("counted"));
    }
    (counts[0], counts[1])
}
