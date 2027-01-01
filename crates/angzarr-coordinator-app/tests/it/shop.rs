//! A business as it runs in a cluster, each step in another program.

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use angzarr_component_serve_app::{adapters, default_stock::DefaultStock};
use angzarr_coordinator_app::{Inside, Program as Coordinating, Tables, Work};
use angzarr_embedded::{BoxFuture, Registry};
use angzarr_embedded_host::TokioTime;
use angzarr_store_postgres::sqlx::{self, Connection as _, PgConnection};
use coded_diagnostic::{Diagnostic as _, Report};

use crate::COORDINATOR;
use crate::ports::free;
use crate::program::{Lines, Program, until};
use crate::world::{Broker, World, database, through};

const PLACED: &str = "shop.v1.OrderPlaced";
const SHORT: &str = "shop.v1.OrderShort";
const POLICY: &str = "policy-order-stock";

/// More tries than somebody is told after.
const TRIES: usize = 4;

/// Why: whoever runs angzarr chooses the broker, and what the business sees must not
/// depend on it.
#[tokio::test(flavor = "multi_thread")]
async fn the_shop_runs_over_nats() {
    trades(World::open("nats", Broker::nats()).await).await;
}

/// Why: as over NATS.
#[tokio::test(flavor = "multi_thread")]
async fn the_shop_runs_over_rabbitmq() {
    trades(World::open("rabbitmq", Broker::RabbitMq).await).await;
}

/// Why (866): a company that runs PgBouncer before its databases has every component
/// behind it, on a few connections that they take turns with. A component that lost its
/// own schema there would take another's events, and nothing would say so.
#[tokio::test(flavor = "multi_thread")]
async fn the_shop_runs_in_one_database_through_a_pooler() {
    let shared = database("pooled").await;
    let pooled = Some(through("TRANSACTION", &shared));
    trades(World::open_in("pooled", Broker::nats(), pooled).await).await;
    let mut asks = PgConnection::connect(&shared).await.expect("it answers");
    let stray = "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'";
    let stray = sqlx::query_scalar::<_, i64>(stray).fetch_one(&mut asks);
    assert_eq!(stray.await.expect("read"), 0);
}

/// Why (912): a pooler that mixes up what its clients send cannot be made safe from here,
/// so the program does not start. Were it to wait as for a database that is away, nobody
/// would learn what to set.
#[tokio::test]
async fn a_pooler_that_mixes_up_statements_ends_the_program_and_is_told_what_to_set() {
    let store = database("mixed").await;
    assert!(migrated(&store, Some("agg-order")).await.0, "without it");
    let lines = Lines::default();
    let mut command = nowhere(&through("UNTRACKED", &store));
    command.env("ANGZARR_STORE_SCHEMA", "agg-order");
    let mut program = Program::started(&mut command, &lines);
    assert_eq!(program.ended().await.code(), Some(1));
    let said = async || (lines.all().into_iter()).find(|s| s.contains("max_prepared_statements"));
    until("it says what to set", said).await;
}

/// Why (C-2457, ruling 690): a pod's coordinator answers some seconds before its program
/// is there. An order that comes then has not failed: it waits for as long as that takes,
/// and nobody has to put it back from the DLQ.
#[tokio::test(flavor = "multi_thread")]
async fn an_order_waits_for_a_stock_whose_program_comes_late() {
    let mut world = World::open("late", Broker::nats()).await;
    world.callers.receives("lamp", 5).await;
    let lines = Lines::default();
    world.restart_coordinator(POLICY, &lines).await;
    world.loses("stock");
    world.replace_coordinator("stock", &Lines::default()).await;
    world.callers.orders(1, "lamp", 3).await;
    let refused = |line: &&String| {
        let early = "outcome=\"failed\" reason=\"DISTRIBUTED_REASON_COMPONENT_NOT_REGISTERED\"";
        line.contains(early)
    };
    let tried = async || (lines.all().iter().filter(refused).count() > TRIES).then_some(());
    until("the order is tried on", tried).await;

    world.stand_in("stock", adapters::Stock(DefaultStock::default()));
    assert_eq!(world.reserved("lamp", 1).await, [3]);
    world.close().await;
}

async fn trades(mut world: World) {
    an_order_is_reserved_or_told_that_the_stock_is_short(&world).await;
    a_policy_that_dies_handles_each_order_once(&mut world).await;
    an_order_is_accepted_without_the_broker(&mut world).await;
    a_release_under_load_loses_nothing(&mut world).await;
    an_order_is_taken_by_a_coordinator_that_is_to_end(&world).await;
    world.close().await;
}

/// Why: every step crosses from one program into another, two of them over the broker;
/// were any lost, the customer would wait for ever.
async fn an_order_is_reserved_or_told_that_the_stock_is_short(world: &World) {
    world.callers.receives("lamp", 5).await;
    world.callers.orders(1, "lamp", 3).await;
    assert_eq!(world.reserved("lamp", 1).await, [3]);
    world.callers.orders(2, "lamp", 4).await;
    let short = async || {
        world
            .callers
            .events(2)
            .await
            .filter(|events| events.len() > 1)
    };
    assert_eq!(until("the order is told", short).await, [PLACED, SHORT]);
    assert_eq!(world.callers.events(1).await.expect("read"), [PLACED]);
    assert_eq!(
        world.reserved("lamp", 1).await,
        [3],
        "the refused one is none"
    );
}

/// Why: a machine dies in the middle of the work. What the policy had, another copy of
/// it does, and what it had done is not done again: stock is not reserved twice.
async fn a_policy_that_dies_handles_each_order_once(world: &mut World) {
    world.callers.receives("chair", 1000).await;
    for n in 11..=30 {
        world.callers.orders(n, "chair", n).await;
        if n == 20 {
            world.kill(POLICY);
        }
    }
    world.start(POLICY);
    assert_eq!(
        world.reserved("chair", 20).await,
        (11..=30).collect::<Vec<_>>()
    );
}

/// Why: the broker's end must not be the shop's. An order is accepted and kept without
/// it, and handled once it is back.
async fn an_order_is_accepted_without_the_broker(world: &mut World) {
    world.callers.receives("table", 1000).await;
    world.broker.kill();
    world.callers.orders(31, "table", 7).await;
    assert_eq!(world.callers.events(31).await.expect("read"), [PLACED]);
    world.broker.start();
    assert_eq!(world.reserved("table", 1).await, [7]);
}

/// Why: a release stops every program while customers order. An order that is accepted
/// is reserved, and once; one whose answer was lost is sent again and is no second one.
async fn a_release_under_load_loses_nothing(world: &mut World) {
    world.callers.receives("sofa", 100_000_000).await;
    let customers = world.callers.clone();
    let over = AtomicBool::new(false);
    let ordering = async {
        let mut ordered = Vec::new();
        for n in 1001.. {
            customers.orders(n, "sofa", n).await;
            ordered.push(n);
            if over.load(Ordering::Relaxed) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        ordered
    };
    let policy = Lines::default();
    world.restart_coordinator(POLICY, &policy).await;
    // `helm upgrade` ends the stock and the policy that sends to it at nearly the same time:
    // so here orders wait for the stock as the policy's copy ends, and only the broker still
    // has them.
    let waits = async || {
        let waits = |line: &String| line.contains("outcome=\"failed\"");
        (policy.all().iter().filter(|line| waits(line)).count() > TRIES).then_some(())
    };
    let released = async {
        for together in [
            &["order"][..],
            &["stock", POLICY],
            &["projector-stock-reservations"],
        ] {
            for component in together {
                world.stop(component).await;
                if *component == "stock" {
                    until("orders wait for the stock", waits).await;
                }
            }
            for component in together {
                world.start(component);
                world.works(component).await;
            }
        }
        over.store(true, Ordering::Relaxed);
    };
    let (ordered, ()) = tokio::join!(ordering, released);
    assert_eq!(world.reserved("sofa", ordered.len()).await, ordered);
    for n in ordered {
        assert_eq!(
            world.callers.events(n).await.expect("read"),
            [PLACED],
            "order {n}"
        );
    }
}

/// Why: Kubernetes sends customers to a pod for a moment after it began to end it, and
/// one who finds the pod gone waits for over a minute.
async fn an_order_is_taken_by_a_coordinator_that_is_to_end(world: &World) {
    let mut drain = world.drain("order");
    tokio::time::sleep(Duration::from_secs(1)).await;
    world.callers.orders(300, "sofa", 1).await;
    assert!(drain.ended().await.success(), "drained");
}

/// Why: a database is updated on request alone, so that an older copy that still runs is
/// not cut off by a newer one's start. What starts too early must say what to do, and end:
/// waiting would hide it.
#[tokio::test]
async fn a_database_without_its_migrations_ends_the_program() {
    let lines = Lines::default();
    let mut command = nowhere(&database("unmigrated").await);
    let mut program = Program::started(&mut command, &lines);
    assert_eq!(program.ended().await.code(), Some(1));
    let said = async || (lines.all().into_iter()).find(|said| said.contains("coordinator migrate"));
    until("it says what to run", said).await;
}

/// A coordinator on the database at `store`, its component and its broker nowhere.
fn nowhere(store: &str) -> Command {
    let mut command = Command::new(COORDINATOR);
    command
        .env("ANGZARR_SOCKET", "/nowhere/component.sock")
        .env("ANGZARR_STORE_URL", store)
        .env("ANGZARR_EVENT_BUS_URL", format!("nats://{}", free()))
        .env("ANGZARR_LISTEN", free().to_string())
        .env("ANGZARR_MANAGEMENT_LISTEN", free().to_string())
        .env("ANGZARR_DRAINED_LISTEN", free().to_string());
    command
}

/// `migrate` run for `schema` of the database at `store`, or as the address says: whether
/// it went well, and what it says.
async fn migrated(store: &str, schema: Option<&str>) -> (bool, Lines) {
    let lines = Lines::default();
    let mut migrate = Command::new(COORDINATOR);
    migrate.arg("migrate").env("ANGZARR_STORE_URL", store);
    if let Some(schema) = schema {
        migrate.env("ANGZARR_STORE_SCHEMA", schema);
    }
    let ended = Program::started(&mut migrate, &lines).ended().await;
    (ended.success(), lines)
}

/// Why (rulings 848, 849): an application has one database, and nobody makes a schema for
/// each of its components by hand. Were two of them given one, each would take the other's
/// events for its own.
#[tokio::test]
async fn components_share_a_database_each_in_a_schema_of_its_own() {
    let store = database("shared").await;
    for schema in ["agg-order", "agg-stock", "agg-order"] {
        assert!(migrated(&store, Some(schema)).await.0, "{schema}");
    }
    let mut asks = PgConnection::connect(&store).await.expect("it answers");
    let holds = "SELECT schemaname::text FROM pg_tables WHERE tablename = 'events' ORDER BY 1";
    let holds = sqlx::query_scalar::<_, String>(holds);
    let holds = holds.fetch_all(&mut asks).await.expect("read");
    assert_eq!(holds, ["agg-order", "agg-stock"]);
}

/// Why (849): a login of one's own often may not make a schema, and one that an address
/// names may not be there. Whoever installs it has to read what to grant: a run that tries
/// on would hide it until it is given up.
#[tokio::test]
async fn an_update_that_the_database_denies_ends_and_says_what_to_grant() {
    let store = database("denied").await;
    let mut asks = PgConnection::connect(&store).await.expect("it answers");
    let mut does = async |statement: &'static str| {
        let done = sqlx::raw_sql(statement).execute(&mut asks).await;
        done.expect("done");
    };
    does("CREATE ROLE \"order-login\" LOGIN PASSWORD 'order'").await;
    let as_login = store.replace("postgres:postgres@", "order-login:order@");
    let grant = "GRANT CREATE ON DATABASE \"denied\" TO \"order-login\"";
    let make = "CREATE SCHEMA \"agg-order\" AUTHORIZATION \"order-login\"";
    let nowhere = format!("{store}?options[search_path]=nowhere");

    for (store, schema, wanted) in [
        (&as_login, Some("agg-order"), grant),
        (&nowhere, None, "CREATE SCHEMA"),
    ] {
        let (went_well, lines) = migrated(store, schema).await;
        assert!(!went_well, "{wanted}");
        let said = async || (lines.all().into_iter()).find(|line| line.contains(wanted));
        until("it says what to grant", said).await;
    }

    // As it says, one way and the other.
    does(make).await;
    assert!(
        migrated(&as_login, Some("agg-order")).await.0,
        "made for it"
    );
    does(grant).await;
    assert!(migrated(&as_login, Some("agg-stock")).await.0, "granted");
}

/// Registers nothing.
#[derive(Debug)]
struct Nothing;

impl Inside for Nothing {
    fn messages(&self) -> &'static str {
        ""
    }

    fn register<'a>(
        &'a self,
        _: &'a mut Registry,
        _: Tables,
    ) -> BoxFuture<'a, Result<Work, Report>> {
        let beside: Work = Box::new(|_, _| Box::pin(std::future::pending()));
        Box::pin(std::future::ready(Ok(beside)))
    }
}

/// Why: whoever builds a program with its components inside, and registers none, has to
/// read what is missing: a panic would name a line of angzarr's.
#[tokio::test(flavor = "multi_thread")]
async fn a_program_with_no_component_inside_ends_with_what_is_missing() {
    let store = database("nothing_inside").await;
    let mut migrate = Command::new(COORDINATOR);
    let migrate = migrate.arg("migrate").env("ANGZARR_STORE_URL", &store);
    let mut migrate = Program::started(migrate, &Lines::default());
    assert!(migrate.ended().await.success());
    let told = [
        ("ANGZARR_STORE_URL", store),
        ("ANGZARR_EVENT_BUS_URL", format!("nats://{}", free())),
        ("ANGZARR_LISTEN", free().to_string()),
        ("ANGZARR_MANAGEMENT_LISTEN", free().to_string()),
        ("ANGZARR_DRAINED_LISTEN", free().to_string()),
    ];
    let told = BTreeMap::from(told.map(|(name, value)| (name.to_string(), value)));
    let program = Coordinating::with("nothing", Arc::new(Nothing));
    let ran = program.run(&told, None, Arc::new(TokioTime::new())).await;
    let why = ran.expect_err("it ends");
    assert_eq!(why[0].code(), "angzarr-coordinator-app-nothing-inside");
}
