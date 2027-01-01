//! What a component's measures and traces are sent as, found on the way that the program
//! takes to it, up to its database, which none of this asks.

use std::collections::BTreeMap;

use angzarr_component_serve_app::default_stock::DefaultStock;
use angzarr_component_serve_app::{adapters, default_receipts::DefaultReceipts};
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::{BoxFuture, Deadline};
use angzarr_embedded_host::TokioTime;

use super::*;
use crate::addresses::Addresses;

/// Business logic that nobody asks here.
struct NotAsked;

impl CommandHandlerService for NotAsked {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        panic!("nobody asks")
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        panic!("nobody asks")
    }
}

/// The shop's stock, declared with a name of its own beside that of its streams.
#[derive(Debug)]
struct Player;

const COMPONENT: &str = "player-aggregate";
const STREAMS: &str = "player";

impl Inside for Player {
    fn messages(&self) -> &'static str {
        ""
    }

    fn register<'a>(
        &'a self,
        registry: &'a mut Registry,
        _: PostgresTables,
    ) -> BoxFuture<'a, Result<Work, Report>> {
        Box::pin(async move {
            let mut stock = Registry::of_a_served_one();
            let stock = stock.with(adapters::Stock(DefaultStock::default()));
            let stock = stock.map_err(report)?;
            let mut descriptor = stock.descriptors()[0].clone();
            descriptor.name = COMPONENT.to_string();
            let Some(Kind::Aggregate(owns)) = &mut descriptor.kind else {
                panic!("the stock is an aggregate");
            };
            owns.aggregate = STREAMS.to_string();
            let player = registry.command_handler(STREAMS, NotAsked, descriptor);
            player.map_err(report)?;
            let beside: Work = Box::new(|_, _| Box::pin(std::future::pending()));
            Ok(beside)
        })
    }
}

/// The descriptor of [`Player`], as the program registers it.
async fn player() -> ComponentDescriptor {
    let store = "postgres://nobody@localhost:1/nothing";
    let told = BTreeMap::from([
        (name::STORE_URL.to_string(), store.to_string()),
        (
            name::EVENT_BUS_URL.to_string(),
            "nats://localhost:1".to_string(),
        ),
    ]);
    let settings = Settings::told(&told, Some(Arc::new(Player))).expect("enough");
    let on = On {
        spawn: Arc::new(TokioSpawn::current()),
        time: Arc::new(TokioTime::new()),
    };
    let (rerouted, _refused) = mpsc::unbounded_channel();
    let tables = store::tables(&store::pool(&settings.store), None, on.time.clone());
    let mut registry = Registry::new();
    let component = Component::of(&settings, &on, rerouted);
    let registered = component.registered(&mut registry, tables).await;
    assert!(registered.is_ok());
    registry.descriptors()[0].clone()
}

/// Why: whoever calls an aggregate knows the name of its streams alone. Opened under its
/// component's name, a pod whose two names differ, as the scheduler's do, starts, says that
/// it is ready and refuses every call as one for an aggregate that nobody has.
#[tokio::test]
async fn an_aggregate_is_reached_by_the_name_of_its_streams() {
    let descriptor = player().await;
    let exposure = Has::of(&descriptor).exposure();
    assert_eq!(exposure, Exposure::new([(STREAMS, Reach::Ip)]));
}

/// Why: whoever looks at a trace goes from the name in it to the service of that name, and
/// a dashboard joins the two. An aggregate's component may be named otherwise than its
/// streams, and the others know the streams' name alone.
// @spec MANAGE-MEASURE-007
#[tokio::test]
async fn an_aggregate_is_told_of_by_the_name_that_the_others_find_it_by() {
    let sent_as = sent_as(&player().await);

    let (addresses, _) = Addresses::told(&BTreeMap::new());
    let found = addresses.of(STREAMS).expect("an address");
    assert_eq!(Some(sent_as.as_str()), found.uri().host());
    assert_eq!(sent_as, "agg-player");
}

/// Why: a component that nobody calls has no service: the name that its operator gave its
/// pod is its own, and nothing is put before it.
#[test]
fn any_other_component_is_told_of_by_its_own_name() {
    let mut registry = Registry::new();
    let receipts = adapters::Receipts(DefaultReceipts::default());
    registry.with(receipts).expect("registered");
    let sent_as = sent_as(&registry.descriptors()[0]);
    assert_eq!(sent_as, "reactor-order-receipt");
}
