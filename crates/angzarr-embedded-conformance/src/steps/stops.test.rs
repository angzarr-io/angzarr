//! runtime_health.feature's runtime before its start (C-1185) and its stop
//! (C-1504), as its platform sees them.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator_grpc::{BoundEndpoint, Listener, RuntimeReadiness, Server};
use angzarr_embedded::angzarr_ports::runtime_readiness::{LIVENESS_SERVICE, READINESS_SERVICE};
use angzarr_embedded::angzarr_ports::Hearer;
use angzarr_embedded::v1::{
    event_page, Cover, EventMeta, EventPage, RuntimeCondition, Sequence, Uuid,
};
use angzarr_embedded::{Any, EventStore, StreamRef, Write};
use angzarr_embedded_host::{TokioSpawn, TokioTime};
use angzarr_proto_transport_distributed::v1::readiness_admin_service_client::ReadinessAdminServiceClient;
use angzarr_proto_transport_distributed::v1::readiness_admin_service_server::ReadinessAdminServiceServer;
use angzarr_proto_transport_distributed::v1::GetRuntimeReadinessRequest;
use tonic::transport::{Channel, Endpoint};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use crate::tests::apps::{handed, of_order, records_each, INSTANCES};
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::{until, Stopping, Store};
use crate::tests::on_tasks::starts_again;
use crate::tests::policy::locked;
use crate::tests::projecting::{inline_named, run_inline, Pace, Projecting};
use crate::tests::world::Coordinator;

/// The scenario's projector.
const NAME: &str = "OrderSummary";

/// How many other orders' events wait at the stop: many times what the
/// projector gets through before it ends. Not the scenario's fifty thousand,
/// which take a quarter of a minute to record.
const WAITING: u32 = 500;

/// What the stopped projector had done of orders "order-1" and "order-2", and
/// how its stop went.
#[derive(Default)]
pub(crate) struct Stop {
    handled: Vec<Vec<String>>,
    handed: Vec<usize>,
    /// How many events it had been handed of any order.
    handed_in_all: usize,
    /// How many calls the projector was still in as the stop ended.
    in_hand: usize,
    /// Whether the stop ended with the clock no further than the time that it
    /// was given.
    in_time: bool,
}

/// What a runtime's platform is answered: its liveness, its readiness and its
/// overall status, and its conditions.
pub(crate) struct Health {
    pub(crate) statuses: [ServingStatus; 3],
    conditions: Vec<RuntimeCondition>,
}

/// The two orders the scenario speaks of.
const ORDERS: [&str; 2] = ["order-1", "order-2"];

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^a runtime that has bound its listener and has not yet started$",
        |w, _| {
            w.aggregate("order");
            done()
        },
    ),
    when(r"^its health is asked$", |w, _| {
        w.apps.health = Some(match w.hosted().is_running() {
            true => {
                let running = w.hosted().running();
                running.block_on("its health", health_of(running.conditions()))
            }
            false => w.unstarted(health_of),
        });
        done()
    }),
    then(r"^its liveness is serving$", |w, _| {
        assert_eq!(health(w).statuses[0], ServingStatus::Serving);
        done()
    }),
    then(
        r"^its readiness and its overall status are not serving$",
        |w, _| {
            assert_eq!(health(w).statuses[1..], [ServingStatus::NotServing; 2]);
            done()
        },
    ),
    then(r"^its runtime readiness reports starting$", |w, _| {
        assert_eq!(health(w).conditions, [RuntimeCondition::Starting]);
        done()
    }),
    given(
        r#"^a runtime whose projector "OrderSummary", fed over <event bus>, is handling an event of order "order-1", the next event of that order waiting and each taking a second, and an event of order "order-2", which it does not finish though its deadline is an hour away, and has events of fifty thousand others still waiting$"#,
        |w, _| {
            w.holds_for("event bus", "the in-process bus");
            Box::pin(async move { busy(w).await })
        },
    ),
    when(
        r"^its platform asks it to stop (within ten seconds|at once)$",
        |w, c| {
            match c.text(0) {
                "at once" => stops_at_once(w),
                _ => stops_within_ten_seconds(w),
            }
            done()
        },
    ),
    then(
        r#"^"OrderSummary" has handled (the event of order "order-1" in hand|none of these events), and what still runs at the end of that time is cut off$"#,
        |w, c| {
            let of_first: &[&str] = match c.text(0).starts_with("the event") {
                true => &["First"],
                false => &[],
            };
            assert_eq!(w.apps.stop.handled[0], of_first);
            assert_eq!(w.apps.stop.handled[1], Vec::<String>::new());
            assert_eq!(w.apps.stop.in_hand, 0, "calls that still run");
            done()
        },
    ),
    // Of the ten seconds, on the clock, which moves no further: a stop that
    // waits for more of it never ends. At once, no time passes on it at all,
    // and what the stop does without it is held to the runner's safety net.
    then(
        r"^the stop ends within that time or, asked at once, within seconds$",
        |w, _| {
            assert!(w.apps.stop.in_time, "it waits for more time to pass");
            done()
        },
    ),
    when(
        r"^the runtime starts again, and none of the orders records anything more$",
        |w, _| {
            locked(&projector(w).paces).clear();
            starts_again(w);
            done()
        },
    ),
    then(
        r#"^"OrderSummary" is handed what it had not handled of every order, each order's in sequence$"#,
        |w, _| {
            for (at, order) in ORDERS.into_iter().enumerate() {
                let left = &recorded(order)[w.apps.stop.handled[at].len()..];
                assert_eq!(handed_since(w, at), left, "{order}");
            }
            // Of those that it was at when it was cut off as well.
            let since = locked(&projector(w).handed).split_off(w.apps.stop.handed_in_all);
            let others = since.iter().filter(|(_, event)| event == "Waiting");
            let mut others: Vec<_> = others.map(|(order, _)| order.root.clone()).collect();
            others.sort_by_key(|root| root.as_ref().map(|root| root.value.clone()));
            let handed = others.len();
            others.dedup();
            assert_eq!((others.len(), handed), (WAITING as usize, WAITING as usize));
            done()
        },
    ),
    then(
        r"^it is not handed again an event it had handled$",
        |w, _| {
            for (at, handled) in w.apps.stop.handled.iter().enumerate() {
                let again = handed_since(w, at);
                assert!(!again.iter().any(|e| handled.contains(e)), "{again:?}");
            }
            done()
        },
    ),
];

/// The events of `order` before the stop.
fn recorded(order: &str) -> &'static [&'static str] {
    match order {
        "order-1" => &["First", "Second"],
        _ => &["First"],
    }
}

fn projector(w: &Coordinator) -> &Projecting {
    inline_named(w, NAME).expect("the projector")
}

/// The events of the `at`th order handed since the stop.
fn handed_since(w: &Coordinator, at: usize) -> Vec<String> {
    handed(w, NAME, ORDERS[at])[w.apps.stop.handed[at]..].to_vec()
}

/// The Given: the projector takes a second of the clock over each event of
/// "order-1", and never finishes one of any other order.
async fn busy(w: &mut Coordinator) {
    let first = w.cover("order", "order-1");
    let clock = Arc::clone(&w.hosted().clock);
    let projector = run_inline(w, NAME, "order");
    let second = Duration::from_secs(1);
    projector.paced(Some(first), Pace::Takes(clock, second));
    projector.paced(None, Pace::hangs());
    let projector = projector.clone();
    w.hosted().settles = false;
    // Declared before the App starts: it is sent once the first is handled.
    w.business("order").sent("RecordSecond");
    records_each(w, &[("order-1", "RecordFirst"), ("order-2", "RecordFirst")]).await;
    until("both orders' events are handled", || {
        locked(&projector.handed).len() == 2
    });
    records_each(w, &[("order-1", "RecordSecond")]).await;
    let url = w.type_url("order", "Waiting");
    let running = w.started();
    let store = Arc::clone(&running.store);
    let waiting = running.begin(async move { others_recorded(&store, &url).await });
    let recorded = async { waiting.await.expect("the others' events are recorded") };
    running.block_on("the others' events", recorded);
    until("as many are handled as are at once", || {
        locked(&projector.handed).len() == INSTANCES
    });
    assert_eq!(projector.in_hand.load(Ordering::SeqCst), INSTANCES);
}

/// One event of each of [`WAITING`] other orders, recorded by the App's store,
/// which tells the App's handlers.
async fn others_recorded(store: &Store, type_url: &str) {
    let page = EventPage {
        sequence: Some(Sequence::at(0)),
        body: Some(event_page::Body::Event(Any {
            type_url: type_url.to_string(),
            value: Default::default(),
        })),
        meta: Some(EventMeta {
            correlation_id: Some(Uuid::from_bytes([7; 16])),
            ..EventMeta::default()
        }),
        serialization: None,
    };
    for n in 0..WAITING {
        let mut root = [0x5a; 16];
        root[..4].copy_from_slice(&n.to_be_bytes());
        let cover = Cover {
            aggregate: "order".to_string(),
            root: Some(Uuid::from_bytes(root)),
            edition: None,
        };
        let stream = StreamRef::try_from(&cover).expect("a stream");
        let write = Write {
            hearers: &[Hearer {
                handler: NAME,
                aggregate: "order",
                from: None,
            }],
            ..Write::append("order", stream, 0, std::slice::from_ref(&page))
        };
        store.write(write).await.expect("recorded");
    }
}

/// The end of `stopping`, given no more time, and what the projector had done
/// by then, kept.
fn keep(w: &mut Coordinator, stopping: Stopping) {
    let done = projector(w).clone();
    let (in_time, in_hand) = stopping.ended(|| done.in_hand.load(Ordering::SeqCst));
    let handled = ORDERS.map(|order| of_order(w, order, &done.projected));
    let handed = ORDERS.map(|order| handed(w, NAME, order).len());
    w.apps.stop = Stop {
        handled: handled.to_vec(),
        handed: handed.to_vec(),
        handed_in_all: locked(&done.handed).len(),
        in_hand,
        in_time,
    };
}

/// A stop that is given no time: none passes.
fn stops_at_once(w: &mut Coordinator) {
    let stopping = w.hosted().stopping(Duration::ZERO);
    keep(w, stopping);
}

/// A stop within ten seconds. A second passes, which ends the event of
/// "order-1" in hand, and its instance takes what has waited longest, which is
/// another order's. Then the rest of the ten passes.
fn stops_within_ten_seconds(w: &mut Coordinator) {
    let within = Duration::from_secs(10);
    let second = Duration::from_secs(1);
    let clock = Arc::clone(&w.hosted().clock);
    let handed = Arc::clone(&projector(w).handed);
    let asked = clock.elapsed();
    let stopping = w.hosted().stopping(within);
    clock.advance_ending(second);
    until("its instance takes what is next", || {
        locked(&handed).len() > INSTANCES
    });
    clock.advance_ending(within - (clock.elapsed() - asked));
    keep(w, stopping);
}

/// The scenario's answers.
fn health(w: &Coordinator) -> &Health {
    w.apps.health.as_ref().expect("its health was asked")
}

/// The health of a runtime whose conditions are `conditions`, asked over a
/// connection to its listener, as a probe asks it.
pub(crate) async fn health_of(
    conditions: angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions,
) -> Health {
    let readiness = ReadinessAdminServiceServer::new(RuntimeReadiness::new(conditions.clone()));
    let spawn = Arc::new(TokioSpawn::current());
    let running = Server::builder(spawn, Arc::new(TokioTime::new()))
        .runtime(conditions)
        .add_service(readiness)
        .listen(Listener::tcp("127.0.0.1:0".parse().expect("an address")))
        .bind()
        .await
        .expect("the listener is bound");
    let [BoundEndpoint::Tcp { addr, .. }] = running.bound().endpoints() else {
        panic!("one listener");
    };
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("an address");
    let channel = endpoint.connect().await.expect("the platform connects");
    let statuses = [
        status_of(&channel, LIVENESS_SERVICE).await,
        status_of(&channel, READINESS_SERVICE).await,
        status_of(&channel, "").await,
    ];
    let asked = GetRuntimeReadinessRequest {};
    let mut admin = ReadinessAdminServiceClient::new(channel);
    let readiness = admin.get_runtime_readiness(asked).await.expect("answered");
    let conditions = readiness.into_inner().conditions().collect();
    Health {
        statuses,
        conditions,
    }
}

/// `service`'s status, as a health check answers it.
async fn status_of(channel: &Channel, service: &str) -> ServingStatus {
    let service = service.to_string();
    let mut client = HealthClient::new(channel.clone());
    let answered = client.check(HealthCheckRequest { service }).await;
    answered.expect("answered").into_inner().status()
}
