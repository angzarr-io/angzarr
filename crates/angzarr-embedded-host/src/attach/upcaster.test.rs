//! A coordinator attached to its aggregate and to the aggregate's upcaster, each a
//! server of its own that can be killed outright. Nothing is slept for: the observer
//! says what happened to which of the two.

use std::path::Path;
use std::sync::Arc;

use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::testing::{Logged, MemoryStore};
use angzarr_embedded::{Backoff, Registry, SignedDuration};
use angzarr_proto::v1::component_descriptor::Kind;
use angzarr_proto::v1::{self as pb, RuntimeCondition, UpcastRule, UpcasterDescriptor};
use coded_diagnostic::Diagnostic;
use tokio::sync::mpsc;

use super::super::tests::{files, following, orders, owning, Process, SAFETY_NET};
use super::*;
use crate::counted::Logging;
use crate::{App, Host, Observer, TokioTime};

const REFUSED: &str = "refused ANGZARR_REASON_DESCRIPTOR_NO_KIND";

/// `attach`, and what its program is told of its aggregate, if it is of its `own`, or
/// else of its upcaster, in order.
fn observed(attach: Attach, own: bool) -> (Attach, mpsc::UnboundedReceiver<String>) {
    let (tell, told) = mpsc::unbounded_channel();
    let observer: Observer = Arc::new(move |who: &str, event: &SupervisorEvent<'_>| {
        let said = match event {
            SupervisorEvent::Applied(true) => "published".to_string(),
            SupervisorEvent::Applied(false) => "withdrawn".to_string(),
            SupervisorEvent::NotDescribed { alert: false, .. } => "tried".to_string(),
            SupervisorEvent::NotDescribed { alert: true, .. } => "alert".to_string(),
            SupervisorEvent::Misconfigured(error) => format!("refused {}", error.code()),
            other => panic!("not of a process attached to: {other:?}"),
        };
        // The upcaster's is its place, until its component is known.
        if (who == "orders") == own {
            let _ = tell.send(said);
        }
        Box::pin(std::future::ready(()))
    });
    (attach.observed_by(observer), told)
}

/// The next that `told` says, but for tries that failed.
async fn next(told: &mut mpsc::UnboundedReceiver<String>) -> String {
    let next = async {
        loop {
            let next = told.recv().await.expect("still observed");
            if next != "tried" {
                return next;
            }
        }
    };
    tokio::time::timeout(SAFETY_NET, next)
        .await
        .expect("in time")
}

/// The upcaster of `orders`, from the type of `old`'s time to the present one.
fn upcasts() -> pb::ComponentDescriptor {
    orders(
        "1.0.0",
        Some(Kind::Upcaster(UpcasterDescriptor {
            component: "orders".to_string(),
            rules: vec![UpcastRule {
                from_type: "test.order.v0.Placed".to_string(),
                to_type: "test.order.v1.Placed".to_string(),
            }],
        })),
    )
}

/// The aggregate `order`, which records the present type.
fn aggregate() -> pb::ComponentDescriptor {
    let mut kind = owning("order");
    if let Some(Kind::Aggregate(aggregate)) = &mut kind {
        aggregate.events = vec![pb::EventDescriptor {
            type_name: "test.order.v1.Placed".to_string(),
            ..Default::default()
        }];
    }
    orders("1.4.2", kind)
}

type Running = App<Arc<MemoryStore>>;

/// `attach` started, and an App over what it was attached to.
async fn started(attach: Attach) -> Running {
    let host = tokio::time::timeout(SAFETY_NET, attach.start()).await;
    let host = host.expect("in time").expect("attached");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("registered");
    let app = App::builder(Arc::new(MemoryStore::new()), registry, TokioTime::new());
    let app = app.host(host).spawn_on(crate::counted::current());
    app.start().await.expect("started")
}

fn away(conditions: &RuntimeConditions) -> bool {
    conditions.holds(RuntimeCondition::UpcasterUnavailable)
}

/// The aggregate on `own` and its upcaster on `beside`, on the system's time.
fn both(own: &Path, beside: &Path) -> Attach {
    let attach = Host::attach("orders", Place::socket(own), TokioTime::new());
    attach.upcaster(Place::socket(beside))
}

/// C-2525: the start waits for the aggregate alone. Without the upcaster it is ready
/// and says that it is away; the upcaster is taken once it is there, and again once it
/// has come back.
///
/// Why: in a pod the upcaster starts by itself, and may be the last. An aggregate whose
/// events are all of today needs none, and must not wait for it.
// @spec C-2525
#[tokio::test(flavor = "multi_thread")]
async fn an_upcaster_that_comes_later_holds_nothing_up() {
    let (own, beside) = files();
    let _aggregate = Process::describing(aggregate(), Some(&own), None);
    let (attach, mut told) = observed(both(&own, &beside), false);
    let app = started(attach).await;
    let conditions = app.runtime_conditions();
    assert!(conditions.statuses().readiness && away(&conditions));

    let upcaster = Process::describing(upcasts(), Some(&beside), None);
    assert_eq!(next(&mut told).await, "published");
    assert!(!away(&conditions));
    drop(upcaster);
    assert_eq!(next(&mut told).await, "withdrawn");
    assert!(conditions.statuses().readiness && away(&conditions));
    let _again = Process::describing(upcasts(), Some(&beside), None);
    assert_eq!(next(&mut told).await, "published");
    assert!(!away(&conditions));
}

/// C-2526: whatever is at the upcaster's place and is none is refused, with one alert,
/// and the coordinator is ready; once an upcaster is there, it is taken.
///
/// Why: a deployment can give the two places the wrong way round, and nothing else would
/// say so: the coordinator is ready.
// @spec C-2526
#[tokio::test(flavor = "multi_thread")]
async fn another_process_in_the_upcasters_place_is_refused() {
    for (wrong, reason) in [
        (aggregate(), REFUSED),
        (orders("1.0.0", following(&["order"])), REFUSED),
        (orders("1.0.0", None), REFUSED),
        (
            pb::ComponentDescriptor {
                name: "stock".to_string(),
                ..upcasts()
            },
            "refused ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT",
        ),
    ] {
        let (own, beside) = files();
        let _aggregate = Process::describing(aggregate(), Some(&own), None);
        let (attach, mut told) = observed(both(&own, &beside), false);
        let logged = Logged::new();
        let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
        let app = started(attach).await;
        let wrong = Process::describing(wrong, Some(&beside), None);
        assert_eq!(next(&mut told).await, reason);
        assert_eq!(wrong.asked(), 1);
        let conditions = app.runtime_conditions();
        assert!(conditions.statuses().readiness && away(&conditions));
        let lines = logged.of(angzarr_embedded::log::UPCASTER);
        let alerts = lines.iter().filter(|line| line.level.as_str() == "ERROR");
        assert_eq!(alerts.count(), 1, "{lines:?}");

        drop(wrong);
        let _right = Process::describing(upcasts(), Some(&beside), None);
        assert_eq!(next(&mut told).await, "published");
        assert!(!away(&conditions));
    }
}

/// One that answered before the application was put together is refused then.
///
/// Why: all start at once, and it is held to a component that is not there yet; were its
/// answer forgotten, the upcaster would be away without a word.
#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_one_that_was_first_is_refused_too() {
    let (own, beside) = files();
    let _aggregate = Process::describing(aggregate(), Some(&own), None);
    let _wrong = Process::describing(orders("1.0.0", None), Some(&beside), None);
    let (attach, mut told) = observed(both(&own, &beside), false);
    let host = attach.start().await.expect("attached");
    assert_eq!(next(&mut told).await, "published");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("the aggregate is");
    let problems = registry.check().expect_err("it was judged");
    let codes: Vec<_> = problems.iter().map(|problem| problem.code()).collect();
    assert_eq!(codes, ["ANGZARR_REASON_DESCRIPTOR_NO_KIND"]);
}

/// C-2526: an upcaster in the aggregate's place is refused, and the start waits on.
// @spec C-2526
#[tokio::test(flavor = "multi_thread")]
async fn an_upcaster_in_the_aggregates_place_is_refused() {
    let (own, beside) = files();
    let _wrong = Process::describing(upcasts(), Some(&own), None);
    let (attach, mut told) = observed(both(&own, &beside), true);
    let conditions = attach.runtime_conditions();
    let attached = tokio::spawn(attach.start());
    assert_eq!(next(&mut told).await, REFUSED);
    assert!(!conditions.statuses().readiness);
    assert!(!attached.is_finished(), "still waiting for the aggregate");
    attached.abort();
}

/// An upcaster that stays away is one alert however long it does, and an outage after
/// it was back is another.
///
/// Why: a page every ten seconds for one fault teaches its reader to look away.
#[tokio::test(flavor = "multi_thread")]
async fn an_upcaster_that_stays_away_is_alerted_once() {
    let (own, beside) = files();
    let _aggregate = Process::describing(aggregate(), Some(&own), None);
    let attach = both(&own, &beside).retry_on(Backoff {
        initial: SignedDuration::from_millis(1),
        multiplier: 2.0,
        max: SignedDuration::from_millis(4),
        jitter: 0.0,
    });
    let logged = Logged::new();
    let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
    let (attach, mut told) = observed(attach, false);
    let _app = started(attach).await;
    let alerts = || {
        let lines = logged.of(angzarr_embedded::log::UPCASTER);
        let alerts = lines.iter().filter(|line| line.level.as_str() == "ERROR");
        alerts.count()
    };
    // Those before the App was there to be told may be more than a few.
    let mut before = 0;
    while alerts() == 0 {
        assert_eq!(next(&mut told).await, "alert");
        before += 1;
        assert!(before < 1000, "nobody was alerted");
    }
    for _ in 0..5 {
        assert_eq!(next(&mut told).await, "alert");
    }
    assert_eq!(alerts(), 1);

    let back = Process::describing(upcasts(), Some(&beside), None);
    while next(&mut told).await != "published" {}
    drop(back);
    assert_eq!(next(&mut told).await, "withdrawn");
    for _ in 0..5 {
        assert_eq!(next(&mut told).await, "alert");
    }
    assert_eq!(alerts(), 2);
    let lines = logged.of(angzarr_embedded::log::CHILD);
    assert!(lines.iter().all(|line| line.level.as_str() != "ERROR"));
}

/// A stop lets go of both.
///
/// Why: a keeper that is not told to end would dial the upcaster for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_lets_go_of_the_upcaster_too() {
    let (own, beside) = files();
    let _aggregate = Process::describing(aggregate(), Some(&own), None);
    let _upcaster = Process::describing(upcasts(), Some(&beside), None);
    let (attach, mut told) = observed(both(&own, &beside), false);
    let host = attach.start().await.expect("attached");
    assert_eq!(next(&mut told).await, "published");
    let exits = tokio::time::timeout(SAFETY_NET, host.shutdown()).await;
    let let_go = |name: &str| (name.to_string(), ChildExit::LetGo);
    let wanted = [let_go("orders"), let_go("orders-upcaster")];
    assert_eq!(exits.expect("in time"), wanted);
}

/// C-2524: the upcaster beside a policy, a projector or a reactor is taken as that
/// handler's own, whatever aggregate the handler follows.
///
/// Why: an event of today may wait in a broker until a release comes that knows it no
/// more. The aggregate's upcaster is in another pod, and has been asked already.
// @spec C-2524
#[tokio::test(flavor = "multi_thread")]
async fn a_handler_has_an_upcaster_of_its_own() {
    let follows = || vec!["order".to_string()];
    let kinds = [
        following(&["order"]),
        Some(Kind::Projector(pb::ProjectorDescriptor {
            input_aggregates: follows(),
        })),
        Some(Kind::Reactor(pb::ReactorDescriptor {
            input_aggregates: follows(),
            ..Default::default()
        })),
    ];
    for kind in kinds {
        let (own, beside) = files();
        let _handler = Process::describing(orders("1.4.2", kind), Some(&own), None);
        let _upcaster = Process::describing(upcasts(), Some(&beside), None);
        let (attach, mut told) = observed(both(&own, &beside), false);
        let host = attach.start().await.expect("attached");
        let mut registry = Registry::new();
        host.register(&mut registry).expect("registered");
        assert_eq!(next(&mut told).await, "published");
        assert_eq!(registry.check().expect("sound").unchecked, [""; 0]);
    }
}
