//! A process that is attached to and hangs: a server whose one thread is held, so that its
//! connection stays open and nothing is answered. The clock moves only by hand; what
//! happened is told by the observer.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::testing::{Logged, MemoryStore};
use angzarr_embedded::Registry;
use angzarr_proto::v1::{component_descriptor::Kind, RuntimeCondition};
use angzarr_proto::v1::{UpcastRule, UpcasterDescriptor};
use tokio::sync::mpsc;

use super::super::tests::{commanded, files, orders, owning, Process, SAFETY_NET};
use super::super::{Attach, Place};
use crate::clock::ManualClock;
use crate::config::Supervision;
use crate::counted::Logging;
use crate::{App, Host, Observer, SupervisorEvent, TokioTime, Verdict};

/// What a program is told of one of its two processes: its verdicts, `up` or `down`,
/// `published`, `withdrawn`, `tried`, or `refused` with the error's code and args.
struct Told(mpsc::UnboundedReceiver<String>);

impl Told {
    async fn next(&mut self) -> String {
        let next = tokio::time::timeout(SAFETY_NET, self.0.recv());
        next.await.expect("told in time").expect("still observed")
    }

    /// The next, `clock` moved on by a second whenever something waits for it and nothing
    /// is told.
    async fn next_on(&mut self, clock: &ManualClock) -> String {
        loop {
            let next = tokio::time::timeout(Duration::from_millis(20), self.0.recv());
            if let Ok(next) = next.await {
                return next.expect("still observed");
            }
            clock.advance(Duration::from_secs(1));
        }
    }

    /// `next_on`, but for tries that failed.
    async fn next_but_tries(&mut self, clock: &ManualClock) -> String {
        loop {
            let next = self.next_on(clock).await;
            if next != "tried" {
                return next;
            }
        }
    }
}

/// `attach`, and what is told of the aggregate, if it is of its `own`, or else of its
/// upcaster.
fn observed(attach: Attach, own: bool) -> (Attach, Told) {
    let (tell, told) = mpsc::unbounded_channel();
    let observer: Observer = Arc::new(move |who: &str, event: &SupervisorEvent<'_>| {
        let said = match event {
            SupervisorEvent::Applied(true) => "published".to_string(),
            SupervisorEvent::Applied(false) => "withdrawn".to_string(),
            SupervisorEvent::Judged(Verdict::Up) => "up".to_string(),
            SupervisorEvent::Judged(Verdict::Down) => "down".to_string(),
            SupervisorEvent::NotDescribed { .. } => "tried".to_string(),
            SupervisorEvent::Misconfigured(error) => format!("refused {error}"),
            other => panic!("not of a process attached to: {other:?}"),
        };
        if (who == "orders") == own {
            let _ = tell.send(said);
        }
        Box::pin(std::future::ready(()))
    });
    (attach.observed_by(observer), Told(told))
}

fn threshold(failures: u32) -> Supervision {
    Supervision {
        liveness_failure_threshold: NonZeroU32::new(failures).expect("not 0"),
        ..Supervision::default()
    }
}

/// How many alerts `logged` has.
fn alerts(logged: &Logged, target: &str) -> usize {
    let lines = logged.of(target);
    let alerts = lines.iter().filter(|line| line.level.as_str() == "ERROR");
    alerts.count()
}

fn unregistered(conditions: &RuntimeConditions) -> bool {
    conditions.holds(RuntimeCondition::Unregistered)
}

/// C-2560 and C-2561, a process whose thread is held: after as many unanswered checks in
/// a row as the threshold says, not before, it gets no work, the coordinator is not ready
/// and still alive, one alert is raised, and its platform is told. Once it answers, it
/// goes on, on the same connection and described no second time.
///
/// Why: its connection stays open, so nothing else says it. Every command would run out
/// its time, at a component that calls itself ready.
// @spec C-2560, C-2561
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_hangs_gets_no_work_until_it_answers() {
    let (socket, _) = files();
    let process = Process::describing(orders("1.4.2", owning("order")), Some(&socket), None);
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::socket(&*socket), Arc::clone(&clock));
    let logged = Logged::new();
    let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
    let (attach, mut told) = observed(attach, true);
    let (conditions, hangs) = (attach.runtime_conditions(), attach.hangs().logic());
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next().await, "published");
    assert_eq!(told.next_on(&clock).await, "up");

    let hung = process.hung();
    for _ in 1..=2 {
        assert_eq!(told.next_on(&clock).await, "up", "fewer than the threshold");
    }
    assert!(!unregistered(&conditions) && !*hangs.borrow());
    assert_eq!(told.next_on(&clock).await, "withdrawn");
    assert_eq!(told.next().await, "down");
    let statuses = conditions.statuses();
    assert!(statuses.liveness && *hangs.borrow());
    assert!(unregistered(&conditions));
    let why = conditions.readiness().failures[0].cause.clone();
    assert_eq!(why.expect("why").code, "EMBEDDED_REASON_CHILD_NOT_SERVING");
    let refused = commanded(&host).await.expect_err("given no work");
    assert!(crate::is_retryable(&refused), "{refused:?}");
    assert_eq!(told.next_on(&clock).await, "down");
    assert_eq!(alerts(&logged, angzarr_embedded::log::CHILD), 1);

    drop(hung);
    assert_eq!(told.next_on(&clock).await, "published");
    assert_eq!(told.next().await, "up");
    assert!(!unregistered(&conditions) && !*hangs.borrow());
    let reached = commanded(&host).await.expect_err("it serves Describe only");
    assert!(
        !crate::is_retryable(&reached),
        "it was reached: {reached:?}"
    );
    assert_eq!(process.asked(), 1);
}

/// C-2560 and C-2561, a process that itself says that only a restart helps it; and one
/// that ended while it hung, which is not told as hanging any more.
///
/// Why: the next process would be ended as it starts, for what the last one did.
// @spec C-2560, C-2561
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_ended_no_longer_hangs() {
    let (socket, _) = files();
    let process = Process::describing(orders("1.4.2", owning("order")), Some(&socket), None);
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::socket(&*socket), Arc::clone(&clock));
    let (attach, mut told) = observed(attach.supervised_by(threshold(1)), true);
    let mut hangs = attach.hangs().logic();
    let _host = attach.start().await.expect("attached");
    assert_eq!(told.next().await, "published");
    process.says(Some(false));
    assert_eq!(told.next_on(&clock).await, "withdrawn");
    assert_eq!(told.next().await, "down");
    assert!(*hangs.borrow_and_update());

    drop(process);
    let ended = tokio::time::timeout(SAFETY_NET, hangs.wait_for(|hangs| !hangs));
    ended.await.expect("in time").expect("still kept");
}

/// C-2561: a process that hangs before it ever said what it is hangs as well, however
/// short a call may take; one that is not there does not.
///
/// Why: the coordinator may be started anew beside a process that hangs already, or a new
/// release hang as it starts. The system takes a connection for it all the same. But a
/// process that is not there yet would be ended while it still starts.
// @spec C-2561
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_never_answered_hangs_too() {
    let (socket, _) = files();
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::socket(&*socket), Arc::clone(&clock));
    let attach = attach
        .call_within(Duration::from_secs(1))
        .supervised_by(threshold(2));
    let (attach, mut told) = observed(attach, true);
    let hangs = attach.hangs().logic();
    let attached = tokio::spawn(attach.start());
    for _ in 1..=3 {
        assert_eq!(told.next_on(&clock).await, "tried");
        assert!(!*hangs.borrow(), "nothing is there");
    }

    let process = Process::describing(orders("1.4.2", owning("order")), Some(&socket), None);
    let hung = process.hung();
    for hangs_now in [false, true] {
        assert_eq!(told.next_on(&clock).await, "tried");
        assert_eq!(*hangs.borrow(), hangs_now);
    }
    drop(hung);
    assert_eq!(told.next_but_tries(&clock).await, "published");
    assert!(!*hangs.borrow());
    attached.await.expect("ran").expect("attached");
}

/// A process that does not know the question gets no work until it is replaced, with an
/// alert, as a child is stopped for it (C-1204); it does not hang.
///
/// Why: that program was built wrongly, and a restart brings the same one back, for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_without_the_question_is_refused() {
    let (socket, _) = files();
    let process = Process::describing(orders("1.4.2", owning("order")), Some(&socket), None);
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::socket(&*socket), Arc::clone(&clock));
    let logged = Logged::new();
    let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
    let (attach, mut told) = observed(attach, true);
    let (conditions, hangs) = (attach.runtime_conditions(), attach.hangs().logic());
    let _host = attach.start().await.expect("attached");
    assert_eq!(told.next().await, "published");
    process.says(None);
    assert_eq!(told.next_on(&clock).await, "withdrawn");
    let refused = told.next().await;
    assert!(
        refused.starts_with("refused EMBEDDED_REASON_CHILD_NOT_SERVING"),
        "{refused}"
    );
    assert!(refused.contains("NOT_FOUND"), "{refused}");
    assert!(unregistered(&conditions) && !*hangs.borrow());
    assert_eq!(alerts(&logged, angzarr_embedded::log::CHILD), 1);

    drop(process);
    let _next = Process::describing(orders("1.4.3", owning("order")), Some(&socket), None);
    assert_eq!(told.next_but_tries(&clock).await, "published");
    assert!(!unregistered(&conditions));
}

/// C-2563 and C-2561: an upcaster that hangs is away: the coordinator stays ready, says
/// so, raises one alert, and tells the platform. Once it answers, it is asked again.
///
/// Why: an old event would run out its time at each try, and nothing would say why.
// @spec C-2563, C-2561
#[tokio::test(flavor = "multi_thread")]
async fn an_upcaster_that_hangs_is_away() {
    let (own, beside) = files();
    let _aggregate = Process::describing(orders("1.4.2", recording()), Some(&own), None);
    let upcaster = Process::describing(orders("1.0.0", upcasts()), Some(&beside), None);
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::socket(&*own), Arc::clone(&clock));
    let attach = attach.upcaster(Place::socket(&*beside));
    let logged = Logged::new();
    let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
    let (attach, mut told) = observed(attach.supervised_by(threshold(1)), false);
    let (hangs, logic) = (attach.hangs().upcaster(), attach.hangs().logic());
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next().await, "published");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("registered");
    let app = App::builder(Arc::new(MemoryStore::new()), registry, TokioTime::new());
    let app = app.host(host).spawn_on(crate::counted::current());
    let app = app.start().await.expect("started");
    let conditions = app.runtime_conditions();
    let away = || conditions.holds(RuntimeCondition::UpcasterUnavailable);
    assert!(!away());

    let hung = upcaster.hung();
    assert_eq!(told.next_on(&clock).await, "withdrawn");
    assert_eq!(told.next().await, "down");
    assert!(away() && conditions.statuses().readiness);
    assert!(*hangs.borrow() && !*logic.borrow());
    assert_eq!(told.next_on(&clock).await, "down");
    assert_eq!(alerts(&logged, angzarr_embedded::log::UPCASTER), 1);

    drop(hung);
    assert_eq!(told.next_on(&clock).await, "published");
    assert_eq!(told.next().await, "up");
    assert!(!away() && !*hangs.borrow());
    assert_eq!(upcaster.asked(), 1);
}

/// The aggregate `order`, which records the present type.
fn recording() -> Option<Kind> {
    let mut kind = owning("order");
    if let Some(Kind::Aggregate(aggregate)) = &mut kind {
        aggregate.events = vec![angzarr_proto::v1::EventDescriptor {
            type_name: "test.order.v1.Placed".to_string(),
            ..Default::default()
        }];
    }
    kind
}

/// Its upcaster, from the type of old to the present one.
fn upcasts() -> Option<Kind> {
    Some(Kind::Upcaster(UpcasterDescriptor {
        component: "orders".to_string(),
        rules: vec![UpcastRule {
            from_type: "test.order.v0.Placed".to_string(),
            to_type: "test.order.v1.Placed".to_string(),
        }],
    }))
}
