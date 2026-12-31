//! A fact that any aggregate may take goes to the aggregate that its sender
//! names, and to no other; one that does not take it is told of, and holds
//! nothing up (C-2146; rulings 355c and 496).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use angzarr_proto_transport_distributed::v1::{self as wire, CatchUpOutcome};

use super::direct_tests::{
    aggregate, message, notes, rings, Desk, Does, OfDesk, Rule, World, POLICY, SHARED,
};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{AngzarrReason, Code, CodedError};
use crate::angzarr_router::Deadline;
use crate::toys::{cover, root};
use crate::v1::{
    component_descriptor, CommandBook, ComponentDescriptor, Cover, ReferenceBook,
    UpcasterDescriptor,
};
use crate::{Any, Registry, Upcaster, UpcasterDescription};

/// The process that has the bank's streams: it fails each message so.
struct Failing(CodedError);

impl wire::CommandHandlerCoordinatorService for Failing {
    fn handle<'a>(
        &'a self,
        _: &'a CommandBook,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<wire::CommandResult, CodedError>> {
        Box::pin(std::future::ready(Err(self.0.clone())))
    }

    fn record<'a>(
        &'a self,
        _: &'a ReferenceBook,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<wire::Accepted, CodedError>> {
        Box::pin(std::future::ready(Err(self.0.clone())))
    }

    crate::toys::never_called! {
        handle_sync(wire::HandleSyncRequest) -> wire::CommandSyncResult,
        record_sync(wire::RecordSyncRequest) -> wire::AcceptedSync,
    }
}

fn not_taken() -> CodedError {
    CodedError::spec(AngzarrReason::NoFactHandler, [])
}

/// Beside the order and the stock, which take the shared fact: "shelf", here,
/// which does not; and "bank", elsewhere, which fails each message with `bank`.
fn registry(bank: CodedError) -> Registry {
    let mut registry = Registry::new();
    let shelf = OfDesk(Arc::<Desk>::default());
    let added = registry.command_handler("shelf", shelf, aggregate("shelf", None));
    added.expect("registered");
    let added = registry.remote("bank", crate::Remote::new(Failing(bank)));
    added.expect("registered");
    registry
}

/// A policy, or a reactor, that answers the event 10 with `answer`.
fn answering(reactor: bool, answer: fn() -> Vec<cpb::Output>) -> Rule {
    let rule = Rule::new((POLICY, "order"), move |value, _| match value {
        10 => answer(),
        _ => Vec::new(),
    });
    match reactor {
        true => rule.reactor(),
        false => rule,
    }
}

/// Why (C-2146): an order and a stock both take the fact. A fact for the one
/// that is recorded by the other would be lost to the first and an event out of
/// nowhere to the second.
#[tokio::test(start_paused = true)]
async fn a_shared_fact_goes_to_the_aggregate_that_its_sender_names() {
    for reactor in [false, true] {
        let rule = answering(reactor, || vec![rings("stock", 7, 1), rings("order", 3, 2)]);
        let world = World::over(registry(not_taken()), 0, [rule]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        assert_eq!(world.recorded("stock", 7), [1], "reactor: {reactor}");
        assert_eq!(world.recorded("order", 3), [2], "reactor: {reactor}");
        assert_eq!(world.recorded("order", 7), [0; 0], "reactor: {reactor}");
        assert_eq!(world.letters(), []);
        assert_eq!(world.stands_at(1), 1);
    }
}

/// Why (C-2146, C-1931, ruling 496): one handler serves every aggregate, so one
/// that does not take the fact, here or elsewhere, or that runs nowhere, must
/// not hold up the others. A person is told, naming the stream; the rest of the
/// answer is sent, no dead letter is kept, and the event counts as handled.
#[tokio::test(start_paused = true)]
async fn a_shared_fact_that_its_aggregate_does_not_take_is_told_of_and_passed_over() {
    for (reactor, to) in [false, true]
        .into_iter()
        .flat_map(|reactor| ["shelf", "bank", "nowhere"].map(|to| (reactor, to)))
    {
        let answer: fn() -> Vec<cpb::Output> = match to {
            "shelf" => || vec![rings("shelf", 5, 1), rings("stock", 7, 2)],
            "bank" => || vec![rings("bank", 5, 1), rings("stock", 7, 2)],
            _ => || vec![rings("nowhere", 5, 1), rings("stock", 7, 2)],
        };
        let world = World::over(registry(not_taken()), 0, [answering(reactor, answer)]);
        let live = world.started().await;
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        world.records("order", 1, 10).await;
        world.records("order", 1, 11).await;
        live.quiet().await;

        assert_eq!(world.recorded("stock", 7), [2], "{to}: the rest is sent");
        assert_eq!(world.recorded(to, 5), [0; 0], "{to}");
        assert_eq!(world.letters(), [], "{to}");
        assert_eq!(world.stands_at(1), 2, "{to}");
        assert_eq!(world.asked(POLICY), [10, 11], "{to}");
        let mut told = logged.of(crate::log::FACT);
        told.retain(|line| line.level == tracing::Level::ERROR);
        let [alert] = &told[..] else {
            panic!("{to}: one alert: {told:?}");
        };
        let stream = crate::error::cover_text(&cover(to, 5));
        assert_eq!(alert.field(crate::log::STREAM), Some(&*stream));
        assert_eq!(alert.field(crate::log::FACT_TYPE), Some(SHARED));
        assert!(alert.field(crate::log::REASON).is_some(), "{to}: says why");
    }
}

/// What is wrong with an answer, the answer, how the bank fails, and the letter's
/// reason.
type Row = (
    &'static str,
    fn() -> Vec<cpb::Output>,
    CodedError,
    AngzarrReason,
);

/// An output as a hand-written handler may answer it.
fn output(to: &str, payload: Any, fact: bool) -> cpb::Output {
    crate::outputs::output(to, root(5), payload, fact)
}

/// Why (C-1364, C-1453): only an aggregate that does not take such a fact is
/// passed over. Any other wrong message, and any other failure of a target, is
/// a failure of the event as before: passed over, it would be lost with no
/// letter.
#[tokio::test(start_paused = true)]
async fn any_other_wrong_message_is_still_the_handlers_error() {
    let another = AngzarrReason::UnhandledHandlerError;
    let rows: [Row; 6] = [
        (
            "a shared fact that names no aggregate",
            || vec![output("", message("any", "Ring", 1), true)],
            not_taken(),
            AngzarrReason::PolicyCommandUnknownAggregate,
        ),
        (
            "a shared fact sent as a command",
            || vec![output("bank", message("any", "Ring", 1), false)],
            not_taken(),
            AngzarrReason::NoFactHandler,
        ),
        (
            "a shared fact that its target lists and has no handler for",
            || vec![output("stock", message("any", "Ring", 1), true)],
            not_taken(),
            AngzarrReason::NoFactHandler,
        ),
        (
            "a fact of another aggregate's, to one that has it nowhere",
            || vec![output("bank", message("bank", "Note", 1), true)],
            not_taken(),
            AngzarrReason::NoFactHandler,
        ),
        (
            "a shared fact that its target fails on",
            || vec![output("bank", message("any", "Ring", 1), true)],
            CodedError::spec(another, []),
            another,
        ),
        (
            "a shared fact with no root",
            || {
                let named = output("stock", message("any", "Ring", 1), true);
                let cover = named.cover.map(|cover| Cover {
                    root: None,
                    ..cover
                });
                vec![cpb::Output { cover, ..named }]
            },
            not_taken(),
            AngzarrReason::PolicyCommandNoRoot,
        ),
    ];
    for (what, answer, bank, reason) in rows {
        let rule = answering(false, answer).sending("test.bank.v1.Note");
        let world = World::over(registry(bank), 0, [rule]);
        let missing = AngzarrReason::NoFactHandler.as_str_name();
        let missing = Does::Fails(Code::Internal, missing);
        world.desk.answers(&cover("stock", 5), [missing]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        let (at, last, _) = world.letter();
        assert_eq!((at, &*last), (0, reason.as_str_name()), "{what}");
        assert_eq!(world.stands_at(1), 0, "{what}");
    }
}

/// Why (C-1364): the rule above is for the facts that any aggregate may take
/// alone. A message of one aggregate goes there, whatever its handler names.
#[tokio::test(start_paused = true)]
async fn a_message_of_one_aggregate_goes_there_whatever_its_handler_names() {
    let rule = answering(false, || {
        let named = notes("stock", 7, 1);
        let cover = named.cover.map(|to| Cover {
            aggregate: "order".to_string(),
            ..to
        });
        vec![cpb::Output { cover, ..named }]
    });
    let world = World::over(registry(not_taken()), 0, [rule]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 7), [1]);
    assert_eq!(world.letters(), []);
}

// ------------------------------------------------------------ the upcaster

/// The shelf's upcaster: the shared fact, which the shelf does not take itself,
/// is its `kind` now.
fn upcaster(kind: &'static str) -> Upcaster {
    let to = message("shelf", kind, 0).type_url;
    let made = move |old: &Any| {
        Ok(Any {
            type_url: to.clone(),
            value: old.value.clone(),
        })
    };
    let now = format!("test.shelf.v1.{kind}");
    Upcaster::new("shelf", "shelf").on_event(SHARED, &now, made)
}

/// The shelf's upcaster in a process of its own, away while it is said to be.
struct Sidecar {
    away: Arc<AtomicBool>,
    upcaster: Upcaster,
}

impl cpb::UpcasterService for Sidecar {
    fn upcast<'a>(
        &'a self,
        call: &'a cpb::UpcastCall,
        within: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<Vec<cpb::UpcastResponse>, CodedError>>
    {
        if self.away.load(Ordering::SeqCst) {
            let away = super::direct_tests::unanswered("shelf", "not-running");
            return Box::pin(std::future::ready(Err(away)));
        }
        self.upcaster.upcast(call, within)
    }
}

/// [`registry`], the shelf's upcaster a sidecar that makes `kind` of the shared
/// fact: with what describes it, and whether it is away.
fn beside_a_sidecar(kind: &'static str) -> (Registry, UpcasterDescription, Arc<AtomicBool>) {
    let away = Arc::<AtomicBool>::default();
    let sidecar = Sidecar {
        away: Arc::clone(&away),
        upcaster: upcaster(kind),
    };
    let mut registry = registry(not_taken());
    let described = registry.upcast_sidecar("shelf", "shelf-upcaster", sidecar);
    (registry, described.expect("registered"), away)
}

/// What the sidecar of `kind` answers when it is asked to describe itself.
fn description(kind: &'static str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "shelf".to_string(),
        program_version: "1".to_string(),
        kind: Some(component_descriptor::Kind::Upcaster(UpcasterDescriptor {
            component: "shelf".to_string(),
            rules: upcaster(kind).rules(),
        })),
    }
}

/// The lines that tell of facts.
fn told(logged: &crate::testing::Logged, level: tracing::Level) -> usize {
    let lines = logged.of(crate::log::FACT).into_iter();
    lines.filter(|line| line.level == level).count()
}

/// A shared fact for the shelf, and one for the stock.
fn shelf_and_stock() -> Vec<cpb::Output> {
    vec![rings("shelf", 5, 1), rings("stock", 7, 2)]
}

/// Why (C-2146; upcasting.md, section 3): a sender that still sends the old
/// version of a fact is served by the aggregate's upcaster, as a client that does
/// is. Passed over, its facts would be lost for good. A type that is no fact of
/// the aggregate's after upcasting either is one that it does not take.
#[tokio::test(start_paused = true)]
async fn a_shared_fact_that_its_aggregate_takes_upcast_is_recorded() {
    // `Do` is a command of the shelf's.
    for (kind, recorded, alerts) in [("Note", vec![1], 0), ("Do", vec![], 1)] {
        for reactor in [false, true] {
            let mut registry = registry(not_taken());
            let added = registry.upcast_with("shelf", upcaster(kind));
            added.expect("registered");
            let world = World::over(registry, 0, [answering(reactor, shelf_and_stock)]);
            let live = world.started().await;
            let logged = crate::testing::Logged::new();
            let _here = tracing::dispatcher::set_default(&logged.dispatch());
            world.records("order", 1, 10).await;
            live.quiet().await;
            assert_eq!(world.recorded("shelf", 5), recorded, "{kind}");
            assert_eq!(world.recorded("stock", 7), [2], "{kind}");
            assert_eq!(told(&logged, tracing::Level::ERROR), alerts, "{kind}");
            assert_eq!(world.letters(), [], "{kind}");
            assert_eq!(world.stands_at(1), 1, "{kind}");
        }
    }
}

/// Why (C-2146, C-1112): an upcaster that has not described itself yet, or that
/// cannot be reached, does not say what its aggregate takes. A fact that is
/// passed over meanwhile is lost for good, so it is waited for, with no letter
/// and no alert that says it is lost; the rest of the answer is sent.
#[tokio::test(start_paused = true)]
async fn a_shared_fact_waits_for_the_upcaster_of_its_aggregate() {
    for (kind, recorded, alerts) in [("Note", vec![1], 0), ("Do", vec![], 1)] {
        // Only its rules, once known, say that an undescribed one's aggregate
        // does not take the fact; one that is away and known is not asked.
        let (registry, described, _) = beside_a_sidecar(kind);
        let world = World::over(registry, 0, [answering(false, shelf_and_stock)]);
        let live = world.started().await;
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        world.records("order", 1, 10).await;
        waits(&world, &logged).await;
        described.replace(description(kind)).expect("described");
        live.quiet().await;
        assert_eq!(world.recorded("shelf", 5), recorded, "{kind}");
        assert_eq!(told(&logged, tracing::Level::ERROR), alerts, "{kind}");
        assert_eq!(world.stands_at(1), 1, "{kind}");
    }

    let (registry, described, away) = beside_a_sidecar("Note");
    described.replace(description("Note")).expect("described");
    away.store(true, Ordering::SeqCst);
    let world = World::over(registry, 0, [answering(false, shelf_and_stock)]);
    let live = world.started().await;
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    world.records("order", 1, 10).await;
    waits(&world, &logged).await;
    away.store(false, Ordering::SeqCst);
    live.quiet().await;
    assert_eq!(world.recorded("shelf", 5), [1]);
    assert_eq!(told(&logged, tracing::Level::ERROR), 0);
    assert_eq!(world.stands_at(1), 1);
}

/// The first order's event is held for the shelf's upcaster: the stock has its
/// fact, and nobody is told that the shelf's is lost.
async fn waits(world: &World, logged: &crate::testing::Logged) {
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::Away);
    let away = world.reports.failed().pop().expect("the host is told");
    let reason = AngzarrReason::UpcasterUnavailable.as_str_name();
    assert_eq!(coded_diagnostic::Diagnostic::code(&away.cause), reason);
    assert_eq!(world.recorded("shelf", 5), [0; 0]);
    assert_eq!(world.recorded("stock", 7), [2]);
    assert_eq!(told(logged, tracing::Level::ERROR), 0);
    assert_eq!(world.letters(), []);
    assert_eq!(world.stands_at(1), 0);
}

/// Why (AGG-REPEAT-001, C-2146): what a stream has recorded is known by its id,
/// whatever its aggregate takes now. While another message of the answer fails,
/// a release that takes the fact no more would call it lost, and an upcaster that
/// is away would hold the event for a fact that is there already.
#[tokio::test(start_paused = true)]
async fn a_shared_fact_that_its_aggregate_has_already_is_not_judged_again() {
    for released in [true, false] {
        let (registry, described, away) = beside_a_sidecar("Note");
        described.replace(description("Note")).expect("described");
        let mut world = World::over(registry, 0, [answering(false, shelf_and_stock)]);
        world.desk.answers(&cover("stock", 7), [Does::Away; 99]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        let caught = world.caught_up(1).await;
        assert_eq!(caught, CatchUpOutcome::Away, "the stock is away");
        assert_eq!(world.recorded("shelf", 5), [1], "the shelf has its fact");
        live.crash().await;

        world.desk.answers(&cover("stock", 7), []);
        away.store(true, Ordering::SeqCst);
        if released {
            // Its next release has no upcaster, and does not take the fact.
            let mut next = World::over(
                self::registry(not_taken()),
                0,
                [answering(false, shelf_and_stock)],
            );
            next.store = world.store;
            world = next;
        }
        let live = world.started().await;
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        let caught = world.caught_up(1).await;
        live.quiet().await;
        assert_eq!(caught, CatchUpOutcome::CaughtUp, "released: {released}");
        assert_eq!(told(&logged, tracing::Level::ERROR), 0, "{released}");
        assert_eq!(world.recorded("shelf", 5), [1], "released: {released}");
        assert_eq!(world.recorded("stock", 7), [2], "released: {released}");
        assert_eq!(world.stands_at(1), 1, "released: {released}");
    }
}

// --------------------------------------------------------------- the alert

/// Why (C-2146, ruling 496): nothing else is kept of a fact that nobody took, so
/// a person needs from this one line who sent it, for which event, and its id. It
/// comes once for one fact: while another message of the answer keeps the event
/// from being handled, the event is handed again and again, and a line each time
/// would read as many facts lost.
#[tokio::test(start_paused = true)]
async fn a_fact_that_nobody_took_is_told_of_once_with_who_sent_it_and_why() {
    for (reactor, to) in [false, true]
        .into_iter()
        .flat_map(|reactor| ["shelf", "bank", "nowhere"].map(|to| (reactor, to)))
    {
        let answer: fn() -> Vec<cpb::Output> = match to {
            "shelf" => || vec![rings("shelf", 5, 1), rings("stock", 7, 2)],
            "bank" => || vec![rings("bank", 5, 1), rings("stock", 7, 2)],
            _ => || vec![rings("nowhere", 5, 1), rings("stock", 7, 2)],
        };
        let world = World::over(registry(not_taken()), 0, [answering(reactor, answer)]);
        world.desk.answers(&cover("stock", 7), [Does::Late; 99]);
        let live = world.started().await;
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        world.records("order", 1, 10).await;
        for value in [11, 12, 13] {
            world.records("order", 1, value).await;
            world.caught_up(1).await;
        }
        let handed = world.asked(POLICY).iter().filter(|at| **at == 10).count();
        assert!(handed > 1, "{to}: handed again: {handed}");
        world.desk.answers(&cover("stock", 7), []);
        assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp, "{to}");
        live.quiet().await;

        assert_eq!(world.recorded("stock", 7), [2], "{to}");
        assert_eq!(world.stands_at(1), 4, "{to}");
        // The stock's fact is told of too, each time it fails.
        let stream = crate::error::cover_text(&cover(to, 5));
        let mut lines = logged.of(crate::log::FACT);
        lines.retain(|line| line.field(crate::log::STREAM) == Some(&*stream));
        let [alert] = &lines[..] else {
            panic!("{to}: one line for the one fact: {lines:?}");
        };
        assert_eq!(alert.level, tracing::Level::ERROR, "{to}");
        assert_eq!(alert.field(crate::log::SUBSCRIPTION), Some(POLICY), "{to}");
        let event = format!("{}#0", crate::error::cover_text(&cover("order", 1)));
        assert_eq!(alert.field("event"), Some(&*event), "{to}");
        let id = id_of(to);
        assert_eq!(alert.field(crate::log::FACT_ID), Some(&*id), "{to}");
    }
}

/// The id of the shared fact that [`POLICY`] sends for the first event of order
/// 1 to the stream 5 of `to`.
fn id_of(to: &str) -> String {
    let cause = crate::v1::EventRef {
        stream: Some(cover("order", 1)),
        sequence: Some(crate::v1::Sequence::at(0)),
    };
    let placed = angzarr_proto::ids::Placed {
        aggregate: to,
        root: &root(5),
        type_name: SHARED,
        place: 0,
    };
    let id = angzarr_proto::ids::reaction_id(&cause, POLICY, placed);
    id.expect("an id").to_string()
}
