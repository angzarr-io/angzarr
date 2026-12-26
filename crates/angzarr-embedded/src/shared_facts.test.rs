//! A fact that any aggregate may take goes to the aggregate that its sender
//! names, and to no other; one that does not take it is told of, and holds
//! nothing up (C-2146; rulings 355c and 496).

use std::sync::Arc;

use angzarr_proto_transport_distributed::v1 as wire;

use super::direct_tests::{
    aggregate, message, notes, rings, Desk, Does, OfDesk, Rule, World, POLICY, SHARED,
};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{AngzarrReason, Code, CodedError};
use crate::angzarr_router::Deadline;
use crate::toys::{cover, root, Elsewhere};
use crate::v1::{CommandBook, Cover, ReferenceBook};
use crate::Registry;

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
    let added = registry.remote("bank", Failing(bank), Elsewhere);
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
        assert_eq!(world.recorded("order", 7), [], "reactor: {reactor}");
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
        assert_eq!(world.recorded(to, 5), [], "{to}");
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
fn output(to: &str, payload: crate::Any, fact: bool) -> cpb::Output {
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
