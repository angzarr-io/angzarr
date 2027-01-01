//! The deletes that a policy answers an event with (the bus's "Deletes that a
//! handler sends"): last of the answer, and never beside a failure.
#![cfg(feature = "delete")]

use std::sync::{Arc, Mutex};

use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::{tombstone, Cause, Delete as _};
use angzarr_proto_transport_distributed::v1::{
    delete_stream_response::Outcome, CatchUpOutcome, DeleteStreamResponse, Deleted,
    EndStreamRequest, EndStreamResponse, MovedOn, NoSuchStream, StreamAdminService,
};

use super::direct_tests::{deletes, does, noted, notes, Does, Rule, World, GONE, POLICY};
use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{AngzarrReason, Code, CodedError};
use crate::angzarr_router::Deadline;
use crate::event_handler::tests::{Scripted, View};
use crate::event_handlers::tests::busy;
use crate::toys::prelude::*;
use crate::toys::{cover, sref};
use crate::v1::{
    command_cause, event_meta::Causation, handler_result, CommandCause, Cover, DeleteStreamRequest,
    EventMeta, EventPage, EventRef, Produced, Sequence,
};
use crate::Remote;
use crate::DEFAULT_STREAMS_AT_ONCE;
use crate::{Registry, StoreError};

/// A policy of the order that answers its event 10 with `answers`, and no
/// other.
fn answering(answers: impl Fn() -> Vec<cpb::Output> + Send + Sync + 'static) -> Rule {
    let rule = Rule::new((POLICY, "order"), move |value, _| match value {
        10 => answers(),
        _ => Vec::new(),
    });
    rule.deleting()
}

fn held(world: &World, stream: &Cover) -> Vec<EventPage> {
    pages(world.store.inner(), stream)
}

/// Whether nothing of `stream` is left but one mark.
fn is_gone(world: &World, stream: &Cover) -> bool {
    matches!(&held(world, stream)[..], [mark] if tombstone::is(mark))
}

/// Why (HANDLER-DELETE-002, C-1437, C-2292): a delete of the handler's own
/// stream takes the event with it, and what else the answer says would be lost.
/// So it goes after everything, what the refusal callback answers included,
/// wherever it stands in the answer; the handler is then handed the delete, and
/// the mark names the event that it answered.
#[tokio::test(start_paused = true)]
async fn a_delete_goes_after_all_else_of_the_answer_and_names_its_event() {
    let (order, stock) = (cover("order", 1), cover("stock", 7));
    let own = order.clone();
    let rule = answering(move || {
        vec![
            deletes(own.clone()),
            does("stock", 7, 1),
            notes("stock", 8, 2),
        ]
    });
    let world = World::of([rule.refused(|_| noted(99))]);
    world.desk.answers(&stock, [Does::Refuses]);
    let desk = Arc::clone(&world.desk);
    let before = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&before);
    world.store.before(At::Delete, move |_| {
        let reached = |of, n| desk.reached(&cover(of, n)).len();
        let all = [
            reached("stock", 7),
            reached("stock", 8),
            reached("order", 1),
        ];
        seen.lock().unwrap().extend(all);
    });
    let live = world.started().await;
    world.records("order", 1, 10).await;
    let event = held(&world, &order).remove(0);
    live.quiet().await;
    // The order's own: its event, and the compensation.
    assert_eq!(*before.lock().unwrap(), [1, 1, 2], "all else was sent");
    assert_eq!(world.asked(POLICY), [10, GONE]);
    assert_eq!(world.stands_at(1), 3);
    assert_eq!(world.letters(), []);

    let [mark] = &held(&world, &order)[..] else {
        panic!("the mark alone: {:?}", held(&world, &order));
    };
    assert!(tombstone::is(mark));
    let of = event.meta.expect("meta");
    let meta = mark.meta.clone().expect("meta");
    assert_eq!(meta.correlation_id, of.correlation_id);
    assert_eq!(meta.program_version, "");
    assert!(meta.recorded_at.is_some());
    let Some(Causation::Command(CommandCause { provenance, .. })) = meta.causation else {
        panic!("a handler's: {meta:?}");
    };
    let produced = Produced {
        causation: Some(EventRef {
            stream: Some(order),
            sequence: Some(Sequence::at(0)),
        }),
        component: POLICY.to_string(),
        depth: 1,
    };
    assert_eq!(
        provenance,
        Some(command_cause::Provenance::Produced(produced))
    );
}

/// Why (C-1724): an account that could not be closed would never be, once the
/// customer it is to be closed for is gone. While any message of the answer is
/// not taken, no delete of it goes, whatever stream it names.
#[tokio::test(start_paused = true)]
async fn no_delete_goes_while_a_message_beside_it_failed() {
    let (order, other) = (cover("order", 1), cover("stock", 8));
    let both = [order.clone(), other.clone()];
    let rule = answering(move || {
        let mut answer: Vec<_> = both.iter().cloned().map(deletes).collect();
        answer.push(does("stock", 7, 1));
        answer
    });
    let world = World::of([rule]);
    world.records("stock", 8, 5).await;
    let stock = cover("stock", 7);
    world
        .desk
        .answers(&stock, [Does::Fails(Code::Internal, "test-wrong")]);
    let live = world.started().await;
    // Something is recorded, so the start did not wait for its look (`toys::looked`).
    live.quiet().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("order", 1), [10]);
    assert_eq!(world.recorded("stock", 8), [5]);
    let (at, _) = world.letter();
    assert_eq!(at, 0);

    assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
    live.quiet().await;
    assert!(is_gone(&world, &order) && is_gone(&world, &other));
    assert_eq!(world.recorded("stock", 7), [1], "once");
    assert_eq!(world.letters(), [], "gone with its stream");
}

/// Why: the event is what brings an answer's deletes about again. Were its own
/// stream deleted while another delete of the answer is still to be done, that
/// one would never be.
#[tokio::test(start_paused = true)]
async fn the_events_own_stream_goes_last_and_not_while_another_is_not_deleted() {
    let own = cover("order", 1);
    let first = own.clone();
    let rule = answering(move || vec![deletes(first.clone()), deletes(cover("bank", 3))]);
    let wrong = CodedError::new(Code::Internal, "test-wrong", []);
    let bank = Bank::answering([Err(wrong), Ok(deleted())]);
    let world = World::over(with(&bank), 0, [rule]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("order", 1), [10], "not before the other");
    assert_eq!(world.letter(), (0, "test-wrong".to_string()));

    assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
    live.quiet().await;
    assert!(is_gone(&world, &own));
    assert_eq!(bank.asked().len(), 2);
}

/// Why (C-1713): a delete asks for a stream to be gone. One that is gone
/// already, and one that never was, are so; nothing is kept of either, and the
/// handler is told nothing of it.
#[tokio::test(start_paused = true)]
async fn a_delete_of_what_is_not_there_is_done() {
    let (gone, never) = (cover("stock", 7), cover("stock", 8));
    let both = [gone.clone(), never.clone()];
    let rule = answering(move || both.iter().cloned().map(deletes).collect());
    let world = World::of([rule.refused(|_| panic!("it is not told"))]);
    world.records("stock", 7, 1).await;
    (world
        .store
        .inner()
        .delete(sref(&gone), 1, &Default::default(), &[])
        .await)
        .expect("deleted");
    let left = held(&world, &gone);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(held(&world, &gone), left, "one mark, the first");
    assert_eq!(held(&world, &never), []);
    assert_eq!(world.stands_at(1), 1);
    assert_eq!(world.letters(), []);
}

/// Why (C-1464's rule, for a delete): what a handler makes of an event is
/// dropped once the event is gone, and a stream deleted by it is gone for good,
/// whatever its other messages can be compensated for. The delete goes only if
/// the event is still there; the handler goes on from the delete it was
/// overtaken by.
#[tokio::test(start_paused = true)]
async fn no_delete_goes_for_an_event_that_was_deleted_while_its_handler_worked() {
    let (order, stock) = (cover("order", 1), cover("stock", 8));
    let store = Arc::new(std::sync::OnceLock::<Arc<FaultyStore<MemoryStore>>>::new());
    let (held_by, own, to) = (Arc::clone(&store), order.clone(), stock.clone());
    let world = World::of([answering(move || {
        let store = held_by.get().expect("the world's");
        let meta = EventMeta::default();
        let deleted = store.delete(sref(&own), 1, &meta, &[]);
        deleted.ready().expect("deleted");
        vec![deletes(to.clone())]
    })]);
    let _first = store.set(Arc::clone(&world.store));
    world.records("stock", 8, 5).await;
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 8), [5], "kept");
    assert_eq!(world.asked(POLICY), [10, GONE]);
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(world.letters(), []);
}

/// The one event of `stream` deleted by a person: whoever waits for it is told so.
async fn delete(world: &World, stream: &Cover) {
    crate::toys::deletes(&world.kernel, &*world.store, stream, 1).await;
}

/// How the order is deleted while its handler works on its event.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Overtaken {
    /// The handler's coordinator hears of it before the handler answers.
    Heard,
    /// It does not: the handler answers in the same moment.
    Unheard,
}

/// The order's event 10 handled by the rule that `made` makes of it, a policy or a
/// `reactor`, the order deleted meanwhile, `how`: the world, and where the
/// handler stood on the order each time it was asked.
async fn overtaken(
    (how, reactor): (Overtaken, bool),
    made: impl FnOnce(Rule) -> Rule,
    answers: impl Fn() -> Vec<cpb::Output> + Send + Sync + 'static,
) -> (World, Vec<u64>) {
    let order = cover("order", 1);
    let store = Arc::new(std::sync::OnceLock::<Arc<FaultyStore<MemoryStore>>>::new());
    let stood = Arc::new(Mutex::new(Vec::new()));
    let (held_by, stands, own) = (Arc::clone(&store), Arc::clone(&stood), order.clone());
    let rule = Rule::new((POLICY, "order"), move |value, _| {
        let store = held_by.get().expect("the world's");
        let at = crate::toys::position(store.inner(), POLICY, &own);
        stands.lock().unwrap().push(at);
        if value == GONE {
            return Vec::new();
        }
        if how == Overtaken::Unheard {
            let meta = EventMeta::default();
            let deleted = store.delete(sref(&own), 1, &meta, &[]);
            deleted.ready().expect("deleted");
        }
        answers()
    });
    let gate = Arc::new(tokio::sync::Notify::new());
    let rule = match how {
        Overtaken::Heard => rule.working_until(&gate),
        Overtaken::Unheard => rule,
    };
    let rule = made(match reactor {
        true => rule.deleting().reactor(),
        false => rule.deleting(),
    });
    let world = World::of([rule]);
    let _first = store.set(Arc::clone(&world.store));
    world.records("stock", 8, 5).await;
    let refused = cover("stock", 6);
    world.desk.answers(&refused, [Does::Refuses]);
    let broken = std::iter::repeat_with(|| Does::Fails(Code::Internal, "test-broken"));
    world.desk.answers(&cover("stock", 4), broken.take(9));
    let live = world.started().await;
    world.records("order", 1, 10).await;
    if how == Overtaken::Heard {
        // The clock moves once every task waits: the handler is at the event,
        // and then its coordinator has heard of the delete.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        assert_eq!(world.asked(POLICY), [10], "at work");
        delete(&world, &order).await;
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        gate.notify_one();
    }
    live.quiet().await;
    if how == Overtaken::Unheard {
        // The delete's caller has its answer.
        live.handlers.told(&order, 2);
        live.quiet().await;
    }
    assert_eq!(
        world.asked(POLICY),
        [10, GONE],
        "then the delete, once each"
    );
    assert_eq!(world.stands_at(1), 2, "past the delete");
    assert_eq!(world.letters(), []);
    assert!(is_gone(&world, &order), "nothing begins it again");
    let stood = stood.lock().unwrap().clone();
    (world, stood)
}

/// Why (C-1464, rulings 465 and 466): the event did happen, and only the handler
/// knows what it leads to elsewhere, so that is sent. What is kept for the handler
/// on the deleted stream is not: it would say that an event was handled which is
/// not there. The answer to the delete can undo the rest.
#[tokio::test(start_paused = true)]
async fn an_answer_to_an_event_deleted_meanwhile_is_sent_and_nothing_of_it_saved() {
    for reactor in [false, true] {
        let answers = || {
            vec![
                does("stock", 7, 1),
                notes("stock", 9, 2),
                deletes(cover("stock", 8)),
            ]
        };
        let (world, stood) = overtaken((Overtaken::Heard, reactor), |rule| rule, answers).await;
        assert_eq!(world.recorded("stock", 7), [1]);
        assert_eq!(world.recorded("stock", 9), [2]);
        assert_eq!(world.recorded("stock", 8), [5], "no delete goes");
        assert_eq!(stood, [0, 0], "nothing saved, reactor: {reactor}");
    }
}

/// Why (C-2298, rulings 465 and 515): only the handler knows what a refusal
/// means, a reactor's act outside among it. It learns that the event was deleted,
/// and nothing that it held. Its fact for the deleted stream
/// records nothing and is no failure: a letter could never be handled. But what
/// it was to undo stands, so an operator is alerted.
#[tokio::test(start_paused = true)]
async fn a_refusal_is_told_though_the_events_stream_was_deleted_meanwhile() {
    for reactor in [false, true] {
        let logged = crate::testing::Logged::new();
        let _here = tracing::dispatcher::set_default(&logged.dispatch());
        let told = Arc::new(Mutex::new(0));
        let count = Arc::clone(&told);
        let made = move |rule: Rule| {
            rule.refused(move |refused| {
                let trigger = refused.trigger.as_ref().expect("its event");
                assert!(tombstone::is(&trigger.pages[0]), "{trigger:?}");
                *count.lock().unwrap() += 1;
                noted(98)
            })
        };
        let answers = || vec![does("stock", 6, 1)];
        let (world, stood) = overtaken((Overtaken::Heard, reactor), made, answers).await;
        assert_eq!(*told.lock().unwrap(), 1);
        assert_eq!(world.recorded("order", 1), [GONE]);
        assert_eq!(stood, [0, 0], "nothing saved, reactor: {reactor}");
        let mut alerts = logged.of(crate::log::FACT);
        alerts.retain(|line| line.level == tracing::Level::ERROR);
        let said: Vec<_> = alerts.iter().map(|line| line.field("message")).collect();
        let once = [Some("a compensation to a stream that is over")];
        assert_eq!(said, once, "reactor: {reactor}");
    }
}

/// Why (ruling 466): a message that fails for good leaves no letter once its event was
/// deleted, for there is nothing left to put back. The log is then the one trace: it
/// names the handler and the stream, not the message or why it failed.
#[tokio::test(start_paused = true)]
async fn a_message_that_fails_for_an_event_deleted_meanwhile_is_logged() {
    for how in [Overtaken::Heard, Overtaken::Unheard] {
        for reactor in [false, true] {
            let logged = crate::testing::Logged::new();
            let _here = tracing::dispatcher::set_default(&logged.dispatch());
            let answers = || vec![does("stock", 4, 1)];
            let (world, _) = overtaken((how, reactor), |rule| rule, answers).await;
            assert_eq!(world.recorded("stock", 4), [0; 0]);
            let lines = logged.of(crate::log::CONTENTION).into_iter().map(|line| {
                let field = |name| line.field(name).unwrap_or_default().to_string();
                ["component", "expected", "actual", "reason", "outcome"].map(field)
            });
            let refused = "angzarr-ports-store-position-moved";
            assert_eq!(
                lines.collect::<Vec<_>>(),
                [[POLICY, "0", "1", refused, "covered"]],
                "{how:?}, reactor: {reactor}"
            );
        }
    }
}

/// Why: the coordinator may learn of the delete from the answer itself: a fact for
/// the stream is not taken, or a delete is held back. It knows then as much as if it
/// had been told, and saves nothing. Of any other answer it knows nothing: the event
/// counts as handled, and the delete follows.
#[tokio::test(start_paused = true)]
async fn a_delete_that_the_answer_itself_meets_is_known_of() {
    type Answers = fn() -> Vec<cpb::Output>;
    let rows: [(Answers, u64); 4] = [
        (|| vec![notes("order", 1, 98)], 0),
        (|| vec![does("order", 1, 98)], 0),
        (|| vec![deletes(cover("stock", 8))], 0),
        (|| vec![does("stock", 7, 1)], 1),
    ];
    for reactor in [false, true] {
        for (row, (answers, then)) in rows.iter().enumerate() {
            let how = (Overtaken::Unheard, reactor);
            let (world, stood) = overtaken(how, |rule| rule, *answers).await;
            assert_eq!(stood, [0, *then], "row {row}, reactor: {reactor}");
            assert_eq!(world.recorded("stock", 8), [5]);
        }
    }
}

/// Why: a store that cannot say whether the event is still there has not said
/// that it is. Nothing is deleted on a guess.
#[tokio::test(start_paused = true)]
async fn no_delete_goes_while_the_store_cannot_say_whether_its_event_is_there() {
    let stock = cover("stock", 8);
    let store = Arc::new(std::sync::OnceLock::<Arc<FaultyStore<MemoryStore>>>::new());
    let (held_by, to) = (Arc::clone(&store), stock.clone());
    let calls = Arc::new(Mutex::new(0));
    let called = Arc::clone(&calls);
    let world = World::of([answering(move || {
        let mut calls = called.lock().unwrap();
        *calls += 1;
        if *calls == 1 {
            held_by.get().expect("the world's").fail_read(1);
        }
        vec![deletes(to.clone())]
    })]);
    let _first = store.set(Arc::clone(&world.store));
    let at = Arc::new(Mutex::new(Vec::new()));
    let deleted_at = Arc::clone(&at);
    (world.store).before(At::Delete, move |_| {
        deleted_at.lock().unwrap().push(*calls.lock().unwrap());
    });
    world.records("stock", 8, 5).await;
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(*at.lock().unwrap(), [2], "at the call after");
    assert!(is_gone(&world, &stock));
}

/// Why: a handler may delete what it keeps of a stream when that stream is
/// deleted. The event it answers is then the delete, which is there.
#[tokio::test(start_paused = true)]
async fn a_delete_answered_to_a_delete_goes() {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        GONE => vec![deletes(cover("stock", 8))],
        _ => Vec::new(),
    });
    let world = World::of([rule.deleting()]);
    world.records("stock", 8, 5).await;
    world.records("order", 1, 10).await;
    let order = cover("order", 1);
    let meta = EventMeta::default();
    let deleted = world.store.delete(sref(&order), 1, &meta, &[]);
    deleted.ready().expect("deleted");
    let live = world.started().await;
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
    live.quiet().await;
    assert!(is_gone(&world, &cover("stock", 8)));
    assert_eq!(world.letters(), []);
}

/// Why: a policy may answer a stream's delete with a delete of that stream, as
/// one that deletes on every last event does. If each made another mark, it
/// would be handed one for ever.
#[tokio::test(start_paused = true)]
async fn a_delete_answered_with_a_delete_ends() {
    let rule = Rule::new((POLICY, "order"), |_, stream| vec![deletes(stream.clone())]);
    let world = World::of([rule.deleting()]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY), [10, GONE]);
    assert!(is_gone(&world, &cover("order", 1)));
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(world.letters(), []);
}

/// The medium takes nothing more.
fn lost() -> StoreError {
    StoreError::transient(Cause::new(angzarr_ports::faulty::INJECTED, []))
}

/// Why (HANDLER-DELETE-002): the process can stop once its own stream is gone
/// and the position is not saved. The event is not there to be handled again:
/// the handler goes on from the delete, and sends nothing twice.
#[tokio::test(start_paused = true)]
async fn after_a_crash_between_the_delete_and_the_position_the_handler_is_told_of_it() {
    let order = cover("order", 1);
    let own = order.clone();
    let rule = answering(move || vec![deletes(own.clone()), notes("stock", 7, 1)]);
    let world = World::of([rule]);
    let store = Arc::clone(&world.store);
    let writes = Arc::new(tokio::sync::Notify::new());
    let told = Arc::clone(&writes);
    world.store.before(At::Delete, move |_| {
        let medium = Arc::clone(&store);
        // The delete lands, and nothing after it: the position is the next.
        store.before(At::Write, move |_| {
            medium.refuse_writes(Some(lost()));
            told.notify_one();
        });
    });
    let live = world.started().await;
    world.records("order", 1, 10).await;
    writes.notified().await;
    live.crash().await;
    assert!(is_gone(&world, &order));
    assert_eq!(world.stands_at(1), 0, "not saved");

    world.store.refuse_writes(None);
    let live = world.started().await;
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
    live.quiet().await;
    assert_eq!(world.asked(POLICY).last(), Some(&GONE));
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(world.recorded("stock", 7), [1], "once");
    assert_eq!(world.letters(), []);
}

/// Why (C-0728's rule for a delete): an event recorded between the read of the
/// stream and its delete is of the stream that was to go. The delete is made on
/// the stream as it is then, and none is left behind it.
#[tokio::test(start_paused = true)]
async fn an_event_recorded_meanwhile_goes_with_the_others() {
    let stock = cover("stock", 7);
    let to = stock.clone();
    let world = World::of([answering(move || vec![deletes(to.clone())])]);
    world.records("stock", 7, 1).await;
    let late = held(&world, &stock).remove(0);
    let meant = stock.clone();
    world.store.before(At::Delete, move |store| {
        let late = [EventPage {
            sequence: Some(Sequence::at(1)),
            ..late
        }];
        let write = Write::append("another", sref(&meant), 1, &late);
        store.write(write).ready().expect("recorded");
    });
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let [mark] = &held(&world, &stock)[..] else {
        panic!("the mark alone: {:?}", held(&world, &stock));
    };
    assert!(tombstone::is(mark));
    assert_eq!(mark.plain_sequence(), 2, "after both");
    assert_eq!(world.letters(), []);
}

/// Why: two copies of a handler answer the same event. The second finds the
/// stream gone between its read and its delete, and that is what it asked for:
/// no second mark, and no failure.
#[tokio::test(start_paused = true)]
async fn a_stream_that_another_copy_deleted_meanwhile_is_deleted() {
    let stock = cover("stock", 7);
    let to = stock.clone();
    let world = World::of([answering(move || vec![deletes(to.clone())])]);
    world.records("stock", 7, 1).await;
    let meant = stock.clone();
    let others = EventMeta {
        program_version: "the other's".to_string(),
        ..EventMeta::default()
    };
    let theirs = others.clone();
    world.store.before(At::Delete, move |store| {
        store
            .delete(sref(&meant), 1, &theirs, &[])
            .ready()
            .expect("deleted");
    });
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(held(&world, &stock), [tombstone::page(1, others)]);
    assert_eq!(world.stands_at(1), 1);
    assert_eq!(world.letters(), []);
}

/// Why: a store can delete and fail to say so. Tried again, the delete finds
/// what it did.
#[tokio::test(start_paused = true)]
async fn a_delete_whose_answer_was_lost_is_done() {
    let stock = cover("stock", 7);
    let to = stock.clone();
    let world = World::of([answering(move || vec![deletes(to.clone())])]);
    world.records("stock", 7, 1).await;
    let live = world.started().await;
    let store = Arc::clone(&world.store);
    world
        .store
        .before(At::Delete, move |_| store.fail([Fault::LandsThenFails]));
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert!(is_gone(&world, &stock));
    assert_eq!(world.stands_at(1), 1);
    assert_eq!(world.letters(), []);
}

/// Why: a store can delete the event's own stream, fail to say so, and be tried
/// no more. The event is given up, but it is gone: no letter of an event that is
/// not there may be left, and the handler goes on from the delete.
#[tokio::test(start_paused = true)]
async fn an_event_that_went_with_its_stream_leaves_no_letter() {
    let own = cover("order", 1);
    let to = own.clone();
    let world = World::of([answering(move || vec![deletes(to.clone())])]);
    let live = world.started().await;
    let store = Arc::clone(&world.store);
    world
        .store
        .before(At::Delete, move |_| store.fail([Fault::LandsThenFails]));
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert!(is_gone(&world, &own));
    assert_eq!(world.letters(), []);
    assert_eq!(world.asked(POLICY), [10, GONE]);
    assert_eq!(world.stands_at(1), 2);
}

/// Why (C-1550, ruling 431c): a caller waits for a read model to have his
/// events, and they are deleted before it is handed them. That it was then told
/// of the delete is not an answer about them: he is told that the stream is
/// gone.
#[tokio::test(start_paused = true)]
async fn a_caller_whose_events_are_deleted_before_they_are_handed_is_told_so() {
    let view = Scripted::default();
    let world = overtaken_by_its_delete(&view).await;
    assert_eq!(view.handed(), [1], "the delete alone");
    assert_eq!(world.letters(), []);
}

/// Why (C-1550, ruling 431c): that the projector could not take the delete is
/// not the caller's affair: his command was accepted, and what he waited for is
/// gone. The projector's failure has its dead letter, as any has.
#[tokio::test(start_paused = true)]
async fn a_caller_is_told_so_too_when_the_projector_fails_on_the_delete() {
    // For good, whoever hands it the delete again; and away for a while.
    for (code, times, letters) in [(Code::Internal, 9, 1), (Code::Unavailable, 1, 0)] {
        let fails = CodedError { code, ..away() };
        let view = Scripted::failing(std::iter::repeat_n(fails, times));
        let world = overtaken_by_its_delete(&view).await;
        assert_eq!(world.letters().len(), letters, "{code:?}");
    }
}

/// `view` reads the orders. The order 1 is deleted before it is handed the
/// first event of it, whose caller waits for it, and is told that the stream is
/// gone.
async fn overtaken_by_its_delete(view: &Scripted) -> World {
    let mut registry = Registry::new();
    let projector = View(view.clone());
    (registry.handler_projector(&["order"], projector)).expect("registered");
    let world = World::over(registry, 1, []);
    let live = world.started().await;
    // Every instance is at other orders: the order 1 has to wait for one.
    let failures = std::mem::take(&mut view.0.lock().unwrap().failures);
    let gate = busy(view);
    let others = DEFAULT_STREAMS_AT_ONCE.get();
    for n in 2..2 + others as u128 {
        world.records("order", n, 0).await;
    }
    while view.handed().len() < others {
        tokio::task::yield_now().await;
    }
    let deleted = async {
        while world.recorded("order", 1).is_empty() {
            tokio::task::yield_now().await;
        }
        delete(&world, &cover("order", 1)).await;
        let mut script = view.0.lock().unwrap();
        script.handed.clear();
        (script.failures, script.busy) = (failures, None);
        gate.notify_waiters();
    };
    let (told, ()) = tokio::join!(world.records_and_waits(1, 10), deleted);
    let handler_result::Outcome::Failed(why) = told else {
        panic!("it had not the events: {told:?}");
    };
    let deleted = AngzarrReason::StreamDeleted.as_str_name();
    assert_eq!(why.code, deleted);
    live.quiet().await;
    world
}

// ------------------------------------------------------ what a delete may say

/// Why (C-0992): one message that is wrong refuses the whole answer, before
/// anything of it is sent. A handler cannot be told that a stream had moved on,
/// nor what another handler made of the delete, so it may not ask; and one whose
/// two names differ says not which stream is to go.
#[tokio::test(start_paused = true)]
async fn a_delete_that_says_more_than_its_stream_refuses_the_answer() {
    type Wrong = fn(&mut DeleteStreamRequest, &mut cpb::Output);
    let wrongs: [(&str, Wrong); 6] = [
        ("cover", |_, output| output.cover = Some(cover("stock", 9))),
        ("expected_sequence", |request, _| {
            request.expected_sequence = Some(Sequence::at(1));
        }),
        ("handlers", |request, _| {
            request.handlers = vec!["OrderSummary".to_string()];
        }),
        ("stream", |request, output| {
            (request.stream, output.cover) = (None, None);
        }),
        ("stream.edition", |request, output| {
            let edition = Some("what-if".to_string());
            let of = Cover {
                edition,
                ..cover("stock", 8)
            };
            (request.stream, output.cover) = (Some(of.clone()), Some(of));
        }),
        ("body", |_, _| {}),
    ];
    for (field, wrong) in wrongs {
        let answer = move || {
            let mut request = DeleteStreamRequest {
                stream: Some(cover("stock", 8)),
                ..DeleteStreamRequest::default()
            };
            let mut output = deletes(cover("stock", 8));
            wrong(&mut request, &mut output);
            let request = crate::payload::pack(&request);
            output.body = Some(match field {
                "body" => cpb::output::Body::Fact(request),
                _ => cpb::output::Body::Command(request),
            });
            vec![notes("stock", 7, 1), output]
        };
        let world = refused(answering(answer)).await;
        let letter = crate::toys::one_letter(world.store.inner());
        let why = format!("{:?}", letter.failure);
        assert!(why.contains("angzarr-embedded-malformed-delete"), "{why}");
        assert!(why.contains(field), "{field}: {why}");
    }
}

/// Why (C-0992, ruling 14.126): a delete is what its handler declares, as any
/// message: a handler that never said so must not remove a stream.
#[tokio::test(start_paused = true)]
async fn a_delete_that_its_handler_did_not_declare_refuses_the_answer() {
    let answer = |_, _: &Cover| vec![notes("stock", 7, 1), deletes(cover("stock", 8))];
    let world = refused(Rule::new((POLICY, "order"), answer)).await;
    let undeclared = AngzarrReason::UndeclaredOutput.as_str_name();
    assert_eq!(world.letter(), (0, undeclared.to_string()));
}

/// Why: there is no such stream in an aggregate that nobody has, and a delete of
/// one that is not there is done. So a misspelt aggregate would read as deleted.
#[tokio::test(start_paused = true)]
async fn a_delete_in_an_aggregate_that_nobody_has_refuses_the_answer() {
    let answer = || vec![notes("stock", 7, 1), deletes(cover("stok", 8))];
    let world = refused(answering(answer)).await;
    let unknown = AngzarrReason::PolicyCommandUnknownAggregate.as_str_name();
    assert_eq!(world.letter(), (0, unknown.to_string()));
}

/// A world whose `rule` answered the order's first event wrongly: nothing of
/// the answer was sent, and the stock 8 keeps its event.
async fn refused(rule: Rule) -> World {
    let world = World::of([rule]);
    world.records("stock", 8, 5).await;
    let live = world.started().await;
    // Something is recorded, so the start did not wait for its look (`toys::looked`).
    live.quiet().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.recorded("stock", 8), [5]);
    assert_eq!(world.desk.reached(&cover("stock", 7)), []);
    assert_eq!(world.stands_at(1), 0);
    world
}

// ------------------------------------------------ on the store that hosts use

/// The kernel's deletes over a database file, which guards a stream's head in
/// SQL and where whoever comes between has a connection of his own.
mod on_sqlite {
    use super::super::direct_tests::message;
    use super::*;
    use crate::v1::CommandBook;
    use crate::{CommandBookExt as _, PositionKey};
    use angzarr_store_sqlite::SqliteStore;

    type File = Arc<FaultyStore<SqliteStore>>;

    fn database() -> test_dir::TestFile {
        let of = concat!(env!("CARGO_PKG_NAME"), "-deletes-on-sqlite");
        test_dir::TestFile::new(of, "state.db")
    }

    async fn open(path: &std::path::Path) -> SqliteStore {
        let options = Default::default();
        let open = angzarr_store_sqlite::connect::to_write(path, &options);
        SqliteStore::over(open.await.expect("open"))
    }

    async fn opened(file: &test_dir::TestFile) -> File {
        Arc::new(FaultyStore::new(open(file).await))
    }

    /// What another process does to `stream`, at 1, in the same file: the call
    /// it comes before waits for it.
    fn another_process(
        file: &test_dir::TestFile,
        stream: Cover,
        records: bool,
    ) -> impl FnOnce(&SqliteStore) + Send + 'static {
        let path = file.to_path_buf();
        let does = async move {
            let theirs = open(&path).await;
            let at = sref(&stream);
            if records {
                let page = angzarr_ports::contract::page(1, 1);
                let write = Write::append("another", at, 1, std::slice::from_ref(&page));
                theirs.write(write).await.map(drop).expect("recorded");
            } else {
                let meta = EventMeta::default();
                theirs
                    .delete(at, 1, &meta, &[])
                    .await
                    .map(drop)
                    .expect("deleted");
            }
        };
        move |_| {
            let theirs = std::thread::spawn(move || {
                let mut runtime = tokio::runtime::Builder::new_current_thread();
                let runtime = runtime.enable_all().build().expect("a runtime");
                runtime.block_on(does);
            });
            theirs.join().expect("done");
        }
    }

    async fn stored(store: &File, stream: &Cover) -> Vec<EventPage> {
        let read = store.read(sref(stream), 0, None).await;
        read.expect("read").pages
    }

    /// Why (C-1437): the handler's own stream goes with the event it is on, in a
    /// write that its position is no part of. It is then handed the mark, once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_handler_deletes_the_stream_it_is_on() {
        let file = database();
        let store = opened(&file).await;
        let order = cover("order", 1);
        let own = order.clone();
        let rule = answering(move || vec![deletes(own.clone()), notes("stock", 7, 1)]);
        let world = World::of([rule]);
        let live = world.started_over(&store).await;
        world.records_in(&*store, ("order", 1), 10).await;
        live.quiet().await;
        let [mark] = &stored(&store, &order).await[..] else {
            panic!("the mark alone");
        };
        assert!(tombstone::is(mark));
        assert_eq!(mark.plain_sequence(), 1);
        assert_eq!(stored(&store, &cover("stock", 7)).await.len(), 1);
        assert_eq!(world.asked(POLICY), [10, GONE]);
        let key = PositionKey {
            handler: POLICY,
            stream: sref(&order),
        };
        assert_eq!(store.position(key).await, Ok(2));
    }

    /// Why (C-0728's rule for a delete): the head is read, and then the delete
    /// is made on it. What another process records between the two goes too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_event_that_another_process_recorded_meanwhile_goes_with_the_others() {
        let file = database();
        let store = opened(&file).await;
        let stock = cover("stock", 8);
        let to = stock.clone();
        let world = World::of([answering(move || vec![deletes(to.clone())])]);
        world.records_in(&*store, ("stock", 8), 5).await;
        store.before(At::Delete, another_process(&file, stock.clone(), true));
        let live = world.started_over(&store).await;
        world.records_in(&*store, ("order", 1), 10).await;
        live.quiet().await;
        assert!(store.ran(At::Delete), "it came between");
        let [mark] = &stored(&store, &stock).await[..] else {
            panic!("the mark alone");
        };
        assert!(tombstone::is(mark));
        assert_eq!(mark.plain_sequence(), 2, "after both");
    }

    /// Why (C-1316): a command decided on a stream that is deleted before its
    /// events are written must not bring the stream back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_command_overtaken_by_a_delete_records_nothing() {
        let file = database();
        let store = opened(&file).await;
        let order = cover("order", 1);
        let world = World::of([]);
        world.records_in(&*store, ("order", 1), 10).await;
        store.before(At::Write, another_process(&file, order.clone(), false));
        let payload = message("order", "Do", 11);
        let book = CommandBook::command(order.clone(), payload).with_id(crate::toys::another_id());
        let when = crate::toys::at(2000);
        let refused = world.kernel.handle_any(&*store, book, when).await;
        let refused = refused.expect_err("the stream is deleted");
        assert!(store.ran(At::Write), "it came between");
        let deleted = AngzarrReason::StreamDeleted.as_str_name();
        assert!(format!("{refused:?}").contains(deleted), "{refused:?}");
        let [mark] = &stored(&store, &order).await[..] else {
            panic!("the mark alone");
        };
        assert!(tombstone::is(mark));
    }

    /// Why (STORE-DELETE-001): whoever reads the file at the instant of a delete
    /// keeps the log from being emptied, and what was deleted stands in it. The
    /// person who asks for the delete again, once the reader has left, is
    /// answered that it is deleted: then its bytes are gone too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_delete_asked_for_again_empties_the_log_that_a_reader_kept() {
        use angzarr_ports::{ReadStore as _, ReadUnit as _};
        use file_system::Fs as _;
        let file = database();
        let store = opened(&file).await;
        let world = World::of([]);
        world.records_in(&*store, ("order", 1), 10).await;
        let order = cover("order", 1);
        let request = DeleteStreamRequest {
            stream: Some(order.clone()),
            request_id: Some(crate::toys::root(7)),
            ..DeleteStreamRequest::default()
        };
        let asked = async || {
            let answer = world.kernel.delete_stream(&*store, &request).await;
            answer.expect("answered").outcome
        };
        // The real filesystem: the file is a TestFile's, on the disk.
        let dir = file.parent().expect("a directory");
        let disk = file_system::Os::new(os::host(), dir).expect("the disk");
        let logged = || {
            let mut log = file.as_os_str().to_owned();
            log.push("-wal");
            let log = disk.metadata(std::path::Path::new(&log));
            log.expect("the log").len
        };
        let readers = open(&file).await;
        let mut reader = readers.begin_read().await.expect("begun");
        reader.head(sref(&order)).await.expect("read");
        assert!(matches!(asked().await, Some(Outcome::Deleted(_))));
        assert!(logged() > 0, "the reader keeps it");
        let left = stored(&store, &order).await;
        // A dropped read ends on its connection's own thread, some time after:
        // it has left the file once its store is closed, which waits for it.
        drop(reader);
        readers.close().await.expect("closed");
        assert!(matches!(asked().await, Some(Outcome::Deleted(_))));
        assert_eq!(logged(), 0);
        assert_eq!(stored(&store, &order).await, left);
    }
}

// ------------------------------------------------------- a stream elsewhere

/// The process that has the bank's streams.
#[derive(Clone, Default)]
struct Bank {
    answers: Arc<Mutex<Vec<Result<DeleteStreamResponse, CodedError>>>>,
    asked: Arc<Mutex<Vec<DeleteStreamRequest>>>,
}

impl Bank {
    fn answering(
        answers: impl IntoIterator<Item = Result<DeleteStreamResponse, CodedError>>,
    ) -> Bank {
        let bank = Bank::default();
        bank.answers.lock().unwrap().extend(answers);
        bank
    }

    fn asked(&self) -> Vec<DeleteStreamRequest> {
        self.asked.lock().unwrap().clone()
    }
}

impl StreamAdminService for Bank {
    fn delete_stream<'a>(
        &'a self,
        request: &'a DeleteStreamRequest,
        _: Deadline,
    ) -> crate::angzarr_router::send::BoxFuture<'a, Result<DeleteStreamResponse, CodedError>> {
        self.asked.lock().unwrap().push(request.clone());
        Box::pin(std::future::ready(self.answers.lock().unwrap().remove(0)))
    }

    crate::toys::never_called! {
        end_stream(EndStreamRequest) -> EndStreamResponse,
    }
}

fn with(bank: &Bank) -> Registry {
    let mut registry = Registry::new();
    (registry.remote(
        "bank",
        Remote::new(crate::toys::Elsewhere).deletes(bank.clone()),
    ))
    .expect("registered");
    registry
}

fn said(outcome: Outcome) -> DeleteStreamResponse {
    DeleteStreamResponse {
        outcome: Some(outcome),
    }
}

fn deleted() -> DeleteStreamResponse {
    said(Outcome::Deleted(Deleted::default()))
}

fn away() -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: "test-away".to_string(),
        args: Default::default(),
        code: Code::Unavailable,
    }
}

/// Why (C-1437, C-1713): a policy deletes a stream of another process as it
/// deletes one here. The one who is asked learns the message's id and its
/// correlation, so that the same delete sent again is the same request, and what led
/// to it; there being no such stream is as good.
#[tokio::test(start_paused = true)]
async fn a_delete_of_a_stream_elsewhere_is_asked_of_its_process() {
    for answer in [deleted(), said(Outcome::NoSuchStream(NoSuchStream {}))] {
        let bank = Bank::answering([Ok(answer)]);
        let rule = answering(|| vec![deletes(cover("bank", 3))]);
        let world = World::over(with(&bank), 0, [rule]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        let [asked] = &bank.asked()[..] else {
            panic!("once: {:?}", bank.asked());
        };
        let event = held(&world, &cover("order", 1)).remove(0);
        let correlation = event.meta.expect("meta").correlation_id;
        let produced = Produced {
            causation: Some(EventRef {
                stream: Some(cover("order", 1)),
                sequence: Some(Sequence::at(0)),
            }),
            component: POLICY.to_string(),
            depth: 1,
        };
        assert_eq!(asked.produced, Some(produced), "as on a command");
        assert_eq!(asked.stream, Some(cover("bank", 3)));
        assert!(asked.request_id.is_some());
        assert_eq!(asked.correlation_id, correlation);
        assert_eq!((asked.expected_sequence, &*asked.handlers), (None, &[][..]));
        assert_eq!(world.stands_at(1), 1);
        assert_eq!(world.letters(), []);
    }
}

/// Why (ruling 502): a delete that nothing carries to the aggregate's process
/// would never be done, however often it is tried. Its event is a letter at the
/// first try, which says what the application left out and of which aggregate.
#[tokio::test(start_paused = true)]
async fn a_delete_elsewhere_that_nothing_was_given_for_fails_for_good() {
    let mut registry = Registry::new();
    let bank = Remote::new(crate::toys::Elsewhere);
    registry.remote("bank", bank).expect("registered");
    let rule = answering(|| vec![deletes(cover("bank", 3))]);
    let world = World::over(registry, 3, [rule]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let [letter] = &world.letters()[..] else {
        panic!("one letter: {:?}", world.letters());
    };
    let said = format!("{letter:?}");
    assert!(said.contains("deletes-elsewhere-not-given"), "{said}");
    assert!(said.contains("bank"), "{said}");
    assert_eq!(world.asked(POLICY), [10], "asked once");
}

/// Why (C-1726, ruling 690): a delete asks its target as any message does, so one that
/// did not take it holds the event up for as long as it is away, with no dead letter.
#[tokio::test(start_paused = true)]
async fn a_delete_whose_target_is_away_waits_with_no_dead_letter() {
    let stopped = || Err(CodedError::spec(AngzarrReason::ComponentStopped, []));
    let bank = Bank::answering([stopped(), stopped(), stopped(), Ok(deleted())]);
    let world = World::over(
        with(&bank),
        0,
        [answering(|| vec![deletes(cover("bank", 3))])],
    );
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.letters(), []);
    assert_eq!(world.stands_at(1), 1, "deleted, and then handled");
    assert_eq!(bank.asked().len(), 4);
}

/// Why (C-1713, C-1726): nothing may say that a stream is gone that is not. A
/// process that cannot delete, one that cannot be reached, and one whose answer
/// says neither, each hold the event back; asked again, it is the same request. Only the
/// first of them no wait mends.
#[tokio::test(start_paused = true)]
async fn a_delete_elsewhere_that_is_not_done_holds_its_event_back() {
    let cannot = CodedError {
        key: AngzarrReason::DeleteNotEnabled.as_str_name().to_string(),
        code: Code::FailedPrecondition,
        ..away()
    };
    let moved = said(Outcome::MovedOn(MovedOn::default()));
    let rows = [
        (Err(cannot.clone()), Some(cannot.key)),
        (Err(away()), None),
        (Ok(moved), None),
        (Ok(DeleteStreamResponse { outcome: None }), None),
    ];
    for (answer, why) in rows {
        let case = format!("{answer:?}");
        let bank = Bank::answering([answer, Ok(deleted())]);
        let rule = answering(|| vec![deletes(cover("bank", 3))]);
        let world = World::over(with(&bank), 0, [rule]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        world.records("order", 1, 11).await;
        live.quiet().await;
        if let Some(why) = why {
            assert_eq!(world.letter(), (0, why));
            assert_eq!(world.stands_at(1), 0, "{case}");
            world.caught_up(1).await;
            live.quiet().await;
        }
        assert_eq!(world.letters(), [], "{case}");
        assert_eq!(world.stands_at(1), 2, "{case}");
        assert_eq!(world.asked(POLICY), [10, 10, 11], "{case}: in order");
        let asked = bank.asked();
        assert_eq!(asked[0], asked[1], "{case}: the same request");
    }
}
