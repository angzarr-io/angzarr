//! A caller who waits for a policy or a reactor (BUS-CALL-001): he is told what
//! it made of the event, he waits for what it sends back to the event's own
//! stream and for what that records, and for nothing that it sends elsewhere.

use std::sync::{Arc, Mutex};

use super::direct_tests::{does, noted, notes, Does, Rule, World, HOUR, POLICY};
use crate::angzarr_router::cpb;
use crate::toys::{at, cover, why_failed};
use crate::v1::handler_result::Outcome;
use crate::v1::{AlreadyHandled, HandlerAnswer, HandlerResult, SentMessage, Serialization};
use crate::CommandBookExt as _;

/// Another handler of the order's.
const OTHER: &str = "OrderToOrder";

/// A client's `Do` of `value` to the order 1.
fn order(value: u64) -> (crate::v1::CommandBook, crate::Timestamp) {
    let payload = super::direct_tests::message("order", "Do", value);
    let book = crate::v1::CommandBook::command(cover("order", 1), payload);
    (book.with_id(crate::toys::command_id(value.into())), at(1))
}

/// What of `one` a caller reads: its stream, its value, the values that it
/// recorded, and that it was refused with.
fn told(one: &SentMessage) -> (String, u64, Vec<u64>, Option<u64>) {
    let value = |any: &crate::Any| u64::from_be_bytes(any.value[..].try_into().expect("a value"));
    let recorded = one.recorded.iter().filter_map(angzarr_router::page_event);
    (
        one.cover.as_ref().expect("a stream").aggregate.clone(),
        value(one.payload.as_ref().expect("a payload")),
        recorded.map(value).collect(),
        one.refused.as_ref().map(value),
    )
}

fn answer(outcome: &Outcome) -> &HandlerAnswer {
    match outcome {
        Outcome::Answered(answer) => answer,
        other => panic!("answered: {other:?}"),
    }
}

/// Why `outcome`, `handler`'s, is a failure, by name.
fn why(handler: &str, outcome: &Outcome) -> std::collections::BTreeMap<String, String> {
    why_failed(&HandlerResult {
        handler: handler.to_string(),
        outcome: Some(outcome.clone()),
    })
}

fn sent(outcome: &Outcome) -> Vec<(String, u64, Vec<u64>, Option<u64>)> {
    answer(outcome).sent.iter().map(told).collect()
}

fn to(aggregate: &str, value: u64, recorded: &[u64]) -> (String, u64, Vec<u64>, Option<u64>) {
    (aggregate.to_string(), value, recorded.to_vec(), None)
}

/// Why (BUS-CALL-001, C-1534): the caller waits because he needs what the handler
/// had recorded. A policy and a reactor alike are done for him once their
/// message back is recorded, and he reads it in the answer.
#[tokio::test(start_paused = true)]
async fn a_message_back_to_the_stream_is_told_with_what_it_recorded() {
    for reactor in [false, true] {
        let rule = Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![notes("order", 1, 11)],
            _ => Vec::new(),
        });
        let world = World::of([if reactor { rule.reactor() } else { rule }]);
        let _live = world.started().await;
        let [outcome] = world.waits_for([POLICY], order(10)).await;
        assert_eq!(sent(&outcome), [to("order", 11, &[11])]);
        assert!(!answer(&outcome).already_done);
        assert_eq!(world.asked(POLICY), [10, 11], "the one it recorded too");

        let [again] = world.waits_for([POLICY], order(10)).await;
        assert_eq!(again, Outcome::AlreadyHandled(AlreadyHandled {}));
    }
}

/// Why (BUS-CALL-001): what a handler has recorded on the stream is the call's
/// for every handler that it names. Not waited for, the caller would read a view
/// that lacks what the answer beside it says was recorded.
#[tokio::test(start_paused = true)]
async fn what_came_back_is_waited_for_by_the_other_named_handlers() {
    let world = World::of([
        Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![notes("order", 1, 11)],
            _ => Vec::new(),
        }),
        Rule::new((OTHER, "order"), |value, _| match value {
            11 => vec![notes("order", 1, 12)],
            _ => Vec::new(),
        }),
    ]);
    // The other's message back, sent for the event that came back.
    let script = [Does::Takes, Does::Takes, Does::Hangs];
    world.desk.answers(&cover("order", 1), script);
    let _live = world.started().await;
    let [first, other] = world.waits_for([POLICY, OTHER], order(10)).await;
    assert_eq!(sent(&first), [to("order", 11, &[11])]);
    assert_eq!(
        why(OTHER, &other)["cause"],
        "ANGZARR_REASON_HANDLER_UNAVAILABLE",
        "waited for, to the end of the call's time"
    );
}

/// Why (BUS-CALL-002): a caller told that a handler is done reads a view that he
/// takes to be up to date. One that hangs at the first event that came back has
/// taken too long, also where another that sent something hangs beside it; the
/// two may be slow, and not in an exchange without end.
#[tokio::test(start_paused = true)]
async fn one_that_hangs_at_the_first_event_that_came_back_is_not_done() {
    let world = World::of([
        Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![notes("order", 1, 11)],
            11 => vec![notes("order", 1, 12)],
            _ => Vec::new(),
        }),
        Rule::new((OTHER, "order"), |value, _| match value {
            11 => vec![notes("order", 1, 13)],
            _ => Vec::new(),
        }),
    ]);
    let script = [Does::Takes, Does::Takes, Does::Hangs, Does::Hangs];
    world.desk.answers(&cover("order", 1), script);
    let _live = world.started().await;
    let outcomes = world.waits_for([POLICY, OTHER], order(10)).await;
    for (name, outcome) in [POLICY, OTHER].iter().zip(&outcomes) {
        let late = &why(name, outcome)["cause"];
        assert_eq!(late, "ANGZARR_REASON_HANDLER_UNAVAILABLE", "{name}");
    }
}

/// Why (BUS-CALL-001): what a handler sent back may meet the end of the stream,
/// or its delete. Told as a message that recorded nothing, the caller would take
/// it that the order had heard of it.
#[tokio::test(start_paused = true)]
async fn a_message_back_that_met_the_end_of_the_stream_is_told_as_refused() {
    for (ends, reason) in [
        (true, "ANGZARR_REASON_STREAM_ENDED"),
        (false, "ANGZARR_REASON_STREAM_PURGED"),
    ] {
        let gate = std::sync::Arc::new(tokio::sync::Notify::new());
        let rule = Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![notes("order", 1, 11), does("order", 1, 12)],
            _ => Vec::new(),
        });
        let world = World::of([rule.working_until(&gate)]);
        let _live = world.started().await;
        let over = async {
            // Once it is at work on the call's event.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let id = crate::toys::command_id(9);
            if ends {
                let request = angzarr_proto_transport_distributed::v1::EndStreamRequest {
                    stream: Some(cover("order", 1)),
                    request_id: Some(id),
                    ..Default::default()
                };
                let ended = world.kernel.end_stream(&*world.store, &request).await;
                ended.expect("ended");
            } else {
                let stream = cover("order", 1);
                let stream = crate::toys::sref(&stream);
                let deleted = world.kernel.purge(&*world.store, stream, 1, &id, at(2));
                deleted.await.expect("deleted");
            }
            gate.notify_one();
        };
        let ([outcome], ()) = tokio::join!(world.waits_for([POLICY], order(10)), over);
        let sent = &answer(&outcome).sent;
        assert_eq!(sent.len(), 2);
        for one in sent {
            assert_eq!(one.recorded, []);
            let refused = one.refused.as_ref().expect("refused");
            let why = <crate::v1::Diagnostic as prost::Message>::decode(refused.value.clone());
            let why = why.expect("angzarr's own reason");
            assert_eq!(why.code, reason);
        }
    }
}

/// Why (BUS-CALL-001, C-1535): another stream's answer is not the caller's to
/// wait for, however long it takes. He is told that it was decided, and with it
/// what came back to his own stream, whichever the handler answered first.
#[tokio::test(start_paused = true)]
async fn a_message_to_another_stream_is_told_as_decided_and_not_waited_for() {
    let world = World::of([Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("stock", 7, 20), notes("order", 1, 11)],
        _ => Vec::new(),
    })]);
    world.desk.answers(&cover("stock", 7), [Does::Hangs]);
    let _live = world.started().await;
    let begun = tokio::time::Instant::now();
    let [outcome] = world.waits_for([POLICY], order(10)).await;
    let expected = [to("order", 11, &[11]), to("stock", 20, &[])];
    assert_eq!(sent(&outcome), expected);
    assert_eq!(begun.elapsed(), std::time::Duration::ZERO);
}

/// Why (577: the normal path costs nothing more): where nobody waits, the
/// messages go in the order that the handler answered them, as they always do.
#[tokio::test(start_paused = true)]
async fn where_nobody_waits_the_messages_go_as_they_were_answered() {
    let world = World::of([Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("stock", 7, 20), notes("order", 1, 11)],
        _ => Vec::new(),
    })]);
    world.desk.answers(&cover("stock", 7), [Does::Hangs]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.stuck().await;
    assert_eq!(world.recorded("order", 1), [10]);
}

/// Why (BUS-CALL-001): a command back that the stream refused is an answer, and
/// so is the compensation that it brought. A caller told only of the one would
/// take the order to stand as he left it.
#[tokio::test(start_paused = true)]
async fn a_refused_message_back_is_told_with_its_compensation() {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("order", 1, 11)],
        _ => Vec::new(),
    });
    let world = World::of([rule.refused(|_| noted(99))]);
    let script = [Does::Takes, Does::Refuses];
    world.desk.answers(&cover("order", 1), script);
    let _live = world.started().await;
    let [outcome] = world.waits_for([POLICY], order(10)).await;
    let refused = ("order".to_string(), 11, Vec::new(), Some(11));
    assert_eq!(sent(&outcome), [refused, to("order", 99, &[99])]);
}

/// Why: whoever reads a message elsewhere, or years later, must know how its bytes
/// were made, or it cannot read them; the coordinator reads none, so a format it
/// has never heard of must come out of it on everything that it stores, sends and
/// tells just as it went in.
#[tokio::test(start_paused = true)]
async fn how_each_message_was_written_goes_with_it() {
    let written = |format: &str| {
        Some(Serialization {
            format: format.to_string(),
        })
    };
    let rule = Rule::new((POLICY, "order"), move |value, _| match value {
        10 => vec![cpb::Output {
            serialization: written("a-format"),
            ..does("order", 1, 11)
        }],
        _ => Vec::new(),
    });
    let told = Arc::new(Mutex::new(None));
    let hears = Arc::clone(&told);
    let rule = rule.refused(move |refused| {
        *hears.lock().unwrap() = Some(refused.serialization.clone());
        noted(12)
    });
    let world = World::of([rule]);
    let live = world.started().await;
    (world.desk).answers(&cover("order", 1), [Does::Takes, Does::Refuses]);
    let (mut book, when) = order(10);
    book.page.as_mut().expect("a page").serialization = written("another");

    let [outcome] = world.waits_for([POLICY], (book, when)).await;

    let sent = &answer(&outcome).sent;
    let of_each: Vec<_> = (sent.iter())
        .map(|one| (one.serialization.clone(), one.refused_serialization.clone()))
        .collect();
    let command = (written("a-format"), written("a-format"));
    assert_eq!(of_each, [command, (written("a-format"), None)]);
    assert_eq!(*told.lock().unwrap(), Some(written("a-format")));
    live.quiet().await;
    let events = crate::toys::pages(world.store.inner(), &cover("order", 1));
    let stored: Vec<_> = events.into_iter().map(|page| page.serialization).collect();
    assert_eq!(stored, [written("another"), written("a-format")]);
}

/// Why (C-0677): a message back that cannot be delivered leaves the event
/// unhandled. The caller is told of that failure, and not of an answer.
#[tokio::test(start_paused = true)]
async fn a_message_back_that_fails_is_the_handlers_failure() {
    let world = World::of([Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![notes("order", 1, 11), does("stock", 7, 20)],
        _ => Vec::new(),
    })]);
    let script = [Does::Takes, Does::Away];
    world.desk.answers(&cover("order", 1), script);
    let _live = world.started().await;
    let [outcome] = world.waits_for([POLICY], order(10)).await;
    assert!(why(POLICY, &outcome)
        .values()
        .any(|value| value == "ANGZARR_REASON_HANDLER_UNAVAILABLE"));
    assert_eq!(world.recorded("stock", 7), [20], "sent all the same");
}

/// Why (C-1534, second case): a caller must be able to tell a booking made now
/// from one that the reactor found made, though both answer the same messages.
#[tokio::test(start_paused = true)]
async fn a_reactor_that_finds_its_act_done_says_so() {
    let rule = Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![notes("order", 1, 11)],
        _ => Vec::new(),
    });
    let world = World::of([rule.done_before()]);
    let _live = world.started().await;
    let [outcome] = world.waits_for([POLICY], order(10)).await;
    assert!(answer(&outcome).already_done);
    assert_eq!(sent(&outcome), [to("order", 11, &[11])]);
}

/// Why (577): a handler of another aggregate's events is never handed this
/// one's; waited for, it would be late each time.
#[tokio::test(start_paused = true)]
async fn a_policy_that_does_not_follow_the_aggregate_cannot_be_named() {
    let world = World::of([Rule::new((POLICY, "stock"), |_, _| Vec::new())]);
    let (book, when) = order(10);
    let names = [POLICY.to_string()];
    let sent = (world.kernel).handle_sync(&*world.store, book, &names, when);
    let sent = tokio::time::timeout(HOUR, sent).await.expect("answered");
    let failure = sent.expect_err("refused");
    let crate::Failure::Kernel(error) = failure;
    use coded_diagnostic::Diagnostic as _;
    assert_eq!(error.code(), "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED");
    assert_eq!(world.recorded("order", 1), [] as [u64; 0]);
}
