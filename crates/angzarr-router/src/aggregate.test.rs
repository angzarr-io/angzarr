//! AggregateDispatch: Handle for commands and Record for facts (decision
//! 14.121), each routed by type through its own table before rebuild; every
//! handler's Emit run to its end as one decision (decision 14.104), with no
//! step cap; a command's refusal an OK answer in the refused arm and every
//! outcome with no business answer an error (decision 14.124), a fact's
//! error always a bug's; the step-idempotence test helper.

use std::sync::{Arc, Mutex};

use angzarr_proto::{payload, Any};
use prost::Message;

use crate::aggregate::{AggregateDispatch, Continues, Emit, FactEmit, InputArm, NotIdempotent};
use crate::cpb;
use crate::error::{AngzarrReason, Bug, BugExt, Code, HandlerError, Refusal, RetryableStatus};
use crate::pb;
use crate::test_support::*;
use crate::type_url;

fn typed(fq: &str, key: &str) -> Any {
    let mut any = cover_any(key);
    any.type_url = type_url(fq);
    any
}

/// Each applied Cover event's aggregate and sequence, in order.
type Applied = Arc<Mutex<Vec<(String, u64)>>>;

fn recording(applied: Applied) -> crate::rebuild::Rebuilder<TestState> {
    fresh_rebuilder().apply_with_context(&cover_full_name(), move |s: &mut TestState, any, ctx| {
        let aggregate = pb::Cover::decode(any.value.clone())?.aggregate;
        applied
            .lock()
            .unwrap()
            .push((aggregate.clone(), ctx.sequence.sequence));
        s.applied.push(aggregate);
        Ok(())
    })
}

/// An aggregate whose `test.Bump(key)` emits a bump of `key`, and whose fact
/// `test.Seen(key)` records a bump of `key`.
fn bumps(applied: Applied) -> AggregateDispatch<TestState> {
    AggregateDispatch::new("bumps", "bumps", recording(applied))
        .with_rules_version("1.4.2")
        .on_command("test.Bump", |cmd, _state, _ctx| {
            let key = pb::Cover::decode(cmd.value.clone()).unwrap().aggregate;
            Ok(Emit::of([cover_any(&key)]))
        })
        .on_fact("test.Seen", |fact, _state, _ctx| {
            let key = pb::Cover::decode(fact.value.clone()).unwrap().aggregate;
            Ok(FactEmit::of([cover_any(&key)]))
        })
}

/// A history of bumps of `history`, at sequences 0...
fn bumped(history: &[&str]) -> pb::EventBook {
    pb::EventBook {
        pages: history
            .iter()
            .zip(0..)
            .map(|(k, seq)| sequenced_event_page(seq, cover_any(k)))
            .collect(),
        next_sequence: Some(pb::Sequence::at(history.len() as u64)),
        ..Default::default()
    }
}

/// `req` over a history of bumps of `history`.
fn over(mut req: cpb::HandleRequest, history: &[&str]) -> cpb::HandleRequest {
    req.history = Some(bumped(history));
    req
}

fn keys(events: &[Any]) -> Vec<String> {
    events
        .iter()
        .map(|e| pb::Cover::decode(e.value.clone()).unwrap().aggregate)
        .collect()
}

fn events_of(resp: &cpb::HandleResponse) -> Vec<String> {
    keys(&accepted(resp).events)
}

fn recorded_of(resp: &cpb::RecordResponse) -> Vec<String> {
    keys(&resp.accepted.as_ref().expect("accepted").events)
}

// --- routing, before rebuild (decision 14.98) -----------------------------------

#[test]
fn a_command_runs_its_command_handler_and_a_fact_its_fact_handler() {
    let applied = Applied::default();
    let resp = bumps(applied.clone())
        .handle(&command_for(typed("test.Bump", "a")))
        .expect("handled");
    assert_eq!(events_of(&resp), ["a"]);
    assert_eq!(resp.rules_version, "1.4.2");
    let resp = bumps(applied)
        .record(&fact_for(typed("test.Seen", "f")))
        .expect("recorded");
    assert_eq!(recorded_of(&resp), ["f"]);
}

// Two verbs (decision 14.121): each routes through its own table only, so
// a fact sent to Handle and a command sent to Record are claimed by no
// handler of that verb (C-0705), each naming the type it was given.
#[test]
fn a_type_sent_to_the_other_verb_is_refused_naming_the_type() {
    let d = bumps(Applied::default());
    // A fact type sent to Handle, and a command type sent to Record.
    let err = d
        .handle(&command_for(typed("test.Seen", "x")))
        .expect_err("no command handler");
    assert_eq!(err.key, AngzarrReason::UnknownCommandType.as_str_name());
    assert_eq!(err.args.get("type_url"), Some(&type_url("test.Seen")));
    assert_bug(&err);
    let err = d
        .record(&fact_for(typed("test.Bump", "x")))
        .expect_err("no fact handler");
    assert_eq!(err.key, AngzarrReason::NoFactHandler.as_str_name());
    assert_eq!(err.args.get("type_url"), Some(&type_url("test.Bump")));
    assert_bug(&err);
}

// The router guards no envelope: no command, no page or no payload is a
// command of no type; no fact, no page or no payload a fact of no type.
#[test]
fn a_delivery_with_no_payload_is_an_input_of_no_type() {
    let d = bumps(Applied::default());
    for req in [
        cpb::HandleRequest::default(),
        request(pb::CommandPage::default()),
    ] {
        let err = d.handle(&req).expect_err("no type");
        assert_eq!(err.key, AngzarrReason::UnknownCommandType.as_str_name());
        assert_eq!(err.args.get("type_url"), Some(&String::new()));
    }
    for req in [
        cpb::RecordRequest::default(),
        record(pb::FactPage::default()),
    ] {
        let err = d.record(&req).expect_err("no type");
        assert_eq!(err.key, AngzarrReason::NoFactHandler.as_str_name());
        assert_eq!(err.args.get("type_url"), Some(&String::new()));
    }
}

// An unknown input is reported before any rebuild: a corrupt history is
// never folded for it.
#[test]
fn an_unknown_input_is_refused_before_the_history_is_folded() {
    let d = bumps(Applied::default());
    let mut req = command_for(typed("test.Unknown", "x"));
    req.history = Some(pb::EventBook {
        pages: vec![event_page(corrupt_cover_any())],
        next_sequence: Some(pb::Sequence::at(1)),
        ..Default::default()
    });
    let err = d.handle(&req).expect_err("unknown");
    assert_eq!(err.key, AngzarrReason::UnknownCommandType.as_str_name());
    let mut req = command_for(typed("test.Bump", "x"));
    req.history = Some(pb::EventBook {
        pages: vec![event_page(corrupt_cover_any())],
        next_sequence: Some(pb::Sequence::at(1)),
        ..Default::default()
    });
    let err = d.handle(&req).expect_err("the history does not fold");
    assert_eq!(err.key, AngzarrReason::FoldFailed.as_str_name());
}

// --- Emit: one decision, no step cap (decision 14.104) ----------------------------

/// An aggregate whose `test.Bump` emits `a`, then runs `steps` in order.
fn chained(
    applied: Applied,
    first: impl Fn() -> Emit<TestState> + Send + Sync + 'static,
) -> AggregateDispatch<TestState> {
    AggregateDispatch::new("chained", "chained", recording(applied))
        .on_command("test.Bump", move |_cmd, _state, _ctx| Ok(first()))
}

#[test]
fn every_steps_events_are_answered_in_order_as_one_list() {
    let applied = Applied::default();
    let d = chained(applied.clone(), || {
        Emit::of([cover_any("a")])
            .then(|_state, _ctx| {
                Ok(Emit::of([cover_any("b")]).then(|_state, _ctx| Ok(Emit::of([cover_any("c")]))))
            })
            .then(|_state, _ctx| Ok(Emit::of([cover_any("d")])))
    });
    let resp = d
        .handle(&over(command_for(typed("test.Bump", "")), &["h"]))
        .expect("decided");
    assert_eq!(events_of(&resp), ["a", "b", "c", "d"]);
    // Each step's events are folded at the sequences they will be given,
    // on from the history's head, before the next step runs.
    assert_eq!(
        *applied.lock().unwrap(),
        [
            ("h".to_string(), 0),
            ("a".to_string(), 1),
            ("b".to_string(), 2),
            ("c".to_string(), 3),
            ("d".to_string(), 4)
        ]
    );
    assert_eq!(accepted(&resp).state, None, "TestState has no codec");
}

#[test]
fn a_step_decides_on_the_state_with_every_earlier_event_folded_in() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let d = chained(Applied::default(), move || {
        let captured = captured.clone();
        Emit::of([cover_any("a")]).then(
            move |state: &TestState, ctx: &crate::context::CommandContext| {
                captured
                    .lock()
                    .unwrap()
                    .push((state.applied.clone(), ctx.next_sequence));
                Ok(Emit::none())
            },
        )
    });
    d.handle(&over(command_for(typed("test.Bump", "")), &["h"]))
        .expect("decided");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(vec!["h".to_string(), "a".to_string()], 1)],
        "the step sees the earlier events folded in, and the input's own context"
    );
}

// C-0966: a refusal in any step refuses the whole decision, an OK answer
// in the refused arm carrying that refusal and no events, even those an
// earlier step emitted (decision 14.124).
#[test]
fn a_refusal_in_any_step_refuses_the_whole_decision() {
    let refusing = chained(Applied::default(), || {
        Emit::of([cover_any("a")]).then(|_state, _ctx| Err(Refusal::new(cover_any("no")).into()))
    });
    let resp = refusing
        .handle(&command_for(typed("test.Bump", "")))
        .expect("a refusal is an answer");
    assert_eq!(refused(&resp), &cover_any("no"));
}

// Why: an event is encoded when its bytes are first read, which is after the
// call. A panic there is still the handler's crash, and never its caller's.
#[test]
fn an_event_that_cannot_be_encoded_is_a_panic_of_the_step_that_made_it() {
    fn unwritable() -> Any {
        payload::made(type_url("test.Bumped"), (), None, |()| panic!("unwritable"))
    }
    let mut dispatches = vec![chained(Applied::default(), || Emit::of([unwritable()]))];
    dispatches.push(chained(Applied::default(), || {
        Emit::of([cover_any("a")]).then(|_state, _ctx| Ok(Emit::of([unwritable()])))
    }));
    for dispatch in dispatches {
        let command = command_for(typed("test.Bump", ""));
        let crash = dispatch.handle(&command).expect_err("a crash");
        assert_eq!(crash.args["cause"], "ANGZARR_REASON_HANDLER_PANICKED");
    }
}

// C-0967: a bug in any step fails the whole decision: a status, no answer.
#[test]
fn a_bug_in_any_step_fails_the_whole_decision() {
    let failing = chained(Applied::default(), || {
        Emit::of([cover_any("a")]).then(|_state, _ctx| Err(HandlerError::Other("boom".to_string())))
    });
    assert_eq!(
        failing
            .handle(&command_for(typed("test.Bump", "")))
            .expect_err("a bug")
            .key,
        AngzarrReason::UnhandledHandlerError.as_str_name()
    );
    let panicking = chained(Applied::default(), || {
        Emit::of([cover_any("a")]).then(|_state, _ctx| panic!("step panicked"))
    });
    let err = panicking
        .handle(&command_for(typed("test.Bump", "")))
        .expect_err("a bug");
    assert_eq!(
        err.args.get("cause").map(String::as_str),
        Some("ANGZARR_REASON_HANDLER_PANICKED")
    );
}

#[test]
fn a_steps_event_that_does_not_fold_is_fold_failed_emitted_at_its_sequence() {
    let d = chained(Applied::default(), || {
        Emit::of([cover_any("a")]).then(|_state, _ctx| Ok(Emit::of([corrupt_cover_any()])))
    });
    let err = d
        .handle(&over(command_for(typed("test.Bump", "")), &["h", "i"]))
        .expect_err("does not fold");
    assert_eq!(err.key, AngzarrReason::FoldFailedEmitted.as_str_name());
    assert_eq!(err.args.get("sequence").map(String::as_str), Some("3"));
}

// There is no step cap: a long chain is answered whole.
#[test]
fn a_long_chain_has_no_step_cap() {
    let d = chained(Applied::default(), || {
        let mut emit = Emit::of([cover_any("first")]);
        for _ in 0..100 {
            emit = emit.then(|_state, _ctx| Ok(Emit::of([cover_any("step")])));
        }
        emit
    });
    let resp = d
        .handle(&command_for(typed("test.Bump", "")))
        .expect("decided");
    assert_eq!(accepted(&resp).events.len(), 101);
}

#[test]
fn an_emit_shows_its_own_events_and_whether_it_continues() {
    let plain: Emit<TestState> = Emit::of([cover_any("a")]);
    assert_eq!(plain.events(), [cover_any("a")]);
    assert_eq!(plain.continues(), Continues::Nowhere);
    let next = plain.then(|_s, _c| Ok(Emit::none()));
    assert_eq!(next.continues(), Continues::Somewhere);
    assert_eq!(next.events(), [cover_any("a")], "then adds no events");
    assert!(Emit::<TestState>::none().events().is_empty());
    let shown = format!("{next:?}");
    assert!(shown.contains("Somewhere"), "{shown}");
    assert!(shown.contains("Emit"), "{shown}");
}

// --- a fact's handling never refuses (decision 14.121) ------------------------------

fn fact_failing(fail: fn() -> Bug) -> AggregateDispatch<TestState> {
    AggregateDispatch::new("facts", "facts", fresh_rebuilder())
        .on_fact("test.Seen", move |_fact, _state, _ctx| Err(fail()))
}

fn command_refusing() -> AggregateDispatch<TestState> {
    AggregateDispatch::new("cmds", "cmds", fresh_rebuilder())
        .with_rules_version("3")
        .on_command("test.Bump", |_cmd, _state, _ctx| {
            Err(Refusal::new(cover_any("no")).into())
        })
}

fn seen() -> cpb::RecordRequest {
    fact_for(typed("test.Seen", ""))
}

#[test]
fn a_facts_unclassified_bug_is_the_unhandled_handler_error_with_no_cause() {
    let err = fact_failing(|| Bug::new("ledger exploded"))
        .record(&seen())
        .expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(err.code, Code::Internal);
    assert!(
        err.args.is_empty(),
        "no cause, and the text stays in the log: {err:?}"
    );
}

#[test]
fn a_facts_classified_bug_carries_its_cause_and_a_retryable_one_its_status() {
    let err = fact_failing(|| {
        Bug::coded(
            "LEDGER_OFFLINE",
            [("ledger".to_string(), "main".to_string())],
        )
    })
    .record(&seen())
    .expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(err.code, Code::Internal);
    assert_eq!(
        err.args.get("cause").map(String::as_str),
        Some("LEDGER_OFFLINE")
    );
    assert_eq!(
        err.args.get("cause.ledger").map(String::as_str),
        Some("main")
    );
    let err = fact_failing(|| {
        Bug::retryable(
            RetryableStatus::Unavailable,
            "LEDGER_OFFLINE",
            [("ledger".to_string(), "main".to_string())],
        )
    })
    .record(&seen())
    .expect_err("a retryable bug");
    assert_eq!(err.code, Code::Unavailable, "a bug's own status");
    assert_eq!(
        err.args.get("cause").map(String::as_str),
        Some("LEDGER_OFFLINE")
    );
}

#[test]
fn a_facts_undecodable_payload_keeps_its_router_key_through_from_error() {
    let err = fact_failing(|| {
        crate::decode_message::<pb::Cover>(
            crate::error::PayloadKind::Fact,
            &crate::test_support::corrupt_cover_any(),
        )
        .map(|_| ())
        .bug()
        .expect_err("undecodable")
    })
    .record(&seen())
    .expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::PayloadUndecodable.as_str_name());
    assert_eq!(err.code, Code::DataLoss);
}

// C-0964: a command's typed refusal is the business's OK answer, in the
// refused arm, packed as the handler returned it, with no events and the
// rules version (decision 14.124); it is never a status.
#[test]
fn a_commands_refusal_is_an_ok_answer_in_the_refused_arm() {
    let resp = command_refusing()
        .handle(&command_for(typed("test.Bump", "")))
        .expect("a refusal is an answer");
    assert_eq!(refused(&resp), &cover_any("no"));
    assert_eq!(resp.rules_version, "3");
}

// --- a fact's steps: one decision, bugs only --------------------------------------

fn fact_with_steps(build: fn() -> FactEmit<TestState>) -> AggregateDispatch<TestState> {
    AggregateDispatch::new("facts", "facts", recording(Applied::default()))
        .on_fact("test.Seen", move |_fact, _state, _ctx| Ok(build()))
}

#[test]
fn a_fact_with_steps_emits_every_steps_events_in_order_as_one_decision() {
    let resp =
        fact_with_steps(|| {
            FactEmit::<TestState>::of([cover_any("a")])
                .then(|state, _ctx| {
                    assert_eq!(state.applied, ["a"], "the step sees the events folded in");
                    Ok(FactEmit::of([cover_any("b")])
                        .then(|_s, _c| Ok(FactEmit::of([cover_any("d")]))))
                })
                .then(|_s, _c| Ok(FactEmit::of([cover_any("c")])))
        })
        .record(&seen())
        .expect("recorded");
    assert_eq!(recorded_of(&resp), ["a", "b", "d", "c"]);
}

#[test]
fn a_bug_in_a_fact_step_fails_the_whole_decision() {
    let err = fact_with_steps(|| {
        FactEmit::of([cover_any("a")]).then(|_s, _c| Err(Bug::new("step exploded")))
    })
    .record(&seen())
    .expect_err("the decision fails");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(err.code, Code::Internal);
    assert!(err.args.is_empty(), "no cause on the wire: {err:?}");
    let err = fact_with_steps(|| {
        FactEmit::of([cover_any("a")]).then(|_s, _c| {
            Err(Bug::retryable(
                RetryableStatus::Unavailable,
                "LEDGER_OFFLINE",
                [],
            ))
        })
    })
    .record(&seen())
    .expect_err("the decision fails");
    assert_eq!(err.code, Code::Unavailable);
}

#[test]
fn a_fact_emit_reports_its_events_and_whether_it_continues() {
    let plain = FactEmit::<TestState>::of([cover_any("a")]);
    assert_eq!(plain.continues(), Continues::Nowhere);
    let next = plain.then(|_s, _c| Ok(FactEmit::none()));
    assert_eq!(next.continues(), Continues::Somewhere);
    assert_eq!(next.events(), [cover_any("a")]);
    assert!(FactEmit::<TestState>::none().events().is_empty());
    let shown = format!("{next:?}");
    assert!(
        shown.contains("FactEmit") && shown.contains("Somewhere"),
        "{shown}"
    );
    let lowered: Emit<TestState> = next.into();
    assert_eq!(lowered.continues(), Continues::Somewhere);
}

#[test]
fn a_fact_steps_idempotence_is_checked_like_a_commands() {
    let ctx = crate::context::CommandContext::default();
    let once = |state: &Notes, _ctx: &crate::context::CommandContext| {
        if state.notes.iter().any(|n| n == "restock") {
            return Ok(FactEmit::none());
        }
        Ok(FactEmit::of([cover_any("restock")]))
    };
    assert_eq!(
        notes().check_fact_step_idempotent(&Notes::default(), &ctx, once),
        Ok(())
    );
    let always =
        |_s: &Notes, _c: &crate::context::CommandContext| Ok(FactEmit::of([cover_any("restock")]));
    assert_eq!(
        notes().check_fact_step_idempotent(&Notes::default(), &ctx, always),
        Err(NotIdempotent::EmittedAgain(vec![cover_any("restock")]))
    );
    let continuing = |_s: &Notes, _c: &crate::context::CommandContext| {
        Ok(FactEmit::none().then(|_s, _c| Ok(FactEmit::none())))
    };
    assert_eq!(
        notes().check_fact_step_idempotent(&Notes::default(), &ctx, continuing),
        Err(NotIdempotent::ContinuedAgain)
    );
    let failing = |_s: &Notes, _c: &crate::context::CommandContext| Err(Bug::new("boom"));
    assert!(matches!(
        notes().check_fact_step_idempotent(&Notes::default(), &ctx, failing),
        Err(NotIdempotent::Failed(err)) if err.key == AngzarrReason::UnhandledHandlerError.as_str_name()
    ));
}

// --- the context, and the state's cover --------------------------------------------

#[test]
fn a_handler_and_its_appliers_see_the_input_and_the_streams_cover() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let covers = Arc::new(Mutex::new(Vec::new()));
    let applier_covers = covers.clone();
    let rebuilder = fresh_rebuilder().apply_with_context(
        &cover_full_name(),
        move |_s: &mut TestState, _any, ctx| {
            applier_covers.lock().unwrap().push(ctx.cover.cloned());
            Ok(())
        },
    );
    let d = AggregateDispatch::new("ctx", "ctx", rebuilder).on_fact(
        "test.Seen",
        move |_fact, _state, ctx| {
            captured.lock().unwrap().push(ctx.arm.clone());
            Ok(FactEmit::of([cover_any("x")]))
        },
    );
    let mut req = fact_for(typed("test.Seen", ""));
    req.fact.as_mut().unwrap().cover = Some(stream("ctx", None, 3));
    d.record(&req).expect("recorded");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![InputArm::Fact {
            provenance: Some(pb::fact_page::Provenance::External(origin("ext-1")))
        }]
    );
    // With no history the emitted events fold under the input's cover.
    assert_eq!(*covers.lock().unwrap(), vec![Some(stream("ctx", None, 3))]);
    covers.lock().unwrap().clear();
    req.history = Some(pb::EventBook {
        cover: Some(stream("ctx", None, 4)),
        ..Default::default()
    });
    d.record(&req).expect("recorded");
    assert_eq!(
        *covers.lock().unwrap(),
        vec![Some(stream("ctx", None, 4))],
        "the history's cover first"
    );
}

#[test]
fn accessors_report_name_aggregate_and_types() {
    let d = bumps(Applied::default());
    assert_eq!(d.name(), "bumps");
    assert_eq!(d.aggregate(), "bumps");
    assert_eq!(d.command_types(), ["test.Bump"]);
    assert_eq!(d.fact_types(), ["test.Seen"]);
}

// Record answers accepted only (decision 14.121): the events and the state
// after them, with the rules version; a refused fact cannot be expressed.
#[test]
fn record_answers_accepted_with_the_state_and_rules_version() {
    let d = AggregateDispatch::new(
        "ledger",
        "ledger",
        crate::rebuild::Rebuilder::<LedgerState>::of_message().apply(
            &cover_full_name(),
            |s: &mut LedgerState, _any| {
                s.balance += 1;
                Ok(())
            },
        ),
    )
    .with_rules_version("9")
    .on_fact("test.Seen", |_fact, _state, _ctx| {
        Ok(FactEmit::of([cover_any("x")]))
    });
    let resp = d.record(&seen()).expect("recorded");
    assert_eq!(resp.rules_version, "9");
    let accepted = resp.accepted.expect("accepted");
    assert_eq!(keys(&accepted.events), ["x"]);
    assert_eq!(
        accepted.state,
        Some(any_of(&LedgerState { balance: 1 })),
        "the state with the fact's events folded in"
    );
}

#[test]
fn an_undeclared_rules_version_reports_empty() {
    let resp = AggregateDispatch::new("t", "t", fresh_rebuilder())
        .on_command("test.Bump", |_, _, _| Ok(Emit::none()))
        .handle(&command_for(typed("test.Bump", "")))
        .expect("handled");
    assert_eq!(resp.rules_version, "");
    assert!(accepted(&resp).events.is_empty());
}

// --- the step-idempotence test helper (decision 14.104) ---------------------------

/// A state the helper can copy, folding Cover events by aggregate.
#[derive(Debug, Clone, Default, PartialEq)]
struct Notes {
    notes: Vec<String>,
}

fn notes() -> AggregateDispatch<Notes> {
    let rebuilder = crate::rebuild::Rebuilder::new(Notes::default).apply(
        &cover_full_name(),
        |s: &mut Notes, any| {
            s.notes
                .push(pb::Cover::decode(any.value.clone())?.aggregate);
            Ok(())
        },
    );
    AggregateDispatch::new("notes", "notes", rebuilder)
}

#[test]
fn a_step_that_emits_nothing_on_its_own_result_is_idempotent() {
    let ctx = crate::context::CommandContext::default();
    let once = |state: &Notes, _ctx: &crate::context::CommandContext| {
        if state.notes.iter().any(|n| n == "restock") {
            return Ok(Emit::none());
        }
        Ok(Emit::of([cover_any("restock")]))
    };
    assert_eq!(
        notes().check_step_idempotent(&Notes::default(), &ctx, once),
        Ok(())
    );
}

#[test]
fn a_step_that_emits_again_names_the_events_the_second_run_emitted() {
    let ctx = crate::context::CommandContext::default();
    let always = |_state: &Notes, _ctx: &crate::context::CommandContext| {
        Ok(Emit::of([cover_any("restock")]))
    };
    assert_eq!(
        notes().check_step_idempotent(&Notes::default(), &ctx, always),
        Err(NotIdempotent::EmittedAgain(vec![cover_any("restock")]))
    );
}

#[test]
fn a_step_that_continues_again_is_not_idempotent() {
    let ctx = crate::context::CommandContext::default();
    let continuing = |_state: &Notes, _ctx: &crate::context::CommandContext| {
        Ok(Emit::none().then(|_s, _c| Ok(Emit::none())))
    };
    assert_eq!(
        notes().check_step_idempotent(&Notes::default(), &ctx, continuing),
        Err(NotIdempotent::ContinuedAgain)
    );
}

#[test]
fn a_failing_step_or_fold_fails_the_check() {
    let ctx = crate::context::CommandContext::default();
    let failing = |_state: &Notes, _ctx: &crate::context::CommandContext| {
        Err(HandlerError::Other("boom".to_string()))
    };
    assert!(matches!(
        notes().check_step_idempotent(&Notes::default(), &ctx, failing),
        Err(NotIdempotent::Failed(err)) if err.key == AngzarrReason::UnhandledHandlerError.as_str_name()
    ));
    let unfoldable =
        |_state: &Notes, _ctx: &crate::context::CommandContext| Ok(Emit::of([corrupt_cover_any()]));
    assert!(matches!(
        notes().check_step_idempotent(&Notes::default(), &ctx, unfoldable),
        Err(NotIdempotent::Failed(err)) if err.key == AngzarrReason::FoldFailedEmitted.as_str_name()
    ));
    // The second run fails: the state its first run produced breaks it.
    let second_fails = |state: &Notes, _ctx: &crate::context::CommandContext| {
        if state.notes.is_empty() {
            return Ok(Emit::of([cover_any("x")]));
        }
        Err(HandlerError::Other("second".to_string()))
    };
    assert!(matches!(
        notes().check_step_idempotent(&Notes::default(), &ctx, second_fails),
        Err(NotIdempotent::Failed(_))
    ));
}

// The helper folds the first run's events at the context's next sequence,
// as the decision would.
#[test]
fn the_helper_folds_the_first_runs_events_at_the_contexts_head() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let rebuilder = crate::rebuild::Rebuilder::new(Notes::default).apply_with_context(
        &cover_full_name(),
        move |s: &mut Notes, any, ctx| {
            captured.lock().unwrap().push(ctx.sequence.sequence);
            s.notes
                .push(pb::Cover::decode(any.value.clone())?.aggregate);
            Ok(())
        },
    );
    let ctx = crate::context::CommandContext {
        next_sequence: 7,
        ..Default::default()
    };
    let once = |state: &Notes, _ctx: &crate::context::CommandContext| match state.notes.is_empty() {
        true => Ok(Emit::of([cover_any("a"), cover_any("b")])),
        false => Ok(Emit::none()),
    };
    AggregateDispatch::new("n", "n", rebuilder)
        .check_step_idempotent(&Notes::default(), &ctx, once)
        .expect("idempotent");
    assert_eq!(*seen.lock().unwrap(), vec![7, 8]);
}

/// Why (C-1334): an aggregate ends its stream with the last event of its answer.
/// The end is not its state's to fold: handed on, an aggregate would have to know
/// an event that it never declared. It is answered in its place, and it counts.
#[test]
fn an_end_among_the_answered_events_is_not_folded() {
    let ended = || Any::from_msg(&pb::StreamEnded {}).expect("packed");
    let pages = Arc::new(Mutex::new(Vec::new()));
    let folded = Arc::clone(&pages);
    let batched = fresh_rebuilder().with_fold(move |_: &mut TestState, pages, _| {
        let events = pages
            .iter()
            .filter(|page| crate::stream_event(page).is_some());
        folded
            .lock()
            .unwrap()
            .extend(events.map(|page| page.plain_sequence()));
        Ok(())
    });
    let applied = Applied::default();
    for rebuilder in [recording(applied.clone()), batched] {
        let resp = AggregateDispatch::new("bumps", "bumps", rebuilder)
            .on_command("test.Bump", move |_, _state: &TestState, _| {
                let end = Emit::of([ended()]).then(|_, _| Ok(Emit::of([cover_any("c")])));
                Ok(Emit::of([cover_any("a")]).then(move |_, _| Ok(end)))
            })
            .handle(&command_for(typed("test.Bump", "a")))
            .expect("handled");
        let types: Vec<_> = accepted(&resp)
            .events
            .iter()
            .map(|one| &one.type_url)
            .collect();
        assert_eq!(types.len(), 3);
        assert_eq!(types[1], &ended().type_url);
    }
    let applied: Vec<_> = applied.lock().unwrap().iter().map(|one| one.1).collect();
    assert_eq!(
        (applied, &*pages.lock().unwrap()),
        (vec![0, 2], &vec![0, 2])
    );
}
