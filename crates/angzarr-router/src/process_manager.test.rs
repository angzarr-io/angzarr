//! ProcessManagerDispatch (decision 14.168): Record of a wrapped
//! RecordTrigger rebuilds the instance's state from its own stream and runs
//! each declared page of the trigger on the state with the earlier pages'
//! events folded in; Record of a RecordRefusal runs the one refusal callback
//! the same way. Both answer accepted: the PM's events, its state with them
//! folded in, and its outputs, each event and output naming its cause.

use std::sync::{Arc, Mutex};

use angzarr_proto::Any;
use prost::Message;

use crate::cpb;
use crate::error::{AngzarrReason, HandlerError, Refusal};
use crate::pb;
use crate::policy;
use crate::process_manager::{ProcessManagerDispatch, Reaction, Refused};
use crate::rebuild::Rebuilder;
use crate::test_support::*;

fn aggregate_of(any: &Any) -> String {
    pb::Cover::decode(any.value.clone())
        .expect("a cover")
        .aggregate
}

/// The instance's state: every event folded so far, its codec answering
/// them joined, so the answer's state shows what was folded.
fn folding() -> Rebuilder<TestState> {
    cover_applier(fresh_rebuilder()).with_state_codec(
        |_start: &Any| Ok(TestState::default()),
        |state: &TestState| cover_any(&state.applied.join(",")),
    )
}

/// What a handler saw: the state folded so far, written into the event it
/// answers and the command it sends.
fn seen(event: &str, state: &TestState) -> Reaction {
    let label = format!("{event}/{}", state.applied.join("+"));
    Reaction {
        events: vec![cover_any(&label)],
        outputs: vec![policy::command(Some(uuid_of(1)), cover_any(&label))],
    }
}

/// A buy-in process manager reacting to every Cover event, and to every
/// refusal, with what it saw.
fn buyin() -> ProcessManagerDispatch<TestState> {
    ProcessManagerDispatch::new("buyin", "buyin", folding())
        .with_rules_version("7")
        .on_event(&cover_full_name(), |event, state, _ctx| {
            Ok(seen(&aggregate_of(event), state))
        })
        .on_refused(|command, _refusal, state, _ctx| Ok(seen(&aggregate_of(command), state)))
}

/// The instance's own stream: one event, "h", at 0.
fn history() -> pb::EventBook {
    pb::EventBook {
        cover: Some(stream("buyin", None, 7)),
        pages: vec![sequenced_event_page(0, cover_any("h"))],
        next_sequence: Some(pb::Sequence::at(1)),
        ..Default::default()
    }
}

/// A source book: "a" at 3, an undeclared event at 4, "b" at 5.
fn source() -> pb::EventBook {
    pb::EventBook {
        cover: Some(stream("table", None, 2)),
        pages: vec![
            sequenced_event_page(3, cover_any("a")),
            sequenced_event_page(4, any_of(&BuyInStarted { amount: 1 })),
            sequenced_event_page(5, cover_any("b")),
        ],
        ..Default::default()
    }
}

/// `fact` as its coordinator hands it: the one page of a ReferenceBook.
fn wrapped(
    fact: Any,
    history: Option<pb::EventBook>,
    recorded_at: Option<prost_types::Timestamp>,
) -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            cover: Some(stream("buyin", None, 7)),
            page: Some(pb::FactPage {
                payload: Some(fact),
                ..Default::default()
            }),
        }),
        history,
        recorded_at,
    }
}

/// `book` wrapped as the RecordTrigger its coordinator records.
fn trigger(
    book: Option<pb::EventBook>,
    history: Option<pb::EventBook>,
    recorded_at: Option<prost_types::Timestamp>,
) -> cpb::RecordRequest {
    wrapped(
        any_of(&cpb::RecordTrigger { trigger: book }),
        history,
        recorded_at,
    )
}

/// Its accepted answer: `events`, each with its cause's sequence, `state` and `outputs`, at rules version 7.
fn accepted(events: &[(&str, u64)], state: &str, outputs: Vec<cpb::Output>) -> cpb::RecordResponse {
    cpb::RecordResponse {
        accepted: Some(cpb::Accepted {
            events: events.iter().map(|(label, _)| cover_any(label)).collect(),
            state: Some(cover_any(state)),
            outputs,
            causes: (events.iter())
                .map(|(_, cause)| pb::Sequence::at(*cause))
                .collect(),
        }),
        rules_version: "7".to_string(),
    }
}

fn caused(label: &str, sequence: u64) -> cpb::Output {
    cpb::Output {
        cause: Some(pb::Sequence::at(sequence)),
        ..policy::command(Some(uuid_of(1)), cover_any(label))
    }
}

// Each declared page runs on the state rebuilt from the instance's
// stream with every earlier page's events folded in, so a later event sees
// what an earlier one decided; the answer is every page's events, the
// state with all of them folded in, and the outputs, each event (decision
// 14.174) and output naming its page.
// An undeclared page answers nothing.
#[test]
fn a_trigger_runs_each_page_on_the_state_with_earlier_events_folded_in() {
    let answer = buyin()
        .record(&trigger(Some(source()), Some(history()), None))
        .expect("recorded");
    assert_eq!(
        answer,
        accepted(
            &[("a/h", 3), ("b/h+a/h", 5)],
            "h,a/h,b/h+a/h",
            vec![caused("a/h", 3), caused("b/h+a/h", 5)],
        )
    );
}

// The PM's events are folded as they will be persisted on its own stream:
// at the sequences after its head, carrying the trigger's correlation (the
// instance's root), the acceptance instant and the rules version, so a
// context applier sees what a later rebuild will.
#[test]
fn a_trigger_folds_its_events_as_they_will_be_persisted() {
    let seen_at = Arc::new(Mutex::new(Vec::new()));
    let captured = seen_at.clone();
    let rebuilder =
        fresh_rebuilder().apply_with_context(&cover_full_name(), move |_s, _any, ctx| {
            let meta = ctx.meta.cloned().unwrap_or_default();
            captured.lock().unwrap().push((
                ctx.cover.cloned(),
                ctx.sequence.sequence,
                meta.correlation_id,
                meta.recorded_at,
                meta.rules_version,
            ));
            Ok(())
        });
    let pm = ProcessManagerDispatch::new("buyin", "buyin", rebuilder)
        .with_rules_version("7")
        .on_event(&cover_full_name(), |_event, _state, _ctx| {
            Ok(Reaction {
                events: vec![cover_any("x"), cover_any("y")],
                outputs: vec![],
            })
        });
    let mut handed = sequenced_event_page(3, cover_any("a"));
    handed.meta = Some(pb::EventMeta {
        correlation_id: Some(uuid_of(9)),
        ..Default::default()
    });
    let at = Some(prost_types::Timestamp {
        seconds: 5,
        nanos: 0,
    });
    let book = pb::EventBook {
        pages: vec![handed],
        ..Default::default()
    };
    pm.record(&trigger(Some(book), Some(history()), at))
        .expect("recorded");
    let own = Some(stream("buyin", None, 7));
    let persisted = |n| (own.clone(), n, Some(uuid_of(9)), at, "7".to_string());
    let seen_at = seen_at.lock().unwrap();
    assert_eq!(
        seen_at[1..],
        [persisted(1), persisted(2)],
        "after the history at 0"
    );
}

/// The causation a coordinator stamps on a process manager's event caused
/// by the page at `sequence` of `source`, whose own depth was `depth`:
/// produced, naming that page, the process manager and depth + 1
/// (decision 14.136).
fn stamped(source: pb::Cover, sequence: u64, depth: u32) -> Option<pb::event_meta::Causation> {
    Some(pb::event_meta::Causation::Event(pb::EventCause {
        produced: Some(pb::Produced {
            causation: Some(pb::EventRef {
                stream: Some(source),
                sequence: Some(pb::Sequence::at(sequence)),
            }),
            component: "buyin".to_string(),
            depth: depth + 1,
        }),
    }))
}

// A PM's events are folded with the causation their coordinator stamps on
// them (review r5 F4): a trigger's caused by the handed page, a refusal's
// by the refused command's trigger. Guards an applier reading
// `ctx.meta.causation` folding none while deciding and the stamped one on
// replay, so the state it decided on is not the state a rebuild gives.
#[test]
fn its_events_are_folded_caused_as_their_coordinator_stamps_them() {
    let causes = Arc::new(Mutex::new(Vec::new()));
    let captured = causes.clone();
    let rebuilder =
        fresh_rebuilder().apply_with_context(&cover_full_name(), move |_s, any, ctx| {
            let cause = ctx.meta.and_then(|meta| meta.causation.clone());
            captured.lock().unwrap().push((aggregate_of(any), cause));
            Ok(())
        });
    let answer = |event: &str| Reaction {
        events: vec![cover_any(event)],
        outputs: vec![],
    };
    let pm = ProcessManagerDispatch::new("buyin", "buyin", rebuilder)
        .with_rules_version("7")
        .on_event(&cover_full_name(), move |_event, _state, _ctx| {
            Ok(answer("x"))
        })
        .on_refused(move |_command, _refusal, _state, _ctx| Ok(answer("y")));
    let mut handed = sequenced_event_page(3, cover_any("a"));
    let produced = pb::Produced {
        depth: 2,
        ..Default::default()
    };
    handed.meta = Some(pb::EventMeta {
        causation: Some(pb::event_meta::Causation::Command(pb::CommandCause {
            command_id: Some(uuid_of(4)),
            provenance: Some(pb::command_cause::Provenance::Produced(produced)),
        })),
        correlation_id: Some(uuid_of(9)),
        ..Default::default()
    });
    let table = stream("table", None, 2);
    let book = pb::EventBook {
        cover: Some(table.clone()),
        pages: vec![handed],
        ..Default::default()
    };
    pm.record(&trigger(Some(book), Some(history()), None))
        .expect("recorded");
    pm.record(&refused(5)).expect("translated");
    let causes = causes.lock().unwrap().clone();
    let decided: Vec<_> = causes
        .into_iter()
        .filter(|(event, _)| event != "h")
        .collect();
    assert_eq!(
        decided,
        [
            ("x".to_string(), stamped(table.clone(), 3, 2)),
            ("y".to_string(), stamped(table, 5, 0)),
        ]
    );
}

#[test]
fn a_trigger_with_no_book_answers_the_rebuilt_state_alone() {
    let answer = buyin()
        .record(&trigger(None, Some(history()), None))
        .expect("recorded");
    assert_eq!(answer, accepted(&[], "h", vec![]));
}

// Decision 14.168: a process manager records only the two facts its
// coordinator wraps. Any other fact is no handler of its, as an
// aggregate's unregistered fact is, so a fact sent to it by mistake is
// never run as a trigger.
#[test]
fn a_fact_it_does_not_wrap_is_no_fact_handler() {
    let err = buyin()
        .record(&wrapped(cover_any("x"), Some(history()), None))
        .expect_err("not a wrapped fact");
    assert_eq!(err.key, AngzarrReason::NoFactHandler.as_str_name());
    assert_eq!(err.args.get("type_url"), Some(&cover_any("x").type_url));
}

// A wrapped fact whose bytes do not decode as the fact it names is the
// bad parsing every decode is (decision 14.160), never a trigger of
// nothing.
#[test]
fn a_wrapped_fact_that_does_not_decode_is_undecodable() {
    let garbled = Any {
        type_url: crate::type_url(&<cpb::RecordTrigger as prost::Name>::full_name()),
        value: vec![0xff, 0xff].into(),
    };
    let err = buyin()
        .record(&wrapped(garbled, Some(history()), None))
        .expect_err("undecodable");
    assert_eq!(err.key, AngzarrReason::PayloadUndecodable.as_str_name());
}

/// A refusal of the command produced by the event at `cause` of `source()`.
fn refused(cause: u64) -> cpb::RecordRequest {
    let refused = cpb::RecordRefusal {
        refused: Some(crate::pb::RefusedCommand {
            trigger: Some(source()),
            command: Some(pb::CommandBook {
                cover: Some(stream("wallet", None, 1)),
                page: Some(pb::CommandPage {
                    payload: Some(cover_any("hold")),
                    provenance: Some(pb::command_page::Provenance::Produced(pb::Produced {
                        causation: Some(pb::EventRef {
                            stream: Some(stream("table", None, 2)),
                            sequence: Some(pb::Sequence::at(cause)),
                        }),
                        component: "buyin".to_string(),
                        depth: 1,
                    })),
                    ..Default::default()
                }),
            }),
            refusal: Some(any_of(&InsufficientFunds {
                available: 1,
                requested: 2,
            })),
            // The process manager instance's own stream (decision 14.151).
            instance: Some(stream("buyin", None, 3)),
            moved: None,
        }),
    };
    wrapped(any_of(&refused), Some(history()), None)
}

// The owner's ruling Q3, 2026-12-09: a refusal answers as a trigger
// does, on the instance's rebuilt state, its outputs naming the trigger
// event the refused command's provenance names.
#[test]
fn a_refusal_answers_as_a_trigger_does_caused_by_the_trigger_event() {
    let answer = buyin().record(&refused(5)).expect("translated");
    assert_eq!(
        answer,
        accepted(&[("hold/h", 5)], "h,hold/h", vec![caused("hold/h", 5)])
    );
}

// The callback is handed the refused command's payload, the destination's
// refusal as answered, and the trigger the provenance names.
#[test]
fn translate_hands_the_callback_the_command_refusal_and_trigger() {
    let handed = Arc::new(Mutex::new(Vec::new()));
    let captured = handed.clone();
    let pm = ProcessManagerDispatch::new("buyin", "buyin", folding()).on_refused(
        move |command, came_back, _state, ctx| {
            captured.lock().unwrap().push((
                command.clone(),
                came_back.clone(),
                ctx.trigger.sequence.sequence,
            ));
            Ok(Reaction::default())
        },
    );
    pm.record(&refused(3)).expect("translated");
    assert_eq!(
        *handed.lock().unwrap(),
        vec![(
            cover_any("hold"),
            Refused::ByBusiness(any_of(&InsufficientFunds {
                available: 1,
                requested: 2
            })),
            3
        )]
    );
}

// Decision 14.196: a command whose stated sequence no longer holds comes
// back to the one callback as that, with both sequences, never as an
// empty refusal the business code would misread.
#[test]
fn the_callback_is_told_a_target_moved_with_both_sequences() {
    let handed = Arc::new(Mutex::new(Vec::new()));
    let captured = handed.clone();
    let pm = ProcessManagerDispatch::new("buyin", "buyin", folding()).on_refused(
        move |_command, came_back, _state, _ctx| {
            captured.lock().unwrap().push(came_back.clone());
            Ok(Reaction::default())
        },
    );
    let fact = cpb::RecordRefusal {
        refused: Some(pb::RefusedCommand {
            moved: Some(pb::TargetMoved {
                expected: Some(pb::Sequence::at(4)),
                actual: Some(pb::Sequence::at(6)),
            }),
            ..pb::RefusedCommand::default()
        }),
    };
    pm.record(&wrapped(any_of(&fact), Some(history()), None))
        .expect("answered");
    let (expected, actual) = (pb::Sequence::at(4), pb::Sequence::at(6));
    assert_eq!(
        *handed.lock().unwrap(),
        [Refused::Moved { expected, actual }]
    );
}

// C-0670: a process manager written by hand with no callback answers
// NO_REFUSAL_HANDLER naming the refused command's type.
#[test]
fn with_no_callback_translate_is_no_refusal_handler() {
    let err = ProcessManagerDispatch::new("buyin", "buyin", folding())
        .record(&refused(3))
        .expect_err("no callback");
    assert_eq!(err.key, AngzarrReason::NoRefusalHandler.as_str_name());
    assert_eq!(
        err.args.get("command_type"),
        Some(&cover_any("hold").type_url)
    );
    assert_bug(&err);
}

// A process manager cannot refuse: a failing handler or callback, or a
// refusal from one, is a bug (C-0875), and nothing is answered.
#[test]
fn a_handler_error_or_refusal_is_a_bug() {
    let failing = ProcessManagerDispatch::new("buyin", "buyin", folding())
        .on_event(&cover_full_name(), |_e, _s, _c| {
            Err(HandlerError::Other("boom".to_string()))
        })
        .on_refused(|_c, _r, _s, _x| {
            Err(Refusal::of(&InsufficientFunds {
                available: 0,
                requested: 0,
            })
            .into())
        });
    let err = failing
        .record(&trigger(Some(source()), None, None))
        .expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    let err = failing.record(&refused(3)).expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    assert_eq!(
        err.args.get("cause").map(String::as_str),
        Some("test.wallet.InsufficientFunds")
    );
}

#[test]
fn accessors_report_name_aggregate_and_types() {
    let pm = buyin();
    assert_eq!(pm.name(), "buyin");
    assert_eq!(pm.aggregate(), "buyin");
    assert_eq!(pm.event_types(), vec![cover_full_name()]);
}
