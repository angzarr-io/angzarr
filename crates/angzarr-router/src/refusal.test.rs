//! PolicyDispatch's HandleRefusal: the one refusal path through the policy's
//! ONE refusal callback (decision 14.89), handed the refused command as it
//! was sent, the destination's typed refusal, packed, and the full context
//! (decision 14.126), and answering in React's shape (decision 14.140):
//! outputs, commands or facts, to any aggregate its sends lists, each
//! caused by the trigger event, or a bug; a policy written by hand with no
//! callback answers ANGZARR_REASON_NO_REFUSAL_HANDLER.

use std::sync::{Arc, Mutex};

use angzarr_proto::Any;
use prost::Message;

use crate::cpb;
use crate::error::{AngzarrReason, CodedError, HandlerError};
use crate::pb;
use crate::policy::{PolicyDispatch, Refused};
use crate::router::RouterBuilder;
use crate::test_support::*;

fn insufficient() -> Any {
    any_of(&InsufficientFunds {
        available: 100,
        requested: 150,
    })
}

fn hold_funds() -> Any {
    any_of(&HoldFunds { amount: 150 })
}

/// The HoldFunds as the policy's coordinator sent it: produced by the
/// buy-in's event at `cause` (part `sub`).
fn sent(cause: u64, sub: u32) -> pb::CommandBook {
    pb::CommandBook {
        cover: Some(stream("wallet", Some("what-if"), 2)),
        page: Some(pb::CommandPage {
            payload: Some(hold_funds()),
            provenance: Some(pb::command_page::Provenance::Produced(pb::Produced {
                causation: Some(pb::EventRef {
                    stream: Some(stream("buyin", Some("what-if"), 7)),
                    sequence: Some(pb::Sequence {
                        sequence: cause,
                        sub,
                        sub_count: None,
                    }),
                }),
                component: "buyin-wallet".to_string(),
                depth: 1,
            })),
            command_id: Some(uuid_of(9)),
            correlation_id: Some(uuid_of(7)),
            expected_sequence: None,
        }),
    }
}

/// A buy-in page at `sequence` whose correlation's bytes are `correlation`.
fn buyin_page(sequence: u64, correlation: u8) -> pb::EventPage {
    let mut page = sequenced_event_page(sequence, any_of(&BuyInStarted { amount: 150 }));
    page.meta = Some(pb::EventMeta {
        correlation_id: Some(uuid_of(correlation)),
        ..Default::default()
    });
    page
}

/// A trigger book of two buy-in events, at 2 and 3, the one at 3 the
/// HoldFunds' cause.
fn trigger_book() -> pb::EventBook {
    pb::EventBook {
        cover: Some(stream("buyin", Some("what-if"), 7)),
        pages: vec![buyin_page(2, 6), buyin_page(3, 7)],
        ..Default::default()
    }
}

fn request() -> crate::pb::RefusedCommand {
    crate::pb::RefusedCommand {
        trigger: Some(trigger_book()),
        command: Some(sent(3, 0)),
        answer: Some(crate::pb::refused_command::Answer::Refusal(insufficient())),
    }
}

/// What the callback was handed: the command, the refusal, the trigger's
/// cover, sequence and correlation, and the command as sent.
type Seen = Arc<
    Mutex<
        Vec<(
            Any,
            Refused,
            Option<pb::Cover>,
            u64,
            Option<pb::Uuid>,
            pb::CommandBook,
        )>,
    >,
>;

/// The buy-in's policy to the wallet, its one callback answering an
/// InsufficientFunds with two outputs, the buy-in fact FundsUnavailable for
/// the trigger's root and a ReleaseFunds command for wallet 4, and every
/// other refusal a Bug.
fn buyin_wallet(seen: Seen) -> PolicyDispatch {
    PolicyDispatch::new("buyin-wallet").on_refused(move |command, refused, ctx| {
        seen.lock().unwrap().push((
            command.clone(),
            refused.clone(),
            ctx.trigger.cover.cloned(),
            ctx.trigger.sequence.sequence,
            ctx.trigger.meta.and_then(|m| m.correlation_id.clone()),
            ctx.command.clone(),
        ));
        let Refused::ByBusiness(refusal) = refused else {
            return Err(CodedError::bug("UNHANDLED_MOVED", []).into());
        };
        if crate::type_name_from_url(&refusal.type_url) != fq::<InsufficientFunds>() {
            return Err(CodedError::bug("UNHANDLED_REFUSAL", []).into());
        }
        let funds = InsufficientFunds::decode(refusal.value.clone()).expect("decodes");
        let root = ctx.trigger.cover.and_then(|cover| cover.root.clone());
        Ok(vec![
            crate::policy::fact(
                root,
                any_of(&FundsUnavailable {
                    available: funds.available,
                }),
            ),
            crate::policy::command(
                Some(uuid_of(4)),
                any_of(&ReleaseFunds {
                    amount: funds.requested,
                }),
            ),
        ])
    })
}

// The callback's answer is React's shape (decision 14.140): every output it
// answers, in order, commands and facts alike, each naming the trigger
// event as its cause; the router addresses none of them.
#[test]
fn handle_refusal_answers_the_callbacks_outputs_caused_by_the_trigger() {
    let answer = buyin_wallet(Seen::default())
        .handle_refusal(&request())
        .expect("translated");
    assert_eq!(
        answer,
        cpb::HandleRefusalResponse {
            state: None,
            outputs: vec![
                cpb::Output {
                    cover: Some(pb::Cover {
                        root: Some(uuid_of(7)),
                        ..Default::default()
                    }),
                    body: Some(cpb::output::Body::Fact(any_of(&FundsUnavailable {
                        available: 100
                    }))),
                    cause: Some(pb::Sequence::at(3)),
                    expected_sequence: None,
                },
                cpb::Output {
                    cover: Some(pb::Cover {
                        root: Some(uuid_of(4)),
                        ..Default::default()
                    }),
                    body: Some(cpb::output::Body::Command(any_of(&ReleaseFunds {
                        amount: 150
                    }))),
                    cause: Some(pb::Sequence::at(3)),
                    expected_sequence: None,
                },
            ],
        }
    );
}

// The callback is handed the full context, read-only: the refused command's
// payload, the typed refusal, the trigger event its provenance names (here
// the book's second page, at 3) and the command as it was sent.
#[test]
fn the_callback_reads_the_command_refusal_trigger_and_command() {
    let seen = Seen::default();
    buyin_wallet(seen.clone())
        .handle_refusal(&request())
        .expect("translated");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    let (command, refusal, cover, sequence, correlation, sent_book) = &seen[0];
    assert_eq!(command, &hold_funds());
    assert_eq!(refusal, &Refused::ByBusiness(insufficient()));
    assert_eq!(cover, &Some(stream("buyin", Some("what-if"), 7)));
    assert_eq!(*sequence, 3, "the page the provenance names, not the first");
    assert_eq!(correlation, &Some(uuid_of(7)));
    assert_eq!(sent_book, &sent(3, 0));
}

// The trigger is the page the command's produced provenance names, its part
// included; with none named or none matching, the book's first page.
#[test]
fn the_trigger_is_the_page_the_provenance_names_else_the_first() {
    let mut book = trigger_book();
    book.pages[1].sequence = Some(pb::Sequence {
        sequence: 2,
        sub: 1,
        sub_count: None,
    });
    let page = crate::context::trigger_page(&book, &sent(2, 1)).expect("a page");
    assert_eq!(page.meta.as_ref().unwrap().correlation_id, Some(uuid_of(7)));
    let unnamed = pb::CommandBook::default();
    assert_eq!(
        crate::context::trigger_page(&trigger_book(), &unnamed),
        trigger_book().pages.first()
    );
    assert_eq!(
        crate::context::trigger_page(&trigger_book(), &sent(9, 0)),
        trigger_book().pages.first(),
        "a cause the book does not hold"
    );
    assert_eq!(
        crate::context::trigger_page(&pb::EventBook::default(), &sent(3, 0)),
        None
    );
}

// A refusal the callback does not handle is a Bug (decision 14.89), never a
// fact (C-0854); a failing callback likewise.
#[test]
fn an_unhandled_refusal_or_a_failing_callback_is_a_bug() {
    let mut req = request();
    let unlisted = any_of(&ReleaseFunds { amount: 1 });
    req.answer = Some(crate::pb::refused_command::Answer::Refusal(unlisted));
    let err = buyin_wallet(Seen::default())
        .handle_refusal(&req)
        .expect_err("a bug");
    assert_eq!(err.key, AngzarrReason::UnhandledHandlerError.as_str_name());
    let failing = PolicyDispatch::new("p")
        .on_refused(|_command, _refusal, _ctx| Err(HandlerError::Other("boom".to_string())));
    assert_eq!(
        failing.handle_refusal(&request()).expect_err("a bug").key,
        AngzarrReason::UnhandledHandlerError.as_str_name()
    );
}

// A policy written by hand with no callback: NO_REFUSAL_HANDLER, naming the
// refused command's type URL (C-0670).
#[test]
fn with_no_callback_translate_is_no_refusal_handler() {
    let err = PolicyDispatch::new("p")
        .handle_refusal(&request())
        .expect_err("no callback");
    assert_eq!(err.key, AngzarrReason::NoRefusalHandler.as_str_name());
    assert_eq!(err.args.get("command_type"), Some(&hold_funds().type_url));
    assert_eq!(err.code, crate::error::Code::Internal);
    let err = PolicyDispatch::new("p")
        .handle_refusal(&crate::pb::RefusedCommand::default())
        .expect_err("no callback");
    assert_eq!(err.args.get("command_type"), Some(&String::new()));
}

// The router guards no envelope: an empty request is handed to the
// callback as empty parts.
#[test]
fn an_empty_request_reaches_the_callback_as_empty_parts() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    let policy = PolicyDispatch::new("p").on_refused(move |command, refusal, ctx| {
        captured.lock().unwrap().push((
            command.clone(),
            refusal.clone(),
            ctx.trigger.cover.cloned(),
            ctx.trigger.sequence,
            ctx.trigger.meta.cloned(),
        ));
        Ok(vec![crate::policy::fact(None, Any::default())])
    });
    assert_eq!(
        policy.handle_refusal(&crate::pb::RefusedCommand::default()),
        Ok(cpb::HandleRefusalResponse {
            state: None,
            outputs: crate::policy::caused_by(
                vec![crate::policy::fact(None, Any::default())],
                Default::default()
            ),
        }),
        "an empty fact is answered like any other (policies.md \u{a7}6)"
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(
            Any::default(),
            Refused::ByBusiness(Any::default()),
            None,
            pb::Sequence::default(),
            None
        )]
    );
}

// A later on_refused replaces the earlier: there is one callback.
#[test]
fn there_is_one_callback_per_policy() {
    let policy = PolicyDispatch::new("p")
        .on_refused(|_c, _r, _x| {
            Ok(vec![crate::policy::fact(
                None,
                any_of(&BuyInFailed { requested: 1 }),
            )])
        })
        .on_refused(|_c, _r, _x| {
            Ok(vec![crate::policy::fact(
                None,
                any_of(&BuyInFailed { requested: 2 }),
            )])
        });
    assert_eq!(
        facts_of(policy.handle_refusal(&request()).expect("translated")),
        [any_of(&BuyInFailed { requested: 2 })]
    );
}

#[test]
fn a_policy_router_translates_and_no_other_router_does() {
    let router = RouterBuilder::new()
        .policy(buyin_wallet(Seen::default()))
        .build()
        .expect("one policy");
    assert!(now(router.dispatch_handle_refusal(&request())).is_ok());
    let router = RouterBuilder::new()
        .aggregate(
            "wallet",
            crate::aggregate::AggregateDispatch::new("wallet", "wallet", fresh_rebuilder()),
        )
        .build()
        .expect("one aggregate");
    let err = now(router.dispatch_handle_refusal(&request())).expect_err("no policy");
    assert_eq!(err.key, AngzarrReason::NoComponentOfKind.as_str_name());
}

// Why: a policy may state the sequence it expects (decision 14.196), and its
// one callback is told where the target is instead: with no refusal beside
// it, never as one of the target's refusals.
#[test]
fn a_moved_target_reaches_the_callback_with_where_it_is() {
    let moved = crate::pb::RefusedCommand {
        answer: Some(crate::pb::refused_command::Answer::Moved(pb::TargetMoved {
            expected: Some(pb::Sequence::at(4)),
            actual: Some(pb::Sequence::at(6)),
        })),
        ..request()
    };
    let seen = Seen::default();
    let answered = buyin_wallet(seen.clone()).handle_refusal(&moved);
    assert!(answered.is_err(), "this callback answers it as a bug");
    let told: Vec<Refused> = (seen.lock().unwrap().iter())
        .map(|told| told.1.clone())
        .collect();
    assert_eq!(
        told,
        [Refused::Moved {
            expected: pb::Sequence::at(4),
            actual: pb::Sequence::at(6),
        }]
    );
}
