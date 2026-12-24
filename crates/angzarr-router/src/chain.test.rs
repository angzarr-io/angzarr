//! The refusal path end to end, composed in-process from the router's pure
//! calls alone, as the angzarr-embedded kernel composes them (plan ruling
//! 4: the seam is router dispatch). Each hop is its own step (plan ruling
//! 2): the test plays the runtime between hops, building each request from
//! the last answer (the produced command, the refusal the target answered
//! in its refused arm), and commits nothing.
//!
//! The owner's words (decision 14.31): "policy calls foreign command handler,
//! which refuses. policy then calls its aggregate command handler and passes it a
//! fact (that the foreign CH refused)". The one path (decision 46 #5): the
//! policy's one refusal callback translates it (decision 14.89).

use prost::Message;

use crate::aggregate::{AggregateDispatch, Emit, FactEmit};
use crate::cpb;
use crate::error::Refusal;
use crate::pb;
use crate::policy::{self, PolicyDispatch};
use crate::test_support::*;

const INSTANCE: u8 = 7;
const EDITION: &str = "what-if";

fn wallet() -> AggregateDispatch<TestState> {
    AggregateDispatch::new("wallet", "wallet", fresh_rebuilder()).on_command(
        &fq::<HoldFunds>(),
        |command, _state, _ctx| {
            let hold = HoldFunds::decode(command.value.clone()).expect("HoldFunds");
            Err(Refusal::of(&InsufficientFunds {
                available: 100,
                requested: hold.amount,
            })
            .into())
        },
    )
}

fn buyin() -> AggregateDispatch<TestState> {
    AggregateDispatch::new("buyin", "buyin", fresh_rebuilder())
        .on_command(&fq::<StartBuyIn>(), |command, _state, _ctx| {
            let start = StartBuyIn::decode(command.value.clone()).expect("StartBuyIn");
            Ok(Emit::of([any_of(&BuyInStarted {
                amount: start.amount,
            })]))
        })
        .on_fact(&fq::<FundsUnavailable>(), |fact, _state, _ctx| {
            let unavailable =
                FundsUnavailable::decode(fact.value.clone()).expect("FundsUnavailable");
            Ok(FactEmit::of([any_of(&BuyInFailed {
                requested: unavailable.available,
            })]))
        })
}

fn buyin_wallet() -> PolicyDispatch {
    PolicyDispatch::new("buyin-wallet")
        .on_event("buyin", &fq::<BuyInStarted>(), |event, _ctx| {
            let started = BuyInStarted::decode(event.value.clone()).expect("BuyInStarted");
            Ok(vec![policy::command(
                Some(uuid_of(1)),
                any_of(&HoldFunds {
                    amount: started.amount,
                }),
            )])
        })
        .on_refused(|_command, refused, ctx| {
            let policy::Refused::ByBusiness(refusal) = refused else {
                panic!("refused by the wallet");
            };
            let insufficient =
                InsufficientFunds::decode(refusal.value.clone()).expect("InsufficientFunds");
            let root = ctx.trigger.cover.and_then(|cover| cover.root.clone());
            Ok(vec![policy::fact(
                root,
                any_of(&FundsUnavailable {
                    available: insufficient.available,
                }),
            )])
        })
}

/// The output as the policy's coordinator sends it to Handle: to its
/// destination's stream in the trigger's edition, with the identity it
/// derives, produced by the trigger event its output names.
fn sent(output: &cpb::Output, edition: Option<&str>, trigger: &pb::Cover) -> cpb::HandleRequest {
    let Some(cpb::output::Body::Command(payload)) = output.body.clone() else {
        panic!("a command");
    };
    cpb::HandleRequest {
        command: Some(pb::CommandBook {
            cover: Some(pb::Cover {
                aggregate: "wallet".to_string(),
                root: output.cover.as_ref().and_then(|c| c.root.clone()),
                edition: edition.map(str::to_string),
            }),
            page: Some(pb::CommandPage {
                payload: Some(payload),
                provenance: Some(pb::command_page::Provenance::Produced(produced(
                    trigger, output,
                ))),
                command_id: Some(uuid_of(9)),
                correlation_id: Some(uuid_of(INSTANCE)),
                expected_sequence: None,
            }),
        }),
        ..Default::default()
    }
}

/// The policy's provenance: the trigger event its output names as cause.
fn produced(trigger: &pb::Cover, output: &cpb::Output) -> pb::Produced {
    pb::Produced {
        causation: Some(pb::EventRef {
            stream: Some(trigger.clone()),
            sequence: output.cause,
        }),
        component: "buyin-wallet".to_string(),
        depth: 1,
    }
}

/// Runs the chain from StartBuyIn (in `edition`) to the buy-in's answer to
/// the refusal, and returns the event it records.
fn run(policy: PolicyDispatch, edition: Option<&str>) -> angzarr_proto::Any {
    let buyin_aggregate = buyin();
    let instance = stream("buyin", edition, INSTANCE);

    // 1. The buy-in starts: a client's StartBuyIn to a new instance.
    let mut start = command_for(any_of(&StartBuyIn { amount: 150 }));
    start.command.as_mut().unwrap().cover = Some(instance.clone());
    let started = accepted(&buyin_aggregate.handle(&start).expect("started"))
        .events
        .clone();

    // 2. The runtime commits BuyInStarted at sequence 0; the policy reacts
    //    to the book of it.
    let trigger = pb::EventBook {
        cover: Some(instance.clone()),
        pages: vec![
            sequenced_event_page(0, any_of(&BuyInStarted { amount: 1 })),
            sequenced_event_page(1, started[0].clone()),
        ],
        ..Default::default()
    };
    let outputs = policy
        .react(&cpb::ReactRequest {
            events: Some(trigger.clone()),
        })
        .expect("reacted")
        .outputs;
    assert_eq!(outputs.len(), 2, "one per started event");
    assert_eq!(outputs[1].cause, Some(pb::Sequence::at(1)));
    let delivery = sent(&outputs[1], edition, &instance);

    // 3. The wallet (forked in the edition by the runtime) refuses: an OK
    //    answer in its refused arm.
    let answer = wallet().handle(&delivery).expect("answered");
    let refusal = refused(&answer).clone();
    assert_eq!(
        refusal,
        any_of(&InsufficientFunds {
            available: 100,
            requested: 150
        })
    );

    // 4. Back to the policy: HandleRefusal, handed the whole trigger book, finds
    //    the event the command names and answers the domestic fact's
    //    payload; the runtime addresses it to the trigger's exact stream.
    let command = delivery.command.clone().expect("the command");
    let fact = policy
        .handle_refusal(&crate::pb::RefusedCommand {
            trigger: Some(trigger),
            command: Some(command.clone()),
            answer: Some(crate::pb::refused_command::Answer::Refusal(refusal)),
        })
        .expect("translated")
        .outputs
        .into_iter()
        .find_map(|output| match output.body {
            Some(cpb::output::Body::Fact(fact)) => Some(fact),
            _ => None,
        })
        .expect("a fact");
    let page = command.page.expect("a page");
    let Some(pb::command_page::Provenance::Produced(cause)) = page.provenance else {
        panic!("produced");
    };

    // 5. The buy-in records its own event for the fact, its provenance the
    //    refused command's.
    let recorded = cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            cover: Some(instance.clone()),
            page: Some(pb::FactPage {
                payload: Some(fact),
                provenance: Some(pb::fact_page::Provenance::Produced(cause)),
                fact_id: page.command_id,
                correlation_id: page.correlation_id,
            }),
        }),
        history: Some(pb::EventBook {
            cover: Some(instance),
            pages: vec![sequenced_event_page(0, started[0].clone())],
            next_sequence: Some(pb::Sequence::at(1)),
            ..Default::default()
        }),
        ..Default::default()
    };
    let answer = buyin_aggregate.record(&recorded).expect("recorded");
    answer.accepted.expect("accepted").events[0].clone()
}

// C-0964 end to end: the destination's refusal is an answer, not an error,
// and the policy's one callback turns it into the source's domestic fact.
#[test]
fn a_refusal_is_translated_for_the_policies_source_in_process() {
    assert_eq!(
        run(buyin_wallet(), None),
        any_of(&BuyInFailed { requested: 100 })
    );
}

// The same chain in an edition: the policy's command stays in its trigger's
// edition (the runtime addresses it), and the refusal fact returns to the
// buy-in's stream in the edition.
#[test]
fn the_refusal_path_stays_in_its_edition() {
    assert_eq!(
        run(buyin_wallet(), Some(EDITION)),
        any_of(&BuyInFailed { requested: 100 })
    );
}
