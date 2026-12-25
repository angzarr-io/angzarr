//! The kernel's checks of a policy's answer (decision 14.42): each output
//! addressed to the target aggregate in the trigger's edition, rooted; and each stamped
//! with produced provenance
//! (decision 14.119).

use crate::toys::Declares as _;
use angzarr_router::cpb;

use crate::check::Input;
use crate::toys::{cover, cover_in, ledger, ledger_root};
use crate::v1::{
    command_cause, command_page, event_meta, fact_page, CommandBook, CommandCause, Cover,
    EventMeta, EventRef, Produced, Sequence,
};

use super::{addressed, answered, Declared, OutputBody, Refused};

fn record() -> crate::Any {
    crate::pack(&ledger::Record {
        source_sequence: 0,
        cents: 1,
    })
}

fn to_ledger(body: cpb::output::Body) -> cpb::Output {
    cpb::Output {
        cover: Some(crate::v1::Cover {
            root: Some(ledger_root()),
            ..Default::default()
        }),
        body: Some(body),
        cause: Some(Sequence::at(4)),
        expected_sequence: None,
    }
}

/// A policy into the ledger that sends the ledger's `Record`.
fn to_ledger_declared() -> Declared<'static> {
    Declared {
        name: "account-ledger",
        sends: crate::toys::sends!(ledger::Record),
    }
}

fn ledger_in(edition: Option<&str>) -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: edition.map(str::to_string),
    }
}

#[test]
fn an_output_is_addressed_to_the_target_in_its_triggers_edition() {
    let trigger = event_of(cover_in("account", 1, "what-if"));
    let checked = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger,
        vec![
            to_ledger(cpb::output::Body::Command(record())),
            to_ledger(cpb::output::Body::Fact(record())),
        ],
    )
    .unwrap();
    assert_eq!(
        checked,
        [
            (
                ledger_in(Some("what-if")),
                OutputBody::Command(record(), None)
            ),
            (ledger_in(Some("what-if")), OutputBody::Fact(record())),
        ]
    );
    let main = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger_at(4),
        vec![to_ledger(cpb::output::Body::Command(record()))],
    )
    .unwrap();
    assert_eq!(main[0].0, ledger_in(None));
}

#[test]
fn an_output_with_no_root_is_the_policys_bug_naming_its_aggregate_and_type() {
    for root in [
        None,
        Some(crate::v1::Uuid {
            value: vec![1; 15].into(),
        }),
    ] {
        let refused = addressed(
            to_ledger_declared(),
            crate::toys::registry().catalog(),
            &trigger_at(4),
            vec![cpb::Output {
                cover: Some(crate::v1::Cover {
                    root: root.clone(),
                    ..Default::default()
                }),
                body: Some(cpb::output::Body::Command(record())),
                cause: Some(Sequence::at(4)),
                expected_sequence: None,
            }],
        )
        .unwrap_err();
        assert_eq!(
            refused.key, "ANGZARR_REASON_POLICY_COMMAND_NO_ROOT",
            "{root:?}"
        );
        assert_eq!(refused.code, crate::angzarr_router::error::Code::Internal);
        let extra = |key: &str| refused.args.get(key).map(String::as_str);
        assert_eq!(extra("aggregate"), Some("ledger"));
        assert_eq!(extra("command_type"), Some("toy.ledger.cmd.v1.Record"));
    }
}

#[test]
fn an_output_with_no_body_is_the_policys_bug() {
    let refused = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger_at(4),
        vec![cpb::Output {
            cover: Some(crate::v1::Cover {
                root: Some(ledger_root()),
                ..Default::default()
            }),
            body: None,
            cause: Some(Sequence::at(4)),
            expected_sequence: None,
        }],
    )
    .unwrap_err();
    assert_eq!(refused.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert!(
        refused
            .args
            .get("cause")
            .is_some_and(|c| c.ends_with("policy-output-no-body")),
        "{refused:?}"
    );
}

/// A policy answers the stream that triggered it: that stream is a
/// destination as any other, for a fact and for a command. Guards an
/// answer to it refused as the policy's bug, which would leave a source
/// waiting for what came of its own event.
#[test]
fn an_output_may_go_to_its_triggers_own_stream() {
    let stream = ledger_in(Some("what-if"));
    let trigger = event_of(stream.clone());
    let sent = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger,
        vec![
            to_ledger(cpb::output::Body::Fact(record())),
            to_ledger(cpb::output::Body::Command(record())),
        ],
    );
    let covers: Vec<Cover> = (sent.expect("both are sent").into_iter())
        .map(|(cover, _)| cover)
        .collect();
    assert_eq!(covers, [stream.clone(), stream]);
}

/// A policy lists what it sends (decision 14.126), and the kernel holds
/// every output to the list: one of a type it does not list is its bug,
/// ANGZARR_REASON_UNDECLARED_OUTPUT naming the policy and the type,
/// INTERNAL (C-0992).
#[test]
fn an_output_the_policy_does_not_list_in_its_sends_is_its_bug() {
    let recorded = crate::pack(&ledger::Recorded {
        source_sequence: 0,
        cents: 1,
    });
    let refused = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger_at(4),
        vec![
            to_ledger(cpb::output::Body::Command(record())),
            to_ledger(cpb::output::Body::Fact(recorded)),
        ],
    )
    .unwrap_err();
    assert_eq!(refused.key, "ANGZARR_REASON_UNDECLARED_OUTPUT");
    assert_eq!(refused.code, crate::angzarr_router::error::Code::Internal);
    let extra = |key: &str| refused.args.get(key).map(String::as_str);
    assert_eq!(extra("component"), Some("account-ledger"));
    assert_eq!(extra("output_type"), Some("toy.ledger.v1.Recorded"));
}

#[test]
fn one_bad_output_refuses_the_whole_answer() {
    let refused = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger_at(4),
        vec![
            to_ledger(cpb::output::Body::Command(record())),
            cpb::Output {
                cover: Some(crate::v1::Cover {
                    root: None,
                    ..Default::default()
                }),
                body: Some(cpb::output::Body::Command(record())),
                cause: Some(Sequence::at(4)),
                expected_sequence: None,
            },
        ],
    );
    assert!(refused.is_err());
}

/// The event 4 of `stream`, which every output of [`to_ledger`] names.
fn event_of(stream: Cover) -> EventRef {
    EventRef {
        stream: Some(stream),
        sequence: Some(Sequence::at(4)),
    }
}

/// The trigger's place, `sequence` of account 1.
fn trigger_at(sequence: u64) -> EventRef {
    EventRef {
        stream: Some(cover("account", 1)),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// An event's metadata, recorded by a produced command `depth` deep (0: a
/// client's command), in correlation 9.
fn recorded_by(depth: u32) -> EventMeta {
    let provenance = (depth > 0).then(|| {
        command_cause::Provenance::Produced(Produced {
            causation: Some(trigger_at(0)),
            component: "upstream".to_string(),
            depth,
        })
    });
    EventMeta {
        causation: Some(event_meta::Causation::Command(CommandCause {
            command_id: Some(crate::toys::command_id(1)),
            provenance,
        })),
        correlation_id: Some(crate::toys::correlation(9)),
        ..EventMeta::default()
    }
}

/// The produced provenance, id and correlation `order`'s input carries.
fn stamp_of(order: &super::Order) -> (Produced, Option<crate::v1::Uuid>, Option<crate::v1::Uuid>) {
    match &order.input {
        Input::Command(book) => {
            let page = book.page.clone().unwrap();
            let Some(command_page::Provenance::Produced(produced)) = page.provenance else {
                panic!("a policy's command is produced: {page:?}");
            };
            (produced, page.command_id, page.correlation_id)
        }
        Input::Fact(book) => {
            let page = book.page.clone().unwrap();
            let Some(fact_page::Provenance::Produced(produced)) = page.provenance else {
                panic!("a policy's fact is produced: {page:?}");
            };
            (produced, page.fact_id, page.correlation_id)
        }
    }
}

/// Each output carries the trigger's correlation and produced provenance
/// naming the trigger, the policy, and the trigger's depth + 1 (decisions
/// 14.119, 14.126), a command and a fact alike. Guards an output whose target
/// could not say what caused it.
#[test]
fn each_output_is_stamped_with_its_trigger_its_policy_and_its_depth() {
    let trigger = trigger_at(4);
    let orders = answered(
        "bookkeeping",
        &trigger,
        &recorded_by(2),
        vec![
            (ledger_in(None), OutputBody::Command(record(), None)),
            (ledger_in(None), OutputBody::Fact(record())),
        ],
    );
    assert_eq!(orders.len(), 2);
    for order in &orders {
        let (produced, _, correlation) = stamp_of(order);
        assert_eq!(correlation, Some(crate::toys::correlation(9)));
        assert_eq!(produced.causation, Some(trigger.clone()));
        assert_eq!(produced.component, "bookkeeping");
        assert_eq!(produced.depth, 3);
        assert_eq!(order.trigger(), &trigger);
        assert_eq!(order.cover(), &ledger_in(None));
    }
    assert_eq!(orders[0].arm(), crate::Arm::Command);
    assert_eq!(orders[1].arm(), crate::Arm::Fact);
}

/// The ids of `orders`, in order.
fn ids_of(orders: &[super::Order]) -> Vec<Option<crate::v1::Uuid>> {
    orders.iter().map(|order| stamp_of(order).1).collect()
}

/// Another ledger, and another type sent to a ledger.
fn elsewhere() -> Cover {
    cover("ledger", 77)
}
fn another_type() -> crate::Any {
    crate::Any {
        type_url: "type.googleapis.com/toy.ledger.cmd.v1.Other".to_string(),
        value: Default::default(),
    }
}

/// Ruling 248, C-1364: an output's id is made of its stream, its type and its
/// rank among the outputs of that type to that stream, never of its place in
/// the whole answer. Guards an answer that lists its outputs in another order
/// when its event is handed again, or adds one, giving a message another's id:
/// it would be dropped as a repeat, or recorded twice.
#[test]
fn an_outputs_id_does_not_depend_on_its_place_in_the_answer() {
    let ids = |outputs| {
        let orders = answered("bookkeeping", &trigger_at(4), &recorded_by(2), outputs);
        ids_of(&orders)
    };
    let here = || (ledger_in(None), OutputBody::Command(record(), None));
    let there = || (elsewhere(), OutputBody::Command(record(), None));
    let other = || (ledger_in(None), OutputBody::Command(another_type(), None));
    let one = ids(vec![here(), there(), other(), here()]);
    let two = ids(vec![other(), here(), here(), there()]);
    assert_eq!(two, [&one[2], &one[0], &one[3], &one[1]].map(Clone::clone));
    let distinct: std::collections::BTreeSet<_> =
        (one.iter().flatten()).map(|id| id.value.to_vec()).collect();
    assert_eq!(distinct.len(), 4, "each its own");
    let to = ledger_in(None);
    let first = crate::toys::placed(&to, crate::toys::RECORD, 0);
    assert_eq!(
        one[0],
        crate::ids::reaction_id(&trigger_at(4), "bookkeeping", first).ok()
    );
}

/// Rulings 248, 438 and 440: every message a policy answers an event, a refusal
/// or a move has an id that none of the others has. Guards an answer to a
/// refusal dropped as a repeat of an answer to a move, and a second command
/// dropped as a repeat of the one sent again.
#[test]
fn the_three_answers_name_their_messages_apart() {
    let (trigger, meta) = (trigger_at(4), recorded_by(2));
    let trigger = (&trigger, &meta);
    let reacted = answered("bookkeeping", trigger.0, trigger.1, three());
    let sent = identified(&reacted[1]);
    let refused = super::refusal_answered("bookkeeping", sent.command_id(), trigger, three());
    let moved = super::moved_answered("bookkeeping", (&sent, None), trigger, three());
    let all: std::collections::BTreeSet<_> = [ids_of(&reacted), ids_of(&refused), ids_of(&moved)]
        .into_iter()
        .flatten()
        .flatten()
        .map(|id| id.value.to_vec())
        .collect();
    assert_eq!(all.len(), 9);
}

/// A note, and the same command twice to one stream.
fn three() -> Vec<(Cover, OutputBody)> {
    vec![
        (elsewhere(), OutputBody::Fact(record())),
        (ledger_in(None), OutputBody::Command(record(), None)),
        (ledger_in(None), OutputBody::Command(record(), None)),
    ]
}

/// `order`, as it is sent.
fn identified(order: &super::Order) -> crate::check::Identified {
    let checked = order.check(crate::toys::registry().catalog());
    checked.unwrap().identify(&crate::toys::at(1))
}

/// Ruling 440: however often a target moves, each message of the answers has
/// one id. The command sent again and what stood beside it keep theirs in the
/// next answer; the second command, moving on its own, keeps its id too, and
/// what is answered beside it is of its own. Guards a message recorded twice
/// because its target moved once more, and one dropped as a repeat of another.
#[test]
fn no_id_depends_on_how_often_a_target_moves() {
    let (trigger, meta) = (trigger_at(4), recorded_by(2));
    let trigger = (&trigger, &meta);
    let sent = identified(&answered("bookkeeping", trigger.0, trigger.1, three())[1]);
    let first = super::moved_answered("bookkeeping", (&sent, None), trigger, three());
    let moves_again = |order: &super::Order| {
        let command = identified(order);
        let moved = (&command, order.cause.as_ref());
        super::moved_answered("bookkeeping", moved, trigger, three())
    };
    let ids = ids_of(&first);
    let again = moves_again(&first[1]);
    assert_eq!(ids_of(&again), ids, "the command sent again");
    assert_eq!(ids_of(&moves_again(&again[1])), ids, "and once more");
    let beside = moves_again(&first[2]);
    let of_beside = ids_of(&beside);
    assert_eq!(of_beside[1], ids[2], "it is itself");
    assert!(!ids.contains(&of_beside[0]) && !ids.contains(&of_beside[2]));
    assert_eq!(ids_of(&moves_again(&beside[1])), of_beside, "and once more");
}

/// A trigger a client's command recorded is depth 0: its outputs are
/// depth 1, the first produced step (decision 14.126).
#[test]
fn an_output_of_a_clients_event_is_one_deep() {
    let orders = answered(
        "bookkeeping",
        &trigger_at(1),
        &recorded_by(0),
        vec![(ledger_in(None), OutputBody::Command(record(), None))],
    );
    assert_eq!(stamp_of(&orders[0]).0.depth, 1);
}

/// A refusal hands the policy's HandleRefusal the refused command whole, its
/// typed refusal and the trigger, the command and the refusal each read back
/// as its domain type: what it needs to answer the refusal fact
/// (policies.md §4). It carries no status (decision 14.124). With no
/// translation of its own, a policy answers as the router answers one with
/// no callback.
#[test]
fn a_refusal_reads_back_its_command_and_its_typed_object() {
    let command = CommandBook {
        cover: Some(ledger_in(None)),
        page: Some(crate::v1::CommandPage {
            payload: Some(record()),
            ..crate::v1::CommandPage::default()
        }),
    };
    let trigger = trigger_at(2);
    let refusal = crate::pack(&crate::toys::ToyRefusal {
        code: "toy-ledger-too-large".to_string(),
    });
    let refused = Refused::new(
        command.clone(),
        refusal.clone(),
        trigger.clone(),
        EventMeta::default(),
    );
    assert_eq!(refused.command_payload(), &record());
    assert_eq!(refused.command_book(), &command);
    assert_eq!(refused.refusal_object(), &refusal);
    assert_eq!(refused.trigger(), &trigger);
    assert_eq!(
        refused.command::<crate::toys::domain::Record>(),
        Some(crate::toys::domain::Record {
            source_sequence: 0,
            cents: 1,
        }),
        "the command read back as its domain type"
    );
    assert_eq!(
        refused.refusal::<crate::toys::domain::Refusal>(),
        Some(crate::toys::domain::Refusal {
            code: "toy-ledger-too-large".to_string(),
        }),
        "the refusal read back as its typed object"
    );
    assert_eq!(
        refused.command::<crate::toys::domain::Refusal>(),
        None,
        "and as no other type"
    );
    let bug = super::no_refusal_handler(&refused);
    assert!(
        bug.to_string()
            .starts_with("ANGZARR_REASON_NO_REFUSAL_HANDLER "),
        "{bug}"
    );
}

/// Why (silent-error audit F14): a refused command or refusal of the
/// type a compensating policy reads whose bytes do not decode is a bug in
/// the payload, not "another type". `command` and `refusal` answer `None`
/// for both, so the policy skips its compensation without a word;
/// `try_command` and `try_refusal` answer the decode error, and `Ok(None)`
/// only for another type.
#[test]
fn a_refusal_whose_payload_does_not_decode_is_its_error() {
    let mut corrupt_command = record();
    corrupt_command.value = vec![0xff, 0xff, 0xff].into();
    let mut corrupt_refusal = crate::pack(&crate::toys::ToyRefusal {
        code: "toy-ledger-too-large".to_string(),
    });
    corrupt_refusal.value = vec![0xff, 0xff, 0xff].into();
    let command = CommandBook {
        cover: Some(ledger_in(None)),
        page: Some(crate::v1::CommandPage {
            payload: Some(corrupt_command),
            ..crate::v1::CommandPage::default()
        }),
    };
    let refused = Refused::new(
        command,
        corrupt_refusal,
        trigger_at(2),
        EventMeta::default(),
    );

    let command = refused.try_command::<crate::toys::domain::Record>();
    assert!(
        matches!(command, Err(crate::PayloadError::Decode { .. })),
        "{command:?}"
    );
    let refusal = refused.try_refusal::<crate::toys::domain::Refusal>();
    assert!(
        matches!(refusal, Err(crate::PayloadError::Decode { .. })),
        "{refusal:?}"
    );
    let other = refused.try_command::<crate::toys::domain::Refusal>();
    assert!(matches!(other, Ok(None)), "another type is none: {other:?}");
    assert_eq!(
        refused.command::<crate::toys::domain::Record>(),
        None,
        "the Option reader still answers none"
    );
}

/// What [`Witness`] was handed: each trigger's whole metadata.
static WITNESSED: std::sync::Mutex<Vec<crate::v1::EventMeta>> = std::sync::Mutex::new(Vec::new());

/// A policy that sends nothing and keeps the metadata of each event it is
/// handed.
struct Witness;

impl crate::Policy for Witness {
    type Sources = crate::toys::Account;
    fn on_event(
        &self,
        _event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let _event = _event.any();
        WITNESSED.lock().unwrap().push(ctx.meta().clone());
        Ok(None)
    }
}

impl crate::toys::DeclaredPolicy for Witness {
    const NAME: &'static str = "witness";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

#[test]
fn a_policy_is_handed_its_triggers_whole_metadata() {
    use crate::testing::Harness;
    use crate::toys::{cover, Account, AccountCmd, AccountEvent};
    let mut registry = crate::toys::registry();
    registry.declared_policy(Witness).unwrap();
    let mut account = Harness::<Account>::new(registry, cover("account", 9));
    account.given([AccountEvent::Opened]);
    account.when(AccountCmd::Deposit(5)).events();
    let stored = account.pages()[1].meta.clone().unwrap();
    assert!(stored.causation.is_some() && !stored.rules_version.is_empty());
    assert!(WITNESSED.lock().unwrap().contains(&stored), "{stored:?}");
}

/// A policy over the account's and the ledger's events.
struct Both;

impl crate::Policy for Both {
    type Sources = (crate::toys::Account, crate::toys::Ledger);
    fn on_event(
        &self,
        _event: &crate::markup::Received<'_>,
        _ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let _event = _event.any();
        Ok(None)
    }
}

/// [`Both`]'s descriptor, reading `inputs`.
fn both(inputs: &[&str]) -> crate::v1::ComponentDescriptor {
    crate::toys::policy_descriptor("both", inputs, &[])
}

/// A policy's input aggregates are its descriptor's, never its Rust's
/// (ruling R9; decision 14.118: those of the events its proto names), so
/// one whose descriptor names only the ledger reads only the ledger, though
/// its Rust could read both.
#[test]
fn a_policys_input_aggregates_are_its_descriptors() {
    let mut registry = crate::toys::registry();
    registry.policy(both(&["ledger"]), Both).unwrap();
    let registered = registry.all_policies().next().expect("both registered");
    assert_eq!(registered.sources(), ["ledger"]);
    assert_eq!(
        (registry.all_policies())
            .filter(|p| p.sources().iter().any(|s| s == "account"))
            .count(),
        0
    );
}

/// A descriptor naming a source the policy's Rust cannot
/// serve is another policy's: registering by it is refused, naming the
/// descriptor's component, and nothing is listed.
#[test]
fn a_policy_by_another_policys_descriptor_is_refused() {
    let refused = |descriptor| {
        let mut registry = crate::toys::registry();
        let error = registry.policy(descriptor, Both).err();
        assert_eq!(registry.all_policies().count(), 0);
        error
    };
    let another = Some(crate::Misconfigured::DescriptorNotItsComponent {
        component: "both".to_string(),
        kind: "COMPONENT_KIND_POLICY".to_string(),
    });
    assert_eq!(refused(both(&["shelf"])), another);
}

/// An output is of the one event its handler was handed (decision 14.141):
/// one naming another event, or none, is the handler's bug, INTERNAL, saying
/// which it named, and refuses the whole answer. Guards an output recorded
/// with a cause that is not its own.
#[test]
fn an_output_of_another_event_is_the_components_bug() {
    for (cause, named) in [(None, ""), (Some(5), "5")] {
        let stray = cpb::Output {
            cause: cause.map(Sequence::at),
            ..to_ledger(cpb::output::Body::Command(record()))
        };
        let sound = to_ledger(cpb::output::Body::Command(record()));
        let refused = addressed(
            to_ledger_declared(),
            crate::toys::registry().catalog(),
            &trigger_at(4),
            vec![sound, stray],
        )
        .expect_err("a cause that is not the event");
        assert_eq!(refused.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
        assert_eq!(refused.code, angzarr_router::error::Code::Internal);
        let arg = |name: &str| refused.args.get(name).map(String::as_str);
        assert_eq!(
            arg("cause"),
            Some("angzarr-embedded-output-of-another-event")
        );
        assert_eq!(
            (arg("cause.named"), arg("cause.handed")),
            (Some(named), Some("4"))
        );
    }
}
