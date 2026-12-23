//! The kernel's checks of a policy's answer (decision 14.42): each output
//! addressed to the target aggregate in the trigger's edition, rooted, to
//! its trigger's own stream only as its declaration says; and each stamped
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

use super::{addressed, answered, Declared, OutputBody, OwnStream, Refused};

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
        cause: None,
        expected_sequence: None,
    }
}

/// A policy into the ledger that sends the ledger's `Record`.
fn to_ledger_declared() -> Declared<'static> {
    Declared {
        name: "account-ledger",
        sends: crate::toys::sends!(ledger::Record),
        own_stream: OwnStream::Nothing,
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
    let trigger = cover_in("account", 1, "what-if");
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
        &cover("account", 1),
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
            &cover("account", 1),
            vec![cpb::Output {
                cover: Some(crate::v1::Cover {
                    root: root.clone(),
                    ..Default::default()
                }),
                body: Some(cpb::output::Body::Command(record())),
                cause: None,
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
        &cover("account", 1),
        vec![cpb::Output {
            cover: Some(crate::v1::Cover {
                root: Some(ledger_root()),
                ..Default::default()
            }),
            body: None,
            cause: None,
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

#[test]
fn an_output_never_addresses_its_triggers_own_stream() {
    let trigger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: Some("what-if".to_string()),
    };
    let refused = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger,
        vec![to_ledger(cpb::output::Body::Fact(record()))],
    )
    .unwrap_err();
    assert_eq!(refused.key, "ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER");
    let extra = |key: &str| refused.args.get(key).map(String::as_str);
    assert_eq!(
        extra("stream"),
        Some(format!("ledger/{}@what-if", ledger_root()).as_str())
    );
    assert_eq!(extra("command_type"), Some("toy.ledger.cmd.v1.Record"));
    // Its own aggregate at another root is another stream.
    let elsewhere = addressed(
        to_ledger_declared(),
        crate::toys::registry().catalog(),
        &trigger,
        vec![cpb::Output {
            cover: Some(crate::v1::Cover {
                root: Some(crate::toys::root(7)),
                ..Default::default()
            }),
            body: Some(cpb::output::Body::Command(record())),
            cause: None,
            expected_sequence: None,
        }],
    );
    assert!(elsewhere.is_ok(), "{elsewhere:?}");
}

/// What an answer may send its trigger's own stream is its declaration's
/// (decisions 14.71 and 14.184): nothing, a fact alone, or anything.
/// Guards the three kept apart by one bit, so that a policy's refusal
/// callback could command its trigger, or a reactor not answer it.
#[test]
fn an_output_goes_to_its_triggers_own_stream_as_its_declaration_says() {
    let trigger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    let taken = |own_stream, body| {
        let declared = Declared {
            own_stream,
            ..to_ledger_declared()
        };
        let registry = crate::toys::registry();
        addressed(
            declared,
            registry.catalog(),
            &trigger,
            vec![to_ledger(body)],
        )
        .is_ok()
    };
    for (own_stream, fact, command) in [
        (OwnStream::Nothing, false, false),
        (OwnStream::Facts, true, false),
        (OwnStream::Anything, true, true),
    ] {
        let body = cpb::output::Body::Fact(record());
        assert_eq!(taken(own_stream, body), fact, "{own_stream:?}: a fact");
        let body = cpb::output::Body::Command(record());
        assert_eq!(
            taken(own_stream, body),
            command,
            "{own_stream:?}: a command"
        );
    }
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
        &cover("account", 1),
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
        &cover("account", 1),
        vec![
            to_ledger(cpb::output::Body::Command(record())),
            cpb::Output {
                cover: Some(crate::v1::Cover {
                    root: None,
                    ..Default::default()
                }),
                body: Some(cpb::output::Body::Command(record())),
                cause: None,
                expected_sequence: None,
            },
        ],
    );
    assert!(refused.is_err());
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

/// Each output's identity is derived from (trigger, policy, index), so a
/// re-run of the policy deduplicates at its target; commands and facts
/// share one index space (decision 14.69); each carries the trigger's
/// correlation and produced provenance naming the trigger, the policy, and
/// the trigger's depth + 1 (decisions 14.119, 14.126).
#[test]
fn each_output_is_stamped_its_reaction_identity_commands_and_facts_in_one_index_space() {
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
    for (index, order) in orders.iter().enumerate() {
        let (produced, id, correlation) = stamp_of(order);
        assert_eq!(
            id,
            crate::ids::reaction_id(&trigger, "bookkeeping", index as u32).ok()
        );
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

/// An order survives the outbox: packed as its book and unpacked, it is
/// the same order, its trigger and component read back from its produced
/// provenance (the served relay reads nothing else, policies.md §5).
#[test]
fn an_order_unpacks_as_it_was_packed() {
    let orders = answered(
        "bookkeeping",
        &trigger_at(3),
        &recorded_by(0),
        vec![
            (ledger_in(None), OutputBody::Command(record(), None)),
            (ledger_in(None), OutputBody::Fact(record())),
        ],
    );
    for order in &orders {
        let unpacked = super::Order::unpacked(&order.packed())
            .expect("its bytes decode")
            .expect("an order");
        assert_eq!(unpacked.input, order.input);
        assert_eq!(unpacked.trigger(), order.trigger());
        assert_eq!(unpacked.component, "bookkeeping");
        assert_eq!(unpacked.id(), order.id());
    }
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

/// A book of the account's events at `sequences`.
fn book_at(sequences: &[u64]) -> crate::v1::EventBook {
    crate::v1::EventBook {
        cover: Some(cover("account", 1)),
        pages: (sequences.iter())
            .map(|&at| crate::v1::EventPage {
                sequence: Some(Sequence::at(at)),
                ..crate::v1::EventPage::default()
            })
            .collect(),
        ..crate::v1::EventBook::default()
    }
}

/// `to_ledger`'s command, naming `cause`.
fn caused(cause: Option<u64>) -> cpb::Output {
    cpb::Output {
        cause: cause.map(Sequence::at),
        ..to_ledger(cpb::output::Body::Command(record()))
    }
}

/// Each output names the handed page that caused it (decision 14.141):
/// grouped under it, in page order, so each takes that page as its
/// trigger.
#[test]
fn outputs_are_grouped_under_the_page_each_names() {
    let book = book_at(&[2, 3]);
    let grouped = super::by_cause(
        "account-ledger",
        &book,
        vec![caused(Some(3)), caused(Some(2))],
    )
    .expect("every cause a page of the book");
    let pages: Vec<_> = (grouped.iter())
        .map(|(page, outputs)| (page.sequence, outputs.len()))
        .collect();
    assert_eq!(
        pages,
        [(Some(Sequence::at(2)), 1), (Some(Sequence::at(3)), 1)]
    );
}

/// An output whose cause is unset, or names a page the handed book does
/// not hold, is the component's bug, INTERNAL
/// ANGZARR_REASON_CAUSE_NOT_IN_BOOK naming the component, the book's
/// stream and the sequence named (empty when unset): never taken as the
/// first page's (decision 14.141).
#[test]
fn an_output_whose_cause_is_not_a_page_of_the_book_is_the_components_bug() {
    let book = book_at(&[2]);
    for (cause, sequence) in [(None, ""), (Some(5), "5")] {
        let refused = super::by_cause(
            "account-ledger",
            &book,
            vec![caused(Some(2)), caused(cause)],
        )
        .expect_err("a cause not in the book");
        assert_eq!(
            refused.key,
            crate::v1::AngzarrReason::CauseNotInBook.as_str_name()
        );
        assert_eq!(refused.code, angzarr_router::error::Code::Internal);
        let args: Vec<_> = refused.args.into_iter().collect();
        assert_eq!(
            args,
            [
                ("component".to_string(), "account-ledger".to_string()),
                ("sequence".to_string(), sequence.to_string()),
                (
                    "stream".to_string(),
                    crate::error::cover_text(&cover("account", 1))
                ),
            ]
        );
    }
}
