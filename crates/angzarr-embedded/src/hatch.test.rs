//! The escape hatch: a component written by hand on the untyped kernel
//! traits (an [`Aggregate`](crate::Aggregate) with its router handlers,
//! the generated `PolicyService` and `ProjectorService`) is registered
//! by its proto component name, so what it declares (its kind, rules
//! version, commands' `emits` and `refuses`, a policy's sources, output
//! aggregate and `sends`, a projector's sources) is its generated
//! descriptor's, never its Rust's (ruling R9: the proto is the only place a
//! declaration lives). The run-time checks hold it to that descriptor.
//!
//! The descriptors here are written as angzarr-build generates them, and
//! looked up in a table of the shape of its `angzarr-descriptors.rs`.

use crate::Settings;
use angzarr_router::cpb;
use angzarr_router::cpb::ProjectorService;
use angzarr_router::error::CodedError;
use angzarr_router::policy::PolicyDispatch;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use prost::Message;
use prost::Name as _;
use std::sync::Arc;

use crate::toys::prelude::*;
use crate::toys::{
    account, at, coded, command, cover, handlers, ledger, ledger_root, no_retries, Account, Ledger,
    LEDGER_LIMIT,
};
use crate::v1::{
    component_descriptor, reason_args, AggregateDescriptor, AngzarrReason, CommandDescriptor,
    ComponentDescriptor, EventDescriptor, PolicyDescriptor, ProjectorDescriptor, StateDescriptor,
};
use crate::{
    pack, Answer, GeneratedDescriptors, Kernel, MemoryDeadLetters, Misconfigured, Registry,
    Upcaster,
};

/// The rules version angzarr-build writes into the descriptors here: never
/// the toy fixture's (`Ledger`'s is "v1").
const GENERATED: &str = "2.0.0+generated";

fn names<'a>(types: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    types.into_iter().map(str::to_string).collect()
}

fn record() -> String {
    ledger::Record::full_name()
}

fn recorded() -> String {
    ledger::Recorded::full_name()
}

/// The ledger's generated descriptor: its one command, Record, emitting
/// `emits` and refusing `refuses` (full names).
fn ledger_descriptor(emits: &[&str], refuses: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "ledger".to_string(),
        rules_version: GENERATED.to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "ledger".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.ledger.v1.LedgerSnapshot".to_string(),
            }),
            commands: vec![CommandDescriptor {
                type_name: record(),
                emits: names(emits.iter().copied()),
                refuses: names(refuses.iter().copied()),
                ..CommandDescriptor::default()
            }],
            events: vec![EventDescriptor {
                type_name: recorded(),
                ..EventDescriptor::default()
            }],
            facts: Vec::new(),
        })),
    }
}

/// The account's generated descriptor, as the toy declares it.
fn account_descriptor() -> ComponentDescriptor {
    crate::toys::descriptor_of::<Account>("v2")
}

/// The generated descriptor of policy `name`, reading the account,
/// sending `sends` (full names) to the ledger.
fn policy_descriptor(name: &str, sends: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: GENERATED.to_string(),
        kind: Some(component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: names(["account"]),
            per_call: 0,
            sends: names(sends.iter().copied()),
        })),
    }
}

/// The generated descriptor of projector `name`, reading `sources`.
fn projector_descriptor(name: &str, sources: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: GENERATED.to_string(),
        kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: names(sources.iter().copied()),
            accepts_resequenced: false,
            keeps_position: false,
            per_call: 0,
        })),
    }
}

/// A table of the shape of angzarr-build's `DESCRIPTORS`: each
/// descriptor, encoded, by its component name.
fn generated(descriptors: &[ComponentDescriptor]) -> Vec<(&'static str, &'static [u8])> {
    descriptors
        .iter()
        .map(|d| {
            let name: &'static str = Box::leak(d.name.clone().into_boxed_str());
            let bytes: &'static [u8] = Box::leak(d.encode_to_vec().into_boxed_slice());
            (name, bytes)
        })
        .collect()
}

/// The ledger, hand-written, registered by its proto name from `table`.
fn registry_with_ledger(table: &[(&str, &[u8])]) -> Registry {
    let mut registry = Registry::new();
    registry
        .register::<Ledger>(
            table.descriptor("ledger").unwrap(),
            Upcaster::new("ledger-upcaster", "ledger"),
            handlers::<Ledger>(),
        )
        .unwrap();
    registry
}

fn record_command(cents: i64) -> crate::v1::CommandBook {
    command(
        cover("ledger", 1),
        pack(&ledger::Record {
            source_sequence: 0,
            cents,
        }),
    )
}

fn arg(coded: &CodedError, name: &str) -> String {
    coded.args.get(name).cloned().unwrap_or_default()
}

/// A hand-written component is found by the name its proto gives it, in
/// the generated table; a name the table does not hold, and bytes that are
/// no descriptor, are refused at registration, never at the first input.
#[test]
fn a_hand_written_component_is_found_by_its_proto_name() {
    let descriptor = ledger_descriptor(&[&recorded()], &[]);
    let table = generated(std::slice::from_ref(&descriptor));
    assert_eq!(table.descriptor("ledger"), Ok(descriptor));
    assert_eq!(
        table.descriptor("ledgr"),
        Err(Misconfigured::UnknownComponent {
            component: "ledgr".to_string()
        })
    );
    let broken: Vec<(&str, &[u8])> = vec![("ledger", &[0xff, 0xff])];
    assert!(
        matches!(
            broken.descriptor("ledger"),
            Err(Misconfigured::DescriptorUndecodable { ref component, .. }) if component == "ledger"
        ),
        "{:?}",
        broken.descriptor("ledger")
    );
}

/// A hand-written aggregate's events carry its descriptor's rules version
/// and the catalog lists it as the descriptor says: the build's declared
/// version is the proto's, not a constant written by hand.
#[test]
fn a_hand_written_aggregate_answers_under_its_descriptors_rules_version() {
    let table = generated(&[ledger_descriptor(&[&recorded()], &["toy.v1.ToyRefusal"])]);
    let registry = Arc::new(registry_with_ledger(&table));
    assert_eq!(
        registry.catalog().rules_version("ledger").as_deref(),
        Some(GENERATED)
    );
    let store = MemoryStore::new();
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    let Answer::Accepted(_) = kernel
        .handle::<Ledger, _>(&store, record_command(5), &at(1))
        .ready()
        .unwrap()
    else {
        panic!("accepted");
    };
    let pages = pages(&store, &cover("ledger", 1));
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[0].meta.as_ref().unwrap().rules_version, GENERATED);
}

/// The run-time backstop (decision 14.146): the ledger's Rust lists
/// Recorded among Record's emits, but its descriptor lists none, so
/// recording one is the component's bug, ANGZARR_REASON_UNDECLARED_EVENT,
/// and nothing is stored. What a hand-written component may emit is the
/// proto's to say.
#[test]
fn a_hand_written_aggregates_undeclared_event_is_refused_at_run_time() {
    let table = generated(&[ledger_descriptor(&[], &["toy.v1.ToyRefusal"])]);
    let registry = Arc::new(registry_with_ledger(&table));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let failure = kernel
        .handle::<Ledger, _>(&store, record_command(5), &at(1))
        .ready()
        .expect_err("an undeclared event fails the command");
    let coded = coded(&failure);
    assert_eq!(coded.key, AngzarrReason::UndeclaredEvent.as_str_name());
    assert_eq!(arg(coded, reason_args::EVENT_TYPE), recorded());
    assert!(pages(&store, &cover("ledger", 1)).is_empty());
}

/// The run-time backstop (decision 14.124): the ledger's handler refuses a
/// large amount with the toy refusal, which its descriptor does not
/// declare for Record: the component's bug,
/// ANGZARR_REASON_UNDECLARED_REFUSAL, never the caller's refusal.
#[test]
fn a_hand_written_aggregates_undeclared_refusal_is_refused_at_run_time() {
    let table = generated(&[ledger_descriptor(&[&recorded()], &[])]);
    let registry = Arc::new(registry_with_ledger(&table));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    ));
    let failure = kernel
        .handle::<Ledger, _>(&store, record_command(LEDGER_LIMIT + 1), &at(1))
        .ready()
        .expect_err("an undeclared refusal fails the command");
    assert_eq!(
        coded(&failure).key,
        AngzarrReason::UndeclaredRefusal.as_str_name()
    );
    assert!(pages(&store, &cover("ledger", 1)).is_empty());
}

/// A descriptor is the component's only when it names the aggregate the
/// Rust decodes and folds: one of another aggregate is refused at
/// registration, naming the component as it is registered (decision
/// 14.157), and nothing is half-registered.
#[test]
fn a_descriptor_of_another_aggregate_is_refused() {
    let mut registry = Registry::new();
    assert_eq!(
        registry
            .register::<Ledger>(
                account_descriptor(),
                Upcaster::new("ledger-upcaster", "ledger"),
                handlers::<Ledger>(),
            )
            .err(),
        Some(Misconfigured::DescriptorNotItsComponent {
            component: "ledger".to_string(),
            kind: "COMPONENT_KIND_AGGREGATE".to_string(),
        })
    );
    assert!(registry.catalog().aggregates().next().is_none());
}

/// Deposits to the ledger, written by hand as the router's table: its own
/// name, target and `sends` are wrong on purpose, so only its descriptor's
/// can make it run.
fn hand_built_bookkeeping() -> PolicyDispatch {
    PolicyDispatch::new("not-its-name")
        .sending([record()])
        .on_event(
            "elsewhere",
            &account::Deposited::full_name(),
            |event, page| {
                use crate::Payload as _;
                let crate::toys::AccountEvent::Deposited(cents) =
                    crate::toys::AccountEvent::from_any(event).expect("a deposit")
                else {
                    return Ok(Vec::new());
                };
                let record = ledger::Record {
                    source_sequence: page.sequence.sequence,
                    cents,
                };
                Ok(vec![angzarr_router::policy::command(
                    Some(ledger_root()),
                    pack(&record),
                )])
            },
        )
}

/// The account and the ledger, generated, and the hand-written policy
/// registered by its proto name from `table`.
fn registry_with_policy(table: &[(&str, &[u8])], name: &str) -> Registry {
    let mut registry = crate::toys::registry();
    registry
        .described_policy(table.descriptor(name).unwrap(), hand_built_bookkeeping())
        .unwrap();
    registry
}

fn deposit(cents: i64) -> crate::v1::CommandBook {
    command(cover("account", 1), pack(&account::cmd::Deposit { cents }))
}

fn open() -> crate::v1::CommandBook {
    command(cover("account", 1), pack(&account::cmd::Open {}))
}

/// A hand-written policy runs as its descriptor says: under its proto
/// name, on its descriptor's sources, sending to its descriptor's output
/// aggregate. The policy's own name, source and target, written in Rust,
/// are never read.
#[test]
fn a_hand_written_policy_runs_under_its_descriptors_name_sources_and_target() {
    let table = generated(&[policy_descriptor("bookkeeping", &[&record()])]);
    let registry = Arc::new(registry_with_policy(&table, "bookkeeping"));
    assert_eq!(
        registry.catalog().policy_names().collect::<Vec<_>>(),
        ["bookkeeping"]
    );
    let store = MemoryStore::new();
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    for (seconds, book) in [(1, open()), (2, deposit(7))] {
        kernel
            .handle::<Account, _>(&store, book, &at(seconds))
            .ready()
            .expect("handled, with its policy step");
    }
    let ledger = crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    let recorded = pages(&store, &ledger);
    assert_eq!(recorded.len(), 1, "the deposit is booked: {recorded:?}");
    let Some(crate::v1::event_meta::Causation::Command(cause)) = recorded[0]
        .meta
        .as_ref()
        .and_then(|meta| meta.causation.clone())
    else {
        panic!("the booking names its command");
    };
    let Some(crate::v1::command_cause::Provenance::Produced(produced)) = cause.provenance else {
        panic!("a policy's command is produced: {cause:?}");
    };
    assert_eq!(produced.component, "bookkeeping");
}

/// The run-time backstop (decision 14.126): the hand-written policy lists
/// Record among what it sends, but its descriptor does not, so its Record
/// is its bug, ANGZARR_REASON_UNDECLARED_OUTPUT, and nothing reaches the
/// ledger. What a hand-written policy may send is the proto's to say.
#[test]
fn a_hand_written_policys_undeclared_output_is_refused_at_run_time() {
    let table = generated(&[policy_descriptor(
        "bookkeeping",
        &["toy.ledger.v1.Reconcile"],
    )]);
    let registry = Arc::new(registry_with_policy(&table, "bookkeeping"));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let reports = crate::toys::Reports::new();
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .told(reports.told());
    kernel
        .handle::<Account, _>(&store, open(), &at(1))
        .ready()
        .unwrap();
    let handled = kernel
        .handle::<Account, _>(&store, deposit(7), &at(2))
        .ready();
    assert!(handled.is_ok(), "the call's own answer: {handled:?}");
    let failed = crate::toys::one_failure(&reports, "bookkeeping");
    let cause = &failed.cause;
    assert_eq!(
        coded_diagnostic::Diagnostic::code(cause),
        AngzarrReason::UndeclaredOutput.as_str_name(),
        "the policy step's bug: {failed:?}"
    );
    let args = coded_diagnostic::Diagnostic::args(cause);
    let arg = |name: &str| {
        (args.iter())
            .find_map(|(n, value)| match value {
                coded_diagnostic::Arg::Str(text) if *n == name => Some(text.clone()),
                _ => None,
            })
            .unwrap_or_default()
    };
    assert_eq!(arg(reason_args::COMPONENT), "bookkeeping");
    assert_eq!(arg(reason_args::OUTPUT_TYPE), record());
    let ledger = crate::v1::Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert!(pages(&store, &ledger).is_empty());
}

/// A projector written by hand as the router's handler, its own name
/// wrong on purpose; counting the books it is handed.
#[derive(Default)]
struct Counting(std::sync::Mutex<Vec<String>>);

impl ProjectorService for &'static Counting {
    fn project<'a>(
        &'a self,
        req: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let aggregate = (req.events.as_ref())
                .and_then(|book| book.cover.as_ref())
                .map(|cover| cover.aggregate.clone())
                .unwrap_or_default();
            self.0.lock().unwrap().push(aggregate);
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for &'static Counting {
    fn name(&self) -> &str {
        "not-its-name"
    }
}

/// A hand-written projector is named and sourced by its descriptor: it is
/// listed under its proto name and run for its descriptor's sources only.
#[test]
fn a_hand_written_projector_is_named_and_sourced_by_its_descriptor() {
    let table = generated(&[projector_descriptor("balances", &["account"])]);
    let counting: &'static Counting = Box::leak(Box::default());
    let mut registry = crate::toys::registry();
    registry
        .described_projector(table.descriptor("balances").unwrap(), counting)
        .unwrap();
    let registry = Arc::new(registry);
    assert_eq!(
        registry.catalog().projector_names().collect::<Vec<_>>(),
        ["balances"]
    );
    let store = MemoryStore::new();
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ));
    kernel
        .handle::<Account, _>(&store, open(), &at(1))
        .ready()
        .unwrap();
    kernel
        .handle::<Ledger, _>(&store, record_command(5), &at(2))
        .ready()
        .unwrap();
    assert_eq!(*counting.0.lock().unwrap(), ["account"]);
}

/// A descriptor of another kind than the component registered is refused:
/// an aggregate's descriptor describes no policy, and a policy's no
/// projector.
#[test]
fn a_descriptor_of_another_kind_is_refused() {
    let mut registry = crate::toys::registry();
    assert_eq!(
        registry
            .described_policy(account_descriptor(), hand_built_bookkeeping())
            .err(),
        Some(Misconfigured::DescriptorNoKind {
            component: "account".to_string(),
        })
    );
    let counting: &'static Counting = Box::leak(Box::default());
    assert_eq!(
        registry
            .described_projector(policy_descriptor("bookkeeping", &[]), counting)
            .err(),
        Some(Misconfigured::DescriptorNoKind {
            component: "bookkeeping".to_string(),
        })
    );
    assert!(registry.catalog().policy_names().next().is_none());
    assert!(registry.catalog().projector_names().next().is_none());
}
