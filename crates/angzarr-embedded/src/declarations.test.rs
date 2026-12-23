//! Every answer is checked against what its component declares, always
//! (angzarr-project decision 14.146; `features/coordinator-contract/
//! answer_declarations.feature`): a command's or a fact's `emits` bounds
//! the events it records (empty means none), and a command's `refuses` its
//! refusals. An undeclared event is the component's bug, INTERNAL
//! `ANGZARR_REASON_UNDECLARED_EVENT`, and nothing of the answer is kept:
//! the store would keep it forever, where refusing it sacrifices the one
//! input. The answer's rules version is compared first, so an answer from
//! another build is reported as that, never as an undeclared answer.
//!
//! The aggregate here is hand-written as the generated `CommandHandlerService`,
//! answering what each test scripts, against a descriptor each test writes
//! as angzarr-build would generate it.

use crate::Settings;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{self, HandleRequest, HandleResponse, RecordRequest, RecordResponse};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use std::sync::Arc;

use crate::toys::prelude::*;
use crate::toys::{at, coded, command, cover, fact, Edit};
use crate::v1::{
    component_descriptor, reason_args, AggregateDescriptor, AngzarrReason, CommandDescriptor,
    ComponentDescriptor, Cover, FactDescriptor, StateDescriptor,
};
use crate::{Any, Failure, Kernel, KernelError, MemoryDeadLetters, Registry};

const ADD_ITEM: &str = "toy.order.v1.AddItem";
const NOTE_SEEN: &str = "toy.order.v1.NoteSeen";
const CANCEL_ORDER: &str = "toy.order.v1.CancelOrder";
const PAYMENT_NOTED: &str = "toy.order.v1.PaymentNoted";
const ITEM_ADDED: &str = "toy.order.v1.ItemAdded";
const ORDER_CLOSED: &str = "toy.order.v1.OrderClosed";
const ORDER_CANCELLED: &str = "toy.order.v1.OrderCancelled";
const PAYMENT_RECORDED: &str = "toy.order.v1.PaymentRecorded";
const ORDER_UNKNOWN: &str = "toy.order.v1.OrderUnknown";
const ORDER_LOCKED: &str = "toy.order.v1.OrderLocked";
const REGISTERED: &str = "1.4.2+build.7";

fn any(full_name: &str) -> Any {
    Any {
        type_url: format!("type.googleapis.com/{full_name}"),
        value: Default::default(),
    }
}

/// What the scripted handler answers every input with.
#[derive(Clone)]
enum Scripted {
    Events(Vec<&'static str>),
    /// Its declared event, and a command sent beside it.
    Sends(&'static str),
    Refusal(&'static str),
    /// Its declared event, naming the sequence that caused it.
    Caused(u64),
}

/// The `order` aggregate, hand-written: every input
/// answered as scripted, reporting `version`.
struct Order {
    answer: Scripted,
    version: &'static str,
}

impl Order {
    fn answering(answer: Scripted, version: &'static str) -> &'static Order {
        Box::leak(Box::new(Order { answer, version }))
    }

    fn accepted(&self) -> cpb::Accepted {
        let (events, outputs) = match &self.answer {
            Scripted::Events(events) => (events.iter().map(|e| any(e)).collect(), Vec::new()),
            Scripted::Sends(sent) => (
                vec![any(ITEM_ADDED)],
                vec![cpb::Output {
                    cover: Some(crate::v1::Cover {
                        root: Some(crate::toys::root(2)),
                        ..Default::default()
                    }),
                    body: Some(cpb::output::Body::Command(any(sent))),
                    cause: None,
                    expected_sequence: None,
                }],
            ),
            Scripted::Refusal(_) => (Vec::new(), Vec::new()),
            Scripted::Caused(_) => (vec![any(ITEM_ADDED)], Vec::new()),
        };
        let causes = match &self.answer {
            Scripted::Caused(at) => vec![crate::v1::Sequence::at(*at)],
            _ => Vec::new(),
        };
        cpb::Accepted {
            events,
            state: None,
            outputs,
            causes,
        }
    }
}

impl CommandHandlerService for &'static Order {
    fn handle<'a>(
        &'a self,
        _: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            let answer = match &self.answer {
                Scripted::Refusal(refusal) => cpb::handle_response::Answer::Refused(any(refusal)),
                Scripted::Events(_) | Scripted::Sends(_) | Scripted::Caused(_) => {
                    cpb::handle_response::Answer::Accepted(self.accepted())
                }
            };
            Ok(HandleResponse {
                answer: Some(answer),
                rules_version: self.version.to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(RecordResponse {
                accepted: Some(self.accepted()),
                rules_version: self.version.to_string(),
            })
        })
    }
}

fn names(types: &[&str]) -> Vec<String> {
    types.iter().map(|t| t.to_string()).collect()
}

/// The order aggregate's descriptor, as angzarr-build generates it:
/// AddItem emits ItemAdded; NoteSeen emits nothing; CancelOrder emits
/// OrderCancelled and refuses OrderUnknown; the fact PaymentNoted emits
/// PaymentRecorded.
fn aggregate_descriptor() -> ComponentDescriptor {
    let command = |type_name: &str, emits: &[&str], refuses: &[&str]| CommandDescriptor {
        type_name: type_name.to_string(),
        emits: names(emits),
        refuses: names(refuses),
        ..CommandDescriptor::default()
    };
    ComponentDescriptor {
        name: "order".to_string(),
        rules_version: REGISTERED.to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "order".to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.order.v1.State".to_string(),
            }),
            commands: vec![
                command(ADD_ITEM, &[ITEM_ADDED], &[]),
                command(NOTE_SEEN, &[], &[]),
                command(CANCEL_ORDER, &[ORDER_CANCELLED], &[ORDER_UNKNOWN]),
            ],
            facts: vec![FactDescriptor {
                type_name: PAYMENT_NOTED.to_string(),
                emits: names(&[PAYMENT_RECORDED]),
                ..FactDescriptor::default()
            }],
            ..AggregateDescriptor::default()
        })),
    }
}

fn registry_of(order: &'static Order, descriptor: ComponentDescriptor) -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler("order", order, descriptor)
        .unwrap();
    registry
}

fn stream() -> Cover {
    cover("order", 1)
}

fn arg(coded: &CodedError, name: &str) -> String {
    coded.args.get(name).cloned().unwrap_or_default()
}

/// `coded` is INTERNAL UNDECLARED_EVENT naming `component`, `input` and
/// `event`.
#[track_caller]
fn assert_undeclared_event(coded: &CodedError, component: &str, input: &str, event: &str) {
    assert_eq!(coded.key, AngzarrReason::UndeclaredEvent.as_str_name());
    assert_eq!(coded.code, Code::Internal);
    assert_eq!(arg(coded, reason_args::COMPONENT), component);
    assert_eq!(arg(coded, reason_args::INPUT_TYPE), input);
    assert_eq!(arg(coded, reason_args::EVENT_TYPE), event);
}

/// Decision 14.168: `Accepted.outputs` is a process manager's only. An
/// aggregate has no sends, so an output it answers is its bug, INTERNAL
/// UNDECLARED_OUTPUT naming it and the output's type, and nothing of its
/// answer is stored. Guards an aggregate's output being dropped silently
/// (or sent) instead.
#[test]
fn an_aggregate_answered_with_an_output_is_a_bug() {
    let order = Order::answering(Scripted::Sends(CANCEL_ORDER), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = command(stream(), any(ADD_ITEM)).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("a failure");
    let coded = coded(&failure);
    assert_eq!(coded.key, AngzarrReason::UndeclaredOutput.as_str_name());
    assert_eq!(coded.code, Code::Internal);
    assert_eq!(arg(coded, reason_args::COMPONENT), "order");
    assert_eq!(arg(coded, reason_args::OUTPUT_TYPE), CANCEL_ORDER);
    assert!(pages(&store, &stream()).is_empty(), "nothing is persisted");
}

/// C-1448: `Accepted.causes` is a process manager's only: an aggregate's
/// events are caused by the command it was handed. One naming a cause is
/// its bug, INTERNAL CAUSE_NOT_IN_BOOK naming it, the stream and sequence
/// empty (it was handed no book), and nothing of its answer is stored.
/// Guards the cause dropped silently, its author believing it recorded.
#[test]
fn an_aggregates_event_naming_a_cause_is_a_bug() {
    let order = Order::answering(Scripted::Caused(0), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = command(stream(), any(ADD_ITEM)).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("a failure");
    let coded = coded(&failure);
    assert_eq!(coded.key, AngzarrReason::CauseNotInBook.as_str_name());
    assert_eq!(coded.code, Code::Internal);
    assert_eq!(arg(coded, reason_args::COMPONENT), "order");
    assert_eq!(arg(coded, reason_args::STREAM), "");
    assert_eq!(arg(coded, reason_args::SEQUENCE), "");
    assert!(pages(&store, &stream()).is_empty(), "nothing is persisted");
}

/// C-1089: a command answered with an event its emits does not list is the
/// component's bug: nothing of its answer is stored, and the command,
/// which no caller awaits here, is dead-lettered with the key.
#[test]
fn a_command_answered_with_an_event_its_emits_does_not_list_is_a_bug() {
    let order = Order::answering(Scripted::Events(vec![ITEM_ADDED, ORDER_CLOSED]), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = command(stream(), any(ADD_ITEM)).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("a failure");
    assert_undeclared_event(coded(&failure), "order", ADD_ITEM, ORDER_CLOSED);
    assert!(pages(&store, &stream()).is_empty(), "nothing is persisted");
    let letters = log.letters();
    assert_eq!(letters.len(), 1, "dead-lettered: {letters:?}");
    assert!(
        crate::dead_letter_line(&letters[0]).contains(AngzarrReason::UndeclaredEvent.as_str_name()),
        "{letters:?}"
    );
}

/// C-1090: a fact is held to its own emits, as a command is.
#[test]
fn a_fact_answered_with_an_event_its_emits_does_not_list_is_a_bug() {
    let order = Order::answering(Scripted::Events(vec![ORDER_CLOSED]), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = fact(stream(), any(PAYMENT_NOTED), "payment-1");
    let Err(failure) = kernel.record_any(&store, book, &at(10)).ready() else {
        panic!("a failure, not a recorded fact");
    };
    assert_undeclared_event(coded(&failure), "order", PAYMENT_NOTED, ORDER_CLOSED);
    assert!(pages(&store, &stream()).is_empty(), "nothing is persisted");
}

/// The fact's declared events are recorded: the check holds a fact to its
/// emits, not to nothing.
#[test]
fn a_fact_answered_with_the_events_its_emits_lists_is_recorded() {
    let order = Order::answering(Scripted::Events(vec![PAYMENT_RECORDED]), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = fact(stream(), any(PAYMENT_NOTED), "payment-1");
    kernel
        .record_any(&store, book, &at(10))
        .ready()
        .expect("accepted");
    assert_eq!(pages(&store, &stream()).len(), 1);
}

/// C-1091: an empty emits means the input records no events, never "any of
/// the aggregate's events": answered with none, it is accepted.
#[test]
fn an_empty_emits_accepts_an_answer_of_no_events() {
    let order = Order::answering(Scripted::Events(Vec::new()), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = command(stream(), any(NOTE_SEEN)).id(1);
    kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect("accepted");
    assert!(pages(&store, &stream()).is_empty());
}

/// C-1091: an empty emits refuses any event, even one another command of
/// the aggregate declares.
#[test]
fn an_empty_emits_refuses_any_event_as_undeclared() {
    let order = Order::answering(Scripted::Events(vec![ITEM_ADDED]), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
    let book = command(stream(), any(NOTE_SEEN)).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("a failure");
    assert_undeclared_event(coded(&failure), "order", NOTE_SEEN, ITEM_ADDED);
    assert!(pages(&store, &stream()).is_empty());
}

/// C-1093: an answer from another build is judged by its version first:
/// the declarations belong to the registered build, so the true cause is a
/// version mismatch, never an undeclared refusal or event.
#[test]
fn an_answer_from_another_build_is_a_version_mismatch_not_an_undeclared_answer() {
    for answer in [
        Scripted::Refusal(ORDER_LOCKED),
        Scripted::Events(vec!["toy.order.v1.OrderArchived"]),
    ] {
        let order = Order::answering(answer, "1.5.0+build.9");
        let registry = Arc::new(registry_of(order, aggregate_descriptor()));
        let store = MemoryStore::new();
        let log = Arc::new(MemoryDeadLetters::new());
        let kernel = Kernel::new(Settings::new(registry.clone()).log_with(log.clone()));
        let book = command(stream(), any(CANCEL_ORDER)).id(1);
        let failure = kernel
            .handle_any(&store, book, &at(10))
            .ready()
            .expect_err("a failure");
        match &failure {
            Failure::Kernel(KernelError::RulesVersionMismatch {
                registered,
                reported,
                ..
            }) => {
                assert_eq!(registered, REGISTERED);
                assert_eq!(reported, "1.5.0+build.9");
            }
            other => panic!("a version mismatch, not {other:?}"),
        }
        assert!(pages(&store, &stream()).is_empty());
    }
}
