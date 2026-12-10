//! Every answer is checked against what its component declares, always
//! (angzarr-project decision 14.146; `features/coordinator-contract/
//! answer_declarations.feature`): a command's or a fact's `emits` bounds
//! the events it records (empty means none), a process manager's own
//! events what it records on its own stream, and a command's `refuses` its
//! refusals. An undeclared event is the component's bug, INTERNAL
//! `ANGZARR_REASON_UNDECLARED_EVENT`, and nothing of the answer is kept:
//! the store would keep it forever, where refusing it sacrifices the one
//! input. The answer's rules version is compared first, so an answer from
//! another build is reported as that, never as an undeclared answer.
//!
//! The aggregate here is hand-written as the router's `CommandHandler`,
//! answering what each test scripts, against a descriptor each test writes
//! as angzarr-build would generate it.

use std::sync::Mutex;

use angzarr_router::cpb::{self, HandleRequest, HandleResponse, RecordRequest, RecordResponse};
use angzarr_router::error::{CodedError, GrpcCode};
use angzarr_router::router::CommandHandler;

use crate::toys::prelude::*;
use crate::toys::{at, command, cover, fact, Edit};
use crate::v1::{
    component_descriptor, reason_args, AggregateDescriptor, AngzarrReason, CommandDescriptor,
    ComponentDescriptor, Cover, FactDescriptor, ProcessManagerDescriptor, StateDescriptor,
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
        value: Vec::new(),
    }
}

/// What the scripted handler answers every input with.
#[derive(Clone)]
enum Scripted {
    Events(Vec<&'static str>),
    Refusal(&'static str),
}

/// The `order` aggregate (or process manager), hand-written: every input
/// answered as scripted, reporting `version`.
struct Order {
    answer: Scripted,
    version: &'static str,
    delivered: Mutex<usize>,
}

impl Order {
    fn answering(answer: Scripted, version: &'static str) -> &'static Order {
        Box::leak(Box::new(Order {
            answer,
            version,
            delivered: Mutex::new(0),
        }))
    }

    fn delivered(&self) -> usize {
        *self.delivered.lock().unwrap()
    }

    fn accepted(&self) -> cpb::Accepted {
        let events = match &self.answer {
            Scripted::Events(events) => events.iter().map(|e| any(e)).collect(),
            Scripted::Refusal(_) => Vec::new(),
        };
        cpb::Accepted {
            events,
            state: None,
        }
    }
}

impl CommandHandler for &'static Order {
    fn name(&self) -> &str {
        "order"
    }

    fn command_types(&self) -> Vec<String> {
        [ADD_ITEM, NOTE_SEEN, CANCEL_ORDER]
            .iter()
            .map(|t| t.to_string())
            .collect()
    }

    async fn handle(&self, _: &HandleRequest) -> Result<HandleResponse, CodedError> {
        *self.delivered.lock().unwrap() += 1;
        let answer = match &self.answer {
            Scripted::Refusal(refusal) => cpb::handle_response::Answer::Refused(any(refusal)),
            Scripted::Events(_) => cpb::handle_response::Answer::Accepted(self.accepted()),
        };
        Ok(HandleResponse {
            answer: Some(answer),
            rules_version: self.version.to_string(),
        })
    }

    async fn record(&self, _: &RecordRequest) -> Result<RecordResponse, CodedError> {
        *self.delivered.lock().unwrap() += 1;
        Ok(RecordResponse {
            accepted: Some(self.accepted()),
            rules_version: self.version.to_string(),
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

/// The order aggregate as a process manager whose own events are
/// ItemAdded and OrderClosed, started by AddItem.
fn process_manager_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "pmg-order".to_string(),
        rules_version: REGISTERED.to_string(),
        kind: Some(component_descriptor::Kind::ProcessManager(
            ProcessManagerDescriptor {
                aggregate: "order".to_string(),
                state: Some(StateDescriptor {
                    type_name: "toy.order.v1.State".to_string(),
                }),
                starting_types: names(&[ADD_ITEM]),
                events: names(&[ITEM_ADDED, ORDER_CLOSED]),
                ..ProcessManagerDescriptor::default()
            },
        )),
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

/// The coded error `failure` answered, if it is the kernel's router-shaped
/// one.
#[track_caller]
fn coded<R: std::fmt::Debug>(failure: &Failure<R>) -> &CodedError {
    match failure {
        Failure::Kernel(KernelError::Router(coded)) => coded,
        other => panic!("a coded kernel failure, not {other:?}"),
    }
}

fn arg(coded: &CodedError, name: &str) -> String {
    coded.extras.get(name).cloned().unwrap_or_default()
}

/// `coded` is INTERNAL UNDECLARED_EVENT naming `component`, `input` and
/// `event`.
#[track_caller]
fn assert_undeclared_event(coded: &CodedError, component: &str, input: &str, event: &str) {
    assert_eq!(coded.code, AngzarrReason::UndeclaredEvent.as_str_name());
    assert_eq!(coded.grpc, GrpcCode::Internal);
    assert_eq!(arg(coded, reason_args::COMPONENT), component);
    assert_eq!(arg(coded, reason_args::INPUT_TYPE), input);
    assert_eq!(arg(coded, reason_args::EVENT_TYPE), event);
}

/// C-1089: a command answered with an event its emits does not list is the
/// component's bug: nothing of its answer is stored, and the command,
/// which no caller awaits here, is dead-lettered with the key.
#[test]
fn a_command_answered_with_an_event_its_emits_does_not_list_is_a_bug() {
    let order = Order::answering(Scripted::Events(vec![ITEM_ADDED, ORDER_CLOSED]), REGISTERED);
    let registry = registry_of(order, aggregate_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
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
    let registry = registry_of(order, aggregate_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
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
    let registry = registry_of(order, aggregate_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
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
    let registry = registry_of(order, aggregate_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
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
    let registry = registry_of(order, aggregate_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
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
        let registry = registry_of(order, aggregate_descriptor());
        let store = MemoryStore::new();
        let log = MemoryDeadLetters::new();
        let kernel = Kernel::new(&registry).log_with(&log);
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

/// A process manager's own events (its descriptor's `events`, the events
/// it folds) bound what it records on its own stream: another is its bug.
#[test]
fn a_process_manager_answered_with_an_event_of_its_own_it_does_not_declare_is_a_bug() {
    let order = Order::answering(
        Scripted::Events(vec![ITEM_ADDED, ORDER_CANCELLED]),
        REGISTERED,
    );
    let registry = registry_of(order, process_manager_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
    let book = command(stream(), any(ADD_ITEM)).id(1);
    let failure = kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect_err("a failure");
    assert_undeclared_event(coded(&failure), "pmg-order", ADD_ITEM, ORDER_CANCELLED);
    assert!(pages(&store, &stream()).is_empty());
    assert_eq!(order.delivered(), 1);
}

/// The process manager's declared events are recorded.
#[test]
fn a_process_manager_answered_with_its_own_events_records_them() {
    let order = Order::answering(Scripted::Events(vec![ITEM_ADDED, ORDER_CLOSED]), REGISTERED);
    let registry = registry_of(order, process_manager_descriptor());
    let store = MemoryStore::new();
    let log = MemoryDeadLetters::new();
    let kernel = Kernel::new(&registry).log_with(&log);
    let book = command(stream(), any(ADD_ITEM)).id(1);
    kernel
        .handle_any(&store, book, &at(10))
        .ready()
        .expect("accepted");
    assert_eq!(pages(&store, &stream()).len(), 2);
}
