//! Every answer is checked against what its component declares, always
//! (angzarr-project decision 14.146; `features/coordinator-contract/
//! answer_declarations.feature`): a command's or a fact's `emits` bounds
//! the events it records (empty means none), and a command's `refuses` its
//! refusals. An undeclared event is the component's bug, INTERNAL
//! `ANGZARR_REASON_UNDECLARED_EVENT`, and nothing of the answer is kept:
//! the store would keep it forever, where refusing it sacrifices the one
//! input. The answer's program version is compared first, so an answer from
//! another build is reported as that, never as an undeclared answer.
//!
//! The aggregate here is hand-written as the generated `CommandHandlerService`,
//! answering what each test scripts, against a descriptor each test writes
//! as angzarr-build would generate it.

use crate::Settings;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{self, HandleCall, HandleResponse, RecordCall, RecordResponse};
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
use crate::{Any, Failure, Kernel, KernelError, Registry};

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
const ENDED: &str = "io.angzarr.v1.StreamEnded";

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
    Refusal(&'static str),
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
        let events = match &self.answer {
            Scripted::Events(events) => events.iter().map(|e| any(e)).collect(),
            Scripted::Refusal(_) => Vec::new(),
        };
        // What it leaves the stream in, for a snapshot to be due with its end.
        let state = events
            .iter()
            .any(|event: &Any| event.type_url.ends_with(ENDED));
        cpb::Accepted {
            events,
            state: state.then(|| any("toy.order.v1.State")),
        }
    }
}

impl CommandHandlerService for &'static Order {
    fn handle<'a>(
        &'a self,
        _: &'a HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            let answer = match &self.answer {
                Scripted::Refusal(refusal) => cpb::handle_response::Answer::Refused(any(refusal)),
                Scripted::Events(_) => cpb::handle_response::Answer::Accepted(self.accepted()),
            };
            Ok(HandleResponse {
                answer: Some(answer),
                program_version: self.version.to_string(),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(RecordResponse {
                accepted: Some(self.accepted()),
                program_version: self.version.to_string(),
                serialization: None,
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
        program_version: REGISTERED.to_string(),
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

/// C-1089: a command answered with an event its emits does not list is the
/// component's bug: nothing of its answer is stored, and its caller is
/// answered the key.
#[test]
fn a_command_answered_with_an_event_its_emits_does_not_list_is_a_bug() {
    let order = Order::answering(Scripted::Events(vec![ITEM_ADDED, ORDER_CLOSED]), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let book = command(stream(), any(ADD_ITEM)).id(1);
    let failure = kernel
        .handle_any(&store, book, at(10))
        .ready()
        .expect_err("a failure");
    assert_undeclared_event(coded(&failure), "order", ADD_ITEM, ORDER_CLOSED);
    assert!(pages(&store, &stream()).is_empty(), "nothing is persisted");
    assert_eq!(
        crate::toys::letters(&store),
        [],
        "its caller has the answer"
    );
}

/// C-1090: a fact is held to its own emits, as a command is.
#[test]
fn a_fact_answered_with_an_event_its_emits_does_not_list_is_a_bug() {
    let order = Order::answering(Scripted::Events(vec![ORDER_CLOSED]), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let store = MemoryStore::new();
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let book = fact(stream(), any(PAYMENT_NOTED), "payment-1");
    let Err(failure) = kernel.record_any(&store, book, at(10)).ready() else {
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
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let book = fact(stream(), any(PAYMENT_NOTED), "payment-1");
    kernel
        .record_any(&store, book, at(10))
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
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let book = command(stream(), any(NOTE_SEEN)).id(1);
    kernel
        .handle_any(&store, book, at(10))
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
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let book = command(stream(), any(NOTE_SEEN)).id(1);
    let failure = kernel
        .handle_any(&store, book, at(10))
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
        let kernel = Kernel::new(Settings::new(registry.clone()));
        let book = command(stream(), any(CANCEL_ORDER)).id(1);
        let failure = kernel
            .handle_any(&store, book, at(10))
            .ready()
            .expect_err("a failure");
        match &failure {
            Failure::Kernel(KernelError::ProgramVersionMismatch {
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

/// What a kernel that saves a snapshot with every write makes of one input that
/// `order` answers with `events`, and what `store` holds after it.
fn answered_with(
    events: Vec<&'static str>,
    recorded: bool,
) -> (MemoryStore, Kernel, Option<CodedError>) {
    let order = Order::answering(Scripted::Events(events), REGISTERED);
    let registry = Arc::new(registry_of(order, aggregate_descriptor()));
    let every = crate::SnapshotPolicy::every(std::num::NonZeroU64::MIN);
    let kernel = Kernel::new(Settings::new(registry).snapshot_policy(every));
    let store = MemoryStore::new();
    let failure = match recorded {
        true => {
            let book = fact(stream(), any(PAYMENT_NOTED), "payment-1");
            kernel.record_any(&store, book, at(10)).ready().err()
        }
        false => {
            let book = command(stream(), any(ADD_ITEM)).id(1);
            kernel.handle_any(&store, book, at(10)).ready().err()
        }
    };
    (
        store,
        kernel,
        failure.map(|failure| coded(&failure).clone()),
    )
}

/// Why (C-1334): an aggregate ends its own stream by the last event of an
/// answer, a command's or a fact's, which no emits lists. It is kept as an end is,
/// apart from the aggregate's events, and with the cause and the version that the
/// others of its answer have. A snapshot due with it would hide it from whoever
/// reads on from there, and the stream would go on.
#[test]
fn the_last_event_of_an_answer_ends_the_stream() {
    let answers = [
        (vec![ITEM_ADDED, ENDED], false),
        (vec![PAYMENT_RECORDED, ENDED], true),
        (vec![ENDED], false),
    ];
    for (events, recorded) in answers {
        let own = events.len() - 1;
        let (store, kernel, failure) = answered_with(events, recorded);
        assert_eq!(failure, None);
        let pages = pages(&store, &stream());
        let (end, before) = pages.split_last().expect("events");
        assert_eq!(before.len(), own);
        assert!(!before.iter().any(crate::handle::ends::is));
        assert!(crate::handle::ends::is(end), "{end:?}");
        let meta = end.meta.as_ref().expect("its meta");
        assert_eq!(meta.program_version, REGISTERED);
        assert!(meta.causation.is_some() && meta.correlation_id.is_some());
        assert!(before.iter().all(|one| one.meta.as_ref() == Some(meta)));
        let snapshot = store.read_snapshot(sref(&stream())).ready();
        assert_eq!(snapshot.expect("read"), None, "none covers the end");

        let next = command(stream(), any(ADD_ITEM)).id(2);
        let refused = kernel.handle_any(&store, next, at(11)).ready();
        let refused = refused.expect_err("it is over");
        let over = AngzarrReason::StreamEnded.as_str_name();
        assert_eq!(coded(&refused).key, over);
    }
}

/// Why (C-1334, decision 14.177): what an aggregate answers after the end would
/// be an event of a stream that is over. Its bug: neither is recorded, and the
/// stream goes on.
#[test]
fn an_event_after_the_end_records_nothing() {
    for recorded in [false, true] {
        let (store, _, failure) = answered_with(vec![ENDED, ITEM_ADDED], recorded);
        let failure = failure.expect("refused");
        let not_last = AngzarrReason::TerminalEventNotLast.as_str_name();
        assert_eq!((failure.code, &*failure.key), (Code::Internal, not_last));
        assert_eq!(arg(&failure, reason_args::COMPONENT), "order");
        assert_eq!(arg(&failure, reason_args::EVENT_TYPE), ENDED);
        assert_eq!(pages(&store, &stream()), []);
    }
}
