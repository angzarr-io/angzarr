//! What an application answers as a coordinator: a kernel failure keyed as the
//! coordinators key it, by its caller's deadline, with nothing encoded.

use std::cell::RefCell;
use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::angzarr_coordinator_base::{flat_args, Code, Refusal};
use angzarr_embedded::angzarr_ports::{store_error_samples, BoxFuture, Cause, StoreError};
use angzarr_embedded::angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::{
    component_descriptor, AggregateDescriptor, CommandBook, CommandDescriptor, ComponentDescriptor,
    Cover, DeliveryOutcome, EventDescriptor, FactDescriptor, FactOrigin, ReferenceBook, Sequence,
    StateDescriptor, Uuid,
};
use angzarr_embedded::{
    Any, CodedError, CommandBookExt as _, CommandHandlerCoordinatorService, Deadline, KernelError,
    Recovery, ReferenceBookExt as _, Registry, Time, UnixTime,
};
use angzarr_proto_transport_distributed::v1::{
    command_result, HandleSyncRequest, RecordSyncRequest,
};

use crate::App;

/// Why: one store failure reaches a client by two ways, through the edge
/// that reads the store itself and through the kernel, whose write the store
/// refused. A client that keys on the answer must meet one key, one status
/// and one set of args for one failure, whichever way it came, so every
/// store error is answered alike by both.
#[test]
fn a_store_failure_is_answered_alike_by_the_kernel_and_by_the_edge() {
    let mut apart = Vec::new();
    for error in store_error_samples() {
        let edge = error.coded();
        let kernel = KernelError::Store(error.clone());
        for by_kernel in [kernel.as_coded(), Some(super::coded(&kernel))] {
            if by_kernel.as_ref() != Some(&edge) {
                apart.push(format!("kernel {by_kernel:?}\n    edge   {edge:?}"));
            }
        }
    }
    assert!(
        apart.is_empty(),
        "answered apart:\n  {}",
        apart.join("\n  ")
    );
}

/// Why: a store that could not answer is the spec's
/// `ANGZARR_REASON_STORE_UNAVAILABLE`, UNAVAILABLE, so the caller retries.
#[test]
fn a_store_unavailable_is_the_spec_key_unavailable() {
    let store = StoreError::transient(Cause::new("disk-gone", []));
    let answered = super::coded(&KernelError::Store(store));
    assert_eq!(answered.code, Code::Unavailable);
    assert_eq!(answered.key, "ANGZARR_REASON_STORE_UNAVAILABLE");
}

/// Why: a failure the kernel answers under a spec key goes out under that
/// key, its args and its status, as the kernel's own callers see it.
#[test]
fn a_spec_keyed_kernel_failure_keeps_its_key_args_and_status() {
    let error = KernelError::RetryCapExhausted {
        stream: Box::new(Cover::default()),
        attempts: 10,
        cap: 10,
    };
    let router = error.as_coded().expect("spec-keyed");
    let answered = super::coded(&error);
    assert_eq!(answered, router);
}

/// Why: any other kernel failure keeps its own code and args, under the
/// status its recovery names.
#[test]
fn any_other_kernel_failure_is_its_own_code_under_its_recovery() {
    let error = KernelError::Unreadable {
        stream: Box::new(Cover {
            aggregate: "player".to_string(),
            ..Default::default()
        }),
        sequence: 3,
        reason: angzarr_embedded::coded_diagnostic::Report::new("toy-unread".to_string()),
    };
    assert!(error.as_coded().is_none(), "the case is not spec-keyed");
    assert_eq!(error.recovery(), Recovery::Bug);
    let answered = super::coded(&error);
    assert_eq!(answered.code, Code::Internal);
    assert_eq!(answered.key, coded_diagnostic_code(&error));
    let args: std::collections::BTreeMap<_, _> = flat_args(&error).into_iter().collect();
    assert_eq!(answered.args, args);
}

fn coded_diagnostic_code(error: &KernelError) -> String {
    angzarr_embedded::coded_diagnostic::Diagnostic::code(error).to_string()
}

thread_local! {
    /// The payloads made here that were encoded, by name.
    static ENCODED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

fn encoded() -> Vec<String> {
    ENCODED.with(|encoded| encoded.borrow().clone())
}

/// A payload of type `name`, held as an object, whose encoding is kept count of.
fn payload(name: &str) -> Any {
    let type_url = format!("/test.desk.v1.{name}");
    angzarr_proto::payload::made(type_url, name.to_string(), None, |name| {
        ENCODED.with(|encoded| encoded.borrow_mut().push(name.clone()));
        Vec::new().into()
    })
}

/// A desk: it takes `Ask` and `Told`, refuses `Beg` with `No`, and never answers
/// `Wait` or `Waited`.
struct Desk;

impl CommandHandlerService for Desk {
    fn handle<'a>(
        &'a self,
        request: &'a cpb::HandleRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        let page = request.command.as_ref().and_then(|book| book.page.as_ref());
        let asked = page.and_then(|page| page.payload.as_ref()).expect("one");
        let answer = match &*asked.type_url {
            "/test.desk.v1.Ask" => cpb::handle_response::Answer::Accepted(answered()),
            "/test.desk.v1.Beg" => cpb::handle_response::Answer::Refused(payload("No")),
            _ => return Box::pin(std::future::pending()),
        };
        Box::pin(std::future::ready(Ok(cpb::HandleResponse {
            answer: Some(answer),
            rules_version: "desk-1".to_string(),
        })))
    }

    fn record<'a>(
        &'a self,
        request: &'a cpb::RecordRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        let page = request.fact.as_ref().and_then(|book| book.page.as_ref());
        let told = page.and_then(|page| page.payload.as_ref()).expect("one");
        if told.type_url != "/test.desk.v1.Told" {
            return Box::pin(std::future::pending());
        }
        Box::pin(std::future::ready(Ok(cpb::RecordResponse {
            accepted: Some(answered()),
            rules_version: "desk-1".to_string(),
        })))
    }
}

fn answered() -> cpb::Accepted {
    cpb::Accepted {
        events: vec![payload("Said")],
        state: None,
    }
}

fn desk() -> ComponentDescriptor {
    let command = |name: &str, refuses: &[&str]| CommandDescriptor {
        type_name: format!("test.desk.v1.{name}"),
        emits: vec!["test.desk.v1.Said".to_string()],
        refuses: refuses.iter().map(|no| no.to_string()).collect(),
        ..CommandDescriptor::default()
    };
    let fact = |name: &str| FactDescriptor {
        type_name: format!("test.desk.v1.{name}"),
        emits: vec!["test.desk.v1.Said".to_string()],
        ..FactDescriptor::default()
    };
    ComponentDescriptor {
        name: "desk".to_string(),
        rules_version: "desk-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "desk".to_string(),
            state: Some(StateDescriptor {
                type_name: "test.desk.v1.State".to_string(),
            }),
            commands: vec![
                command("Ask", &[]),
                command("Beg", &["test.desk.v1.No"]),
                command("Wait", &[]),
            ],
            events: vec![EventDescriptor {
                type_name: "test.desk.v1.Said".to_string(),
                commutes_with: Vec::new(),
            }],
            facts: vec![fact("Told"), fact("Waited")],
        })),
    }
}

/// How long the calls here are waited for.
const LIMIT: Duration = Duration::from_secs(7);

/// A time that stands, on which [`LIMIT`] alone is over as soon as asked for.
struct Hurried;

impl Time for Hurried {
    fn sleep(&self, span: Duration) -> BoxFuture<'_, ()> {
        match span == LIMIT {
            true => Box::pin(std::future::ready(())),
            false => Box::pin(std::future::pending()),
        }
    }

    fn now(&self) -> UnixTime {
        UnixTime::from_since_epoch(Duration::from_secs(1_000))
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// The desk's application on `store`, as its coordinator.
async fn coordinator(store: MemoryStore) -> impl CommandHandlerCoordinatorService {
    let mut registry = Registry::new();
    registry.command_handler("desk", Desk, desk()).unwrap();
    let app = App::builder(Arc::new(store), registry, Hurried)
        .spawn_on(crate::counted::current())
        .start();
    app.await.expect("the app starts")
}

fn stream() -> Cover {
    Cover {
        aggregate: "desk".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    }
}

fn command(name: &str, id: u8) -> CommandBook {
    CommandBook::command(stream(), payload(name)).with_id(Uuid::from_bytes([id; 16]))
}

fn fact(name: &str) -> ReferenceBook {
    let origin = FactOrigin {
        external_id: name.to_string(),
        ..FactOrigin::default()
    };
    ReferenceBook::fact(stream(), payload(name), origin)
}

/// Why: a client in the same program hands on the objects that it made, and is
/// handed those of its answer: a program that is one is not made to pay for a
/// network that it does not have. Its events are encoded once each, for the store,
/// as they are decided.
#[tokio::test]
async fn nothing_is_encoded_inside_one_program() {
    let app = coordinator(MemoryStore::new()).await;
    let asked = app.handle(&command("Ask", 1), Deadline::NONE).await;
    let begged = app.handle(&command("Beg", 2), Deadline::NONE).await;
    let told = app.record(&fact("Told"), Deadline::NONE).await.unwrap();
    let Some(command_result::Answer::Accepted(accepted)) = asked.unwrap().answer else {
        panic!("it takes Ask")
    };
    for (accepted, sequence) in [(accepted, 0), (told, 1)] {
        assert_eq!(accepted.delivery(), DeliveryOutcome::Applied);
        let events = accepted.events.expect("the desk's");
        assert_eq!(events.cover, Some(stream()));
        let [page] = &events.pages[..] else {
            panic!("one event: {events:?}")
        };
        assert_eq!(page.sequence, Some(Sequence::at(sequence)));
    }
    let Some(command_result::Answer::Refused(no)) = begged.unwrap().answer else {
        panic!("it refuses Beg")
    };
    assert_eq!(no.type_url, "/test.desk.v1.No");
    assert_eq!(encoded(), ["Said", "Said"]);
    let _: &[u8] = &no.value;
    assert_eq!(encoded(), ["Said", "Said", "No"], "each is kept count of");
}

/// Why: a caller in the same program waits as long as it said, on its host's
/// time, and is told when that was over, as one of another program is: whichever
/// call it made. What does not wait for its limit is answered.
#[tokio::test]
async fn a_call_is_answered_by_its_deadline() {
    let store = MemoryStore::new();
    let app = coordinator(store.clone()).await;
    let limit = Deadline::within(LIMIT);
    let handlers = || vec!["nobody".to_string()];
    let handled = HandleSyncRequest {
        command: Some(command("Wait", 2)),
        handlers: handlers(),
    };
    let recorded = RecordSyncRequest {
        fact: Some(fact("Waited")),
        handlers: handlers(),
    };
    let silent = [
        app.handle(&command("Wait", 1), limit).await.map(drop),
        app.record(&fact("Waited"), limit).await.map(drop),
    ];
    let over = CodedError::deadline_passed(UnixTime::from_since_epoch(Duration::from_secs(1_007)));
    for answer in silent {
        assert_eq!(answer.unwrap_err(), over);
    }
    // Named wrongly, a call that waits for a handler is refused at once.
    let named = [
        app.handle_sync(&handled, limit).await.map(drop),
        app.record_sync(&recorded, limit).await.map(drop),
    ];
    for answer in named {
        let error = answer.unwrap_err();
        assert_eq!(error.key, "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED");
    }
    let later = Deadline::within(LIMIT * 2);
    let asked = app.handle(&command("Ask", 3), later).await;
    assert!(asked.unwrap().answer.is_some());
}
