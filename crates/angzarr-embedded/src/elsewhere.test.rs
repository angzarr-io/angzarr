//! The routing seam: an aggregate the
//! registry routes to a coordinator elsewhere ([`Registry::remote`]) is
//! handled there, for the application's own command and for a policy's
//! step alike, and its answer comes back as a local aggregate's would.
//!
//! The coordinator here is a fake [`CommandHandlerCoordinatorService`]: it records every
//! command (`Handle`) and fact (`Record`) it is handed and answers with
//! what the test gave it.

use crate::toys::Declares as _;
use crate::Remote;
use crate::Settings;
use angzarr_proto::time::TimeLimit;
use std::sync::{Arc, Mutex};

use angzarr_proto_transport_distributed::v1 as wire;
use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{
    self, HandleRequest, HandleResponse, ProjectRequest, ProjectResponse, RecordRequest,
    RecordResponse,
};
use angzarr_router::error::CodedError;
use angzarr_router::policy::PolicyDispatch;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use super::*;
use crate::toys::prelude::*;
use crate::toys::{at, command, command_id, cover, Edit};
use crate::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    ComponentDescriptor, DeliveryOutcome, EventBook, EventPage, ReferenceBook, Sequence,
    StateDescriptor, Uuid,
};
use crate::{
    pack, Answer, Any, Failure, Handled, Kernel, KernelError, Malformed, Misconfigured, Registry,
};
use coded_diagnostic::Diagnostic;

fn any(type_url: &str) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: Default::default(),
    }
}

/// What the fake coordinator answers.
#[derive(Clone)]
enum Reply {
    /// Accepted, with these events and this outcome.
    Events(DeliveryOutcome, Vec<Any>),
    /// Accepted, with this outcome, and its events left out on the way.
    Without(DeliveryOutcome),
    /// Neither accepted nor refused.
    Neither,
    /// Refused, with this typed refusal (`Handle`'s refused arm).
    Refused(Any),
    /// An error status, as the router carries one.
    Failed(CodedError),
}

/// A coordinator elsewhere, owning the `bank` aggregate: every command and
/// fact it is handed, in order, and one answer for all of them.
#[derive(Clone)]
struct FakeCoordinator {
    handed: Arc<Mutex<Vec<CommandBook>>>,
    recorded: Arc<Mutex<Vec<ReferenceBook>>>,
    reply: Reply,
}

impl FakeCoordinator {
    fn answering(reply: Reply) -> FakeCoordinator {
        FakeCoordinator {
            handed: Arc::default(),
            recorded: Arc::default(),
            reply,
        }
    }

    /// The commands handed by `Handle`.
    fn handed(&self) -> Vec<CommandBook> {
        self.handed.lock().unwrap().clone()
    }

    /// The facts handed by `Record`.
    fn recorded(&self) -> Vec<ReferenceBook> {
        self.recorded.lock().unwrap().clone()
    }

    /// The test's answer, for a call on `cover`.
    fn reply(&self, cover: Option<&crate::v1::Cover>) -> Result<CommandResult, CodedError> {
        let answer = match self.reply.clone() {
            Reply::Failed(error) => return Err(error),
            Reply::Neither => return Ok(CommandResult::default()),
            Reply::Refused(refusal) => command_result::Answer::Refused(refusal),
            Reply::Without(delivery) => {
                let mut accepted = Accepted::default();
                accepted.set_delivery(delivery);
                command_result::Answer::Accepted(accepted)
            }
            Reply::Events(delivery, payloads) => {
                let page = |(n, payload): (usize, Any)| EventPage {
                    sequence: Some(Sequence::at(n as u64)),
                    body: Some(crate::v1::event_page::Body::Event(payload)),
                    ..EventPage::default()
                };
                let mut accepted = Accepted {
                    events: Some(EventBook {
                        cover: cover.cloned(),
                        pages: payloads.into_iter().enumerate().map(page).collect(),
                        ..EventBook::default()
                    }),
                    ..Accepted::default()
                };
                accepted.set_delivery(delivery);
                command_result::Answer::Accepted(accepted)
            }
        };
        Ok(CommandResult {
            answer: Some(answer),
        })
    }
}

impl CommandHandlerCoordinatorService for FakeCoordinator {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.handed.lock().unwrap().push(book.clone());
        Box::pin(std::future::ready(self.reply(book.cover.as_ref())))
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        self.recorded.lock().unwrap().push(book.clone());
        let recorded = self.reply(book.cover.as_ref()).map(|result| {
            let Some(command_result::Answer::Accepted(accepted)) = result.answer else {
                panic!("a fact is never refused");
            };
            accepted
        });
        Box::pin(std::future::ready(recorded))
    }

    crate::toys::never_called! {
        handle_sync(angzarr_proto_transport_distributed::v1::HandleSyncRequest) -> angzarr_proto_transport_distributed::v1::CommandSyncResult,
        record_sync(angzarr_proto_transport_distributed::v1::RecordSyncRequest) -> angzarr_proto_transport_distributed::v1::AcceptedSync,
    }
}

/// The remote aggregate's events, as its coordinator persisted them.
fn deposited() -> Vec<Any> {
    vec![any("/toy.bank.v1.Deposited")]
}

/// An in-process aggregate, `till`, hand-written as the router's
/// `CommandHandlerService`: every command is answered with one `Rung` event.
struct Till;

const RUNG: &str = "toy.till.v1.Rung";

impl CommandHandlerService for Till {
    fn handle<'a>(
        &'a self,
        _: &'a HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![any(&format!("/{RUNG}"))],
                    state: None,
                })),
                rules_version: "till-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<RecordResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-till-records-no-fact", [])) })
    }
}

fn till_descriptor() -> ComponentDescriptor {
    descriptor_of("till")
}

/// The till's descriptor, as an aggregate named `aggregate`.
fn descriptor_of(aggregate: &str) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Till".to_string(),
        rules_version: "till-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: aggregate.to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.till.v1.State".to_string(),
            }),
            commands: vec![crate::toys::emitting(
                "toy.till.v1.Ring",
                &["toy.till.v1.Rung"],
            )],
            ..AggregateDescriptor::default()
        })),
    }
}

/// `bank` routed to `coordinator`, `till` here.
fn registry_with(coordinator: &FakeCoordinator) -> Registry {
    let mut registry = Registry::new();
    registry
        .command_handler("till", Till, till_descriptor())
        .unwrap();
    registry
        .remote("bank", Remote::new(coordinator.clone()))
        .unwrap();
    registry
}

fn deposit(n: u128) -> CommandBook {
    let mut book = command(cover("bank", 1), any("/toy.bank.v1.Deposit"));
    if let Some(page) = book.page.as_mut() {
        page.command_id = Some(command_id(n));
    }
    book
}

/// The registry resolves each name to where it is handled: a local
/// handler, a remote coordinator, or nothing.
#[test]
fn an_aggregate_resolves_to_a_local_handler_or_a_elsewhere() {
    let coordinator = FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, vec![]));
    let registry = registry_with(&coordinator);
    assert!(registry.handler("till").is_some() && registry.elsewhere("till").is_none());
    assert!(registry.handler("bank").is_none() && registry.elsewhere("bank").is_some());
    assert!(registry.handler("nowhere").is_none());
    assert!(registry.elsewhere("nowhere").is_none());
}

/// One aggregate is handled in one place: routing an aggregate registered here
/// to a coordinator elsewhere, or routing it twice, is refused.
#[test]
fn an_aggregate_is_either_local_or_remote_never_both() {
    let coordinator = FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, vec![]));
    let mut registry = registry_with(&coordinator);
    let taken = |aggregate: &str| {
        Some(Misconfigured::DuplicateComponent {
            component: aggregate.to_string(),
        })
    };
    assert_eq!(
        registry
            .remote("till", Remote::new(coordinator.clone()))
            .err(),
        taken("till")
    );
    assert_eq!(
        registry
            .remote("bank", Remote::new(coordinator.clone()))
            .err(),
        taken("bank")
    );
    assert_eq!(
        registry
            .command_handler("bank", Till, descriptor_of("bank"))
            .err(),
        taken("bank")
    );
}

/// The application's command for a remote aggregate reaches its coordinator,
/// untouched but for the ids the kernel fixed, and the coordinator's
/// events come back as a local aggregate's would: applied, one book, the
/// stream's. Nothing of it is written here.
#[test]
fn a_command_for_a_remote_aggregate_reaches_its_coordinator_and_answers_as_if_local() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let registry = Arc::new(registry_with(&coordinator));
    let store = MemoryStore::new();
    let handled = Kernel::new(Settings::new(registry.clone()))
        .handle_any(&store, deposit(1), at(1))
        .ready()
        .expect("handled remotely");

    let handed = coordinator.handed();
    assert_eq!(handed.len(), 1, "{handed:?}");
    assert_eq!(handed[0].cover, Some(cover("bank", 1)));
    let page = handed[0].page.as_ref().unwrap();
    assert_eq!(page.command_id, Some(command_id(1)));
    assert!(
        matches!(&page.payload, Some(p) if p.type_url == "/toy.bank.v1.Deposit"),
        "{page:?}"
    );
    assert_eq!(
        page.provenance,
        Some(command_page::Provenance::Client(ClientProvenance {
            handling: None
        })),
        "a client's command, as sent"
    );

    let Answer::Accepted(Handled::Applied(recorded)) = &handled else {
        panic!("applied, as a local aggregate's command is");
    };
    let books = recorded.books();
    assert_eq!(books.len(), 1, "{books:?}");
    assert_eq!(books[0].cover, Some(cover("bank", 1)));
    let payloads: Vec<_> = books[0]
        .pages
        .iter()
        .map(|p| crate::angzarr_router::page_event(p).cloned())
        .collect();
    assert_eq!(
        payloads,
        deposited().into_iter().map(Some).collect::<Vec<_>>()
    );
    assert!(
        pages(&store, &cover("bank", 1)).is_empty(),
        "a remote aggregate's stream is its coordinator's, not written here"
    );
}

/// Why (C-1719): a command is known by its sender's id wherever it is decided, so
/// it is handed on with it, and one without is not handed on: the coordinator
/// would only refuse it.
#[test]
fn a_remote_command_is_handed_on_with_its_senders_id() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let kernel = Kernel::new(Settings::new(Arc::new(registry_with(&coordinator))));
    let sent = command(cover("bank", 1), any("/toy.bank.v1.Deposit")).id(7);
    let mut nameless = sent.clone();
    nameless.page.as_mut().unwrap().command_id = None;
    let store = MemoryStore::new();
    let handled = kernel.handle_any(&store, sent, at(7)).ready();
    handled.expect("handled remotely");
    let refused = kernel.handle_any(&store, nameless, at(8)).ready();
    assert!(matches!(
        refused,
        Err(Failure::Kernel(KernelError::Malformed(
            crate::Malformed::NoCommandId
        )))
    ));
    let handed: Vec<_> = (coordinator.handed().into_iter())
        .map(|book| book.page.expect("a page").command_id)
        .collect();
    assert_eq!(handed, [Some(crate::toys::command_id(7))]);
}

/// Why (ruling 533): a transport may leave out events that it cannot carry. Who
/// has the outcome can tell that from a call that recorded nothing, however that
/// is answered; there are no pages in both. Read as events, the ones left out are an
/// error.
#[test]
fn events_left_out_on_the_way_are_not_taken_for_none() {
    let nothing = |delivery| (Reply::Events(delivery, Vec::new()), delivery, false);
    let without = |delivery| (Reply::Without(delivery), delivery, true);
    for (reply, delivery, left_out) in [
        nothing(DeliveryOutcome::Applied),
        nothing(DeliveryOutcome::Duplicate),
        (Reply::Neither, DeliveryOutcome::Applied, false),
        without(DeliveryOutcome::Applied),
        without(DeliveryOutcome::Duplicate),
    ] {
        let coordinator = FakeCoordinator::answering(reply);
        let registry = Arc::new(registry_with(&coordinator));
        let kernel = Kernel::new(Settings::new(Arc::clone(&registry)));
        let store = MemoryStore::new();
        let handled = kernel.handle_any(&store, deposit(1), at(1)).ready();
        let handled = handled.expect("handled remotely");
        let handled = handled.accepted().expect("accepted");
        assert_eq!(handled.delivery(), delivery);
        assert_eq!(handled.events_left_out(), left_out);
        assert!(handled.books().iter().all(|book| book.pages.is_empty()));
        let Handled::Applied(recorded) = &handled else {
            continue;
        };
        let typed = |stream| {
            let events = recorded.events::<crate::toys::Account>(&stream, &registry);
            events.map(|events| events.len())
        };
        let stream = Box::new(cover("bank", 1));
        let told = match left_out {
            true => Err(KernelError::EventsNotSentBack { stream }),
            false => Ok(0),
        };
        assert_eq!(typed(cover("bank", 1)), told);
        assert_eq!(typed(cover("bank", 2)), Ok(0), "the call was not on it");
    }
}

/// The coordinator's DUPLICATE is the kernel's duplicate, with its events.
#[test]
fn a_remote_duplicate_is_a_duplicate() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Duplicate, deposited()));
    let registry = Arc::new(registry_with(&coordinator));
    let handled = Kernel::new(Settings::new(registry.clone()))
        .handle_any(&MemoryStore::new(), deposit(1), at(1))
        .ready()
        .expect("handled remotely");
    let Answer::Accepted(Handled::Duplicate(book)) = handled else {
        panic!("a duplicate, as a local stream's is");
    };
    assert_eq!(book.pages.len(), 1);
}

/// The coordinator's typed refusal is the caller's refused answer, its
/// object as sent, as a local handler's is (decision 14.124: a refusal is
/// an answer, carrying no status); nothing dead-lettered.
#[test]
fn a_remote_refusal_is_the_callers_rejection() {
    let object = pack(&crate::toys::ToyRefusal {
        code: "BANK_CLOSED".to_string(),
    });
    let coordinator = FakeCoordinator::answering(Reply::Refused(object.clone()));
    let registry = Arc::new(registry_with(&coordinator));
    let store = MemoryStore::new();
    let answer = Kernel::new(Settings::new(registry.clone()))
        .handle_any(&store, deposit(1), at(1))
        .ready()
        .expect("answered");
    let Answer::Refused(rejected) = &answer else {
        panic!("refused: {answer:?}");
    };
    assert_eq!(rejected.code(), "toy.v1.ToyRefusal", "keyed by its type");
    assert_eq!(rejected.refusal_object(), &object);
    assert!(
        rejected.rejection::<crate::toys::ToyRefusal>().is_none(),
        "a refusal from another process is its object alone"
    );
    assert_eq!(crate::toys::letters(&store), []);
}

/// A framework key under a business status from the coordinator is no
/// refusal (decision 14.95: only a typed refusal is one): the caller is
/// answered it as the router's error, its status kept; nothing
/// dead-lettered.
#[test]
fn a_remote_framework_key_under_a_business_status_is_no_refusal() {
    let ended = crate::spec_coded(crate::v1::AngzarrReason::StreamEnded, []);
    let coordinator = FakeCoordinator::answering(Reply::Failed(ended.clone()));
    let registry = Arc::new(registry_with(&coordinator));
    let store = MemoryStore::new();
    let failed = Kernel::new(Settings::new(registry.clone()))
        .handle_any(&store, deposit(1), at(1))
        .ready()
        .expect_err("answered");
    assert_eq!(failed, Failure::Kernel(KernelError::Router(ended)));
    assert_eq!(failed.recovery(), crate::Recovery::Business);
    assert_eq!(crate::toys::letters(&store), []);
}

/// An aggregate neither here nor remote is refused as before: the unknown
/// aggregate, and no coordinator is asked.
#[test]
fn an_aggregate_neither_here_nor_remote_is_unknown() {
    let coordinator = FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, vec![]));
    let registry = Arc::new(registry_with(&coordinator));
    let failed = Kernel::new(Settings::new(registry.clone()))
        .handle_any(
            &MemoryStore::new(),
            command(cover("nowhere", 1), any("/toy.x.v1.X")),
            at(1),
        )
        .ready()
        .expect_err("refused");
    assert!(
        matches!(
            &failed,
            Failure::Kernel(KernelError::Malformed(Malformed::UnknownAggregate { aggregate }))
                if aggregate == "nowhere"
        ),
        "{failed:?}"
    );
    assert!(coordinator.handed().is_empty());
}

/// A policy from the till into the bank: each Rung deposits into the bank
/// stream of the till's root.
fn till_to_bank() -> PolicyDispatch {
    PolicyDispatch::new("till-bank")
        .sending(["toy.bank.v1.Deposit"])
        .on_event("till", RUNG, |_, source| {
            let root = source.cover.and_then(|c| c.root.clone()).unwrap();
            let deposit = any("/toy.bank.v1.Deposit");
            Ok(vec![crate::outputs::output("bank", root, deposit, false)])
        })
}

/// A policy from the local `till` into the remote `bank`: the till's event
/// sets off a step the kernel hands to the bank's coordinator by `Handle`,
/// its provenance produced (decision 14.119: `Handle` takes either
/// provenance), with the step's derived command id, the trigger its
/// causation and the policy its component; the call answers the till's
/// events, its own stream alone (decision 14.171), and the policy's
/// position on the till moves past its trigger.
#[test]
fn a_policy_step_into_a_remote_aggregate_goes_to_its_coordinator() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let mut registry = registry_with(&coordinator);
    registry.dispatch_policy(till_to_bank()).unwrap();
    let registry = Arc::new(registry);
    let store = MemoryStore::new();
    let ring = command(cover("till", 1), any("/toy.till.v1.Ring"));
    let handled = crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .handle_any(&store, ring, at(1))
        .ready()
        .expect("handled");

    assert!(coordinator.recorded().is_empty(), "a command, never a fact");
    let handed = coordinator.handed();
    assert_eq!(handed.len(), 1, "{handed:?}");
    assert_eq!(handed[0].cover, Some(cover("bank", 1)));
    let page = handed[0].page.as_ref().unwrap();
    assert!(
        page.command_id.is_some(),
        "the step's derived command id is fixed here"
    );
    let Some(command_page::Provenance::Produced(produced)) = &page.provenance else {
        panic!("a produced command: {page:?}");
    };
    assert_eq!(produced.component, "till-bank");
    assert_eq!(
        produced.causation,
        Some(crate::v1::EventRef {
            stream: Some(cover("till", 1)),
            sequence: Some(Sequence::at(0)),
        })
    );
    assert!(matches!(
        &page.payload,
        Some(p) if p.type_url == "/toy.bank.v1.Deposit"
    ));
    let Answer::Accepted(handled) = handled else {
        panic!("accepted");
    };
    let books = handled.books();
    let covers: Vec<_> = books.iter().map(|b| b.cover.clone()).collect();
    assert_eq!(covers, [Some(cover("till", 1))]);
    assert_eq!(position(&store, "till-bank", &cover("till", 1)), 1);
    assert!(pages(&store, &cover("bank", 1)).is_empty());
}

/// A policy of the till's events, into nothing it ever reaches.
fn till_policy(name: &str, source: &str) -> PolicyDispatch {
    PolicyDispatch::new(name).on_event(source, RUNG, |_, _| Ok(vec![]))
}

/// A projector, as the generated `ProjectorService`, that projects nothing.
struct Quiet;

impl angzarr_router::cpb::ProjectorService for Quiet {
    fn project<'a>(
        &'a self,
        _: &'a ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<ProjectResponse, CodedError>> {
        Box::pin(async move { Ok(ProjectResponse::default()) })
    }
}

impl crate::toys::Named for Quiet {
    fn name(&self) -> &str {
        "quiet"
    }
}

/// Remote stays remote (owner ruling): a remote aggregate's events are its
/// coordinator's, never written here, so a policy here of them would
/// never run. Registering one after the aggregate is routed remote is
/// refused, naming both.
#[test]
fn a_policy_of_a_remote_aggregates_events_is_refused() {
    let coordinator = FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, vec![]));
    let mut registry = registry_with(&coordinator);
    let refused = registry
        .dispatch_policy(till_policy("bank-till", "bank"))
        .err()
        .map(|e| e.to_string());
    assert_eq!(
        refused.as_deref(),
        Some("ANGZARR_REASON_REMOTE_SOURCE component=bank-till aggregate=bank")
    );
}

/// The same, a projector of a remote aggregate's events, among its sources.
#[test]
fn a_projector_of_a_remote_aggregates_events_is_refused() {
    let coordinator = FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, vec![]));
    let mut registry = registry_with(&coordinator);
    let refused = registry
        .handler_projector(&["till", "bank"], Quiet)
        .err()
        .map(|e| e.to_string());
    assert_eq!(
        refused.as_deref(),
        Some("ANGZARR_REASON_REMOTE_SOURCE component=quiet aggregate=bank")
    );
}

/// In either order: routing an aggregate remote once a policy or projector
/// here handles its events is refused, naming the aggregate and the
/// component; a policy of a local aggregate is not.
#[test]
fn routing_remote_an_aggregate_whose_events_a_component_here_handles_is_refused() {
    let coordinator = FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, vec![]));
    let mut registry = Registry::new();
    registry
        .dispatch_policy(till_policy("bank-till", "bank"))
        .unwrap();
    registry
        .handler_projector(&["till", "ledger"], Quiet)
        .unwrap();
    registry
        .dispatch_policy(till_policy("till-till", "till"))
        .unwrap();
    assert_eq!(
        registry
            .remote("bank", Remote::new(coordinator.clone()))
            .err(),
        Some(Misconfigured::RemoteSource {
            aggregate: "bank".to_string(),
            component: "bank-till".to_string(),
        })
    );
    assert_eq!(
        registry
            .remote("ledger", Remote::new(coordinator.clone()))
            .err(),
        Some(Misconfigured::RemoteSource {
            aggregate: "ledger".to_string(),
            component: "quiet".to_string(),
        })
    );
    assert!(registry
        .remote("vault", Remote::new(coordinator.clone()))
        .is_ok());
    assert!(registry.elsewhere("bank").is_none(), "not routed remote");
}

/// Remote defaults are the remote coordinator's (owner ruling): a command the
/// caller sent with no correlation is handed to the coordinator with none, so
/// it applies its own default (decision 14.31), never the command id filled in
/// here. Its command id is still fixed here.
#[test]
fn a_remote_command_without_a_correlation_is_sent_without_one() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let registry = Arc::new(registry_with(&coordinator));
    Kernel::new(Settings::new(registry.clone()))
        .handle_any(&MemoryStore::new(), deposit(1), at(1))
        .ready()
        .expect("handled remotely");
    let page = coordinator.handed()[0].page.clone().unwrap();
    assert_eq!(page.correlation_id, None, "{page:?}");
    assert_eq!(page.command_id, Some(command_id(1)));
}

/// A correlation the caller set is handed on as set.
#[test]
fn a_remote_command_keeps_the_correlation_its_caller_set() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let registry = Arc::new(registry_with(&coordinator));
    Kernel::new(Settings::new(registry.clone()))
        .handle_any(&MemoryStore::new(), deposit(1).correlated(5), at(1))
        .ready()
        .expect("handled remotely");
    let page = coordinator.handed()[0].page.clone().unwrap();
    assert_eq!(page.correlation_id, Some(crate::toys::correlation(5)));
}

/// A policy's step into a remote aggregate carries its trigger's
/// correlation, as every reaction does: the kernel's, set.
#[test]
fn a_remote_policy_step_carries_its_triggers_correlation() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let mut registry = registry_with(&coordinator);
    registry.dispatch_policy(till_to_bank()).unwrap();
    let registry = Arc::new(registry);
    let ring = command(cover("till", 1), any("/toy.till.v1.Ring")).correlated(6);
    crate::testing::Attended::new(Kernel::new(Settings::new(registry.clone())))
        .handle_any(&MemoryStore::new(), ring, at(1))
        .ready()
        .expect("handled");
    let handed = coordinator.handed();
    let page = handed[0].page.as_ref().unwrap();
    assert_eq!(page.correlation_id, Some(crate::toys::correlation(6)));
}

/// A fact for a remote aggregate reaches its coordinator by `Record`, never
/// `Handle`, its id the one derived from its origin (fixed here, so a
/// resend is deduplicated there), and the coordinator's events come back
/// as a local aggregate's would.
#[test]
fn a_fact_for_a_remote_aggregate_is_recorded_by_its_coordinator() {
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let registry = Arc::new(registry_with(&coordinator));
    let fact = crate::toys::fact(cover("bank", 1), any("/toy.bank.v1.Paid"), "pi_9");
    let handled = Kernel::new(Settings::new(registry.clone()))
        .record_any(&MemoryStore::new(), fact, at(1))
        .ready()
        .expect("recorded remotely");
    assert!(coordinator.handed().is_empty(), "a fact, never a command");
    let recorded = coordinator.recorded();
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    let page = recorded[0].page.as_ref().unwrap();
    assert_eq!(
        page.fact_id,
        Some(crate::ids::external_fact_id("pi_9")),
        "{page:?}"
    );
    assert_eq!(handled.delivery(), DeliveryOutcome::Applied);
    assert_eq!(handled.books().len(), 1);
}

/// `fact` without a name of its sender's, its id `id`.
fn unnamed(id: Option<Uuid>) -> ReferenceBook {
    let mut fact = crate::toys::fact(cover("bank", 1), any("/toy.bank.v1.Paid"), "");
    fact.page.as_mut().expect("a page").fact_id = id;
    fact
}

/// Why (identity-and-streams.md section 3.3): only the program that has the
/// aggregate knows which fields of a fact make its id. This one hands the fact on
/// as it was sent and makes no id up, and what is wrong with it is said there.
#[test]
fn a_fact_without_an_external_id_is_identified_where_its_aggregate_is() {
    for sent in [None, Some(command_id(7))] {
        let coordinator =
            FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
        let kernel = Kernel::new(Settings::new(registry_with(&coordinator)));
        let book = unnamed(sent.clone());
        let handled = kernel
            .record_any(&MemoryStore::new(), book, at(1))
            .ready()
            .expect("recorded remotely");
        assert_eq!(handled.delivery(), DeliveryOutcome::Applied);
        let page = coordinator.recorded()[0].page.clone().unwrap();
        assert_eq!((page.fact_id, page.correlation_id), (sent, None));
    }
    let malformed = command_id(7);
    let short = Uuid {
        value: malformed.value.slice(..3),
    };
    let coordinator =
        FakeCoordinator::answering(Reply::Events(DeliveryOutcome::Applied, deposited()));
    let refused = Kernel::new(Settings::new(registry_with(&coordinator)))
        .record_any(&MemoryStore::new(), unnamed(Some(short)), at(1))
        .ready();
    assert!(matches!(
        refused,
        Err(Failure::Kernel(KernelError::Malformed(
            Malformed::BadCommandId { len: 3 }
        )))
    ));
    assert!(coordinator.recorded().is_empty());
}

/// Why (AGG-RECORD-002): the line of a fact that did not arrive says what is
/// known of it. An id that was not made here is not: a made-up one would be
/// looked for in vain.
#[test]
fn an_unnamed_fact_that_did_not_arrive_is_told_of_without_an_id() {
    let away = CodedError::retryable_bug(
        angzarr_router::error::RetryableStatus::Unavailable,
        "test-away",
        [],
    );
    let coordinator = FakeCoordinator::answering(Reply::Failed(away));
    let settings = Settings::new(registry_with(&coordinator));
    let kernel = Kernel::new(settings.on_retryable(crate::toys::no_retries()));
    let store = MemoryStore::new();
    let logged = crate::testing::Logged::new();
    let answer = logged
        .during(kernel.record_any(&store, unnamed(None), at(1)))
        .ready();
    assert!(answer.is_err());
    assert_eq!(coordinator.recorded().len(), 1, "it was sent");
    let [line] = &logged.of(crate::log::FACT)[..] else {
        panic!("one line")
    };
    assert_eq!(line.field(crate::log::FACT_ID), None);
    assert_eq!(line.field(crate::log::FACT_TYPE), Some("toy.bank.v1.Paid"));
}

/// A till that records facts and has no `Handle`.
struct RecordsAlone;

impl CommandHandlerService for RecordsAlone {
    crate::toys::never_called! {
        record(RecordRequest) -> RecordResponse,
    }
}

/// Why: an aggregate fed by facts alone answers `Record` alone, so one
/// without a `Handle` compiles and is found at its first command: its bug, naming the
/// call, never an outage its caller is told to wait out.
#[test]
fn an_aggregate_without_a_handle_is_a_fatal_bug_naming_the_call() {
    let mut registry = Registry::new();
    registry
        .command_handler("till", RecordsAlone, till_descriptor())
        .unwrap();
    let store = MemoryStore::new();
    let ring = command(cover("till", 1), any("/toy.till.v1.Ring"));
    let failure = Kernel::new(Settings::new(Arc::new(registry)))
        .handle_any(&store, ring, at(1))
        .ready()
        .expect_err("it has no Handle");
    let error = crate::toys::coded(&failure);
    assert_eq!(error.code, crate::angzarr_router::error::Code::Internal);
    assert_eq!(
        error.args.get("cause.call").map(String::as_str),
        Some(cpb::command_handler_service_calls::HANDLE),
        "{error}"
    );
}

/// Why (AGG-RECORD-002): the coordinator that a message was handed to tells what
/// became of it. Told here too, one arrival would look like two to who reads the
/// logs of both; but one that failed may never have come there.
#[test]
fn a_message_that_was_answered_elsewhere_is_told_of_there_and_one_that_failed_here_too() {
    let away = CodedError::retryable_bug(
        angzarr_router::error::RetryableStatus::Unavailable,
        "test-away",
        [],
    );
    let applied = Reply::Events(DeliveryOutcome::Applied, deposited());
    let repeated = Reply::Events(DeliveryOutcome::Duplicate, deposited());
    let refused = Reply::Refused(any("/toy.bank.v1.Closed"));
    let rows = [
        (applied, 0),
        (repeated, 0),
        (refused, 0),
        (Reply::Failed(away), 1),
    ];
    for (at_row, (reply, lines)) in rows.into_iter().enumerate() {
        let registry = registry_with(&FakeCoordinator::answering(reply));
        let settings = Settings::new(registry).on_retryable(crate::toys::no_retries());
        let (kernel, store) = (Kernel::new(settings), MemoryStore::new());
        let logged = crate::testing::Logged::new();
        let _answer = logged
            .during(kernel.handle_any(&store, deposit(1), at(1)))
            .ready();
        let told = logged.of(crate::log::COMMAND);
        assert_eq!(told.len(), lines, "row {at_row}: {told:?}");
    }
}

/// A coordinator elsewhere that never answers.
#[derive(Clone, Default)]
struct Silent(Arc<Mutex<Vec<CommandBook>>>);

impl CommandHandlerCoordinatorService for Silent {
    crate::toys::never_called! {
        record(ReferenceBook) -> Accepted,
        handle_sync(wire::HandleSyncRequest) -> wire::CommandSyncResult,
        record_sync(wire::RecordSyncRequest) -> wire::AcceptedSync,
    }

    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.0.lock().unwrap().push(book.clone());
        Box::pin(std::future::pending())
    }
}

/// Why (C-2308): a coordinator that is reached and does not answer holds
/// whoever asked for ever, and nobody hears of it. It is given up after the
/// limit, 30 seconds unless its application says, and the command is sent again as after
/// any failure that may pass: under the same id, which it may have recorded.
#[tokio::test]
async fn a_coordinator_elsewhere_that_does_not_answer_is_given_up_and_asked_again() {
    use crate::by_hand::{now, Host};
    let [usual, own, hour] = [30, 5, 3_600].map(std::time::Duration::from_secs);
    for (sets, limit) in [(None, usual), (Some(own), own)] {
        let host = Host::default();
        let silent = Silent::default();
        let mut registry = Registry::new();
        let bank = Remote::new(silent.clone());
        let bank = match sets {
            None => bank,
            Some(limit) => bank.limit(limit),
        };
        registry.remote("bank", bank).unwrap();
        // The limit of the application's own logic is not the coordinator's.
        let settings = host.within(hour, Settings::new(registry));
        let retry = settings.retryable();
        let kernel = Kernel::new(settings);
        let store = MemoryStore::new();
        let book = command(cover("bank", 1), any("/toy.bank.v1.Pay"));
        let when = at(1);
        let mut call = std::pin::pin!(kernel.handle_any(&store, book, when));
        let moment = std::time::Duration::from_millis(1);
        for tries in 1..=retry.max_retries as usize + 1 {
            assert!(now(call.as_mut()).await.is_none());
            assert_eq!(silent.0.lock().unwrap().len(), tries);
            host.time.pass(limit - moment);
            assert!(now(call.as_mut()).await.is_none(), "it has its time");
            host.time.pass(moment);
            if tries <= retry.max_retries as usize {
                assert!(now(call.as_mut()).await.is_none());
                host.time.pass(TimeLimit::from(retry.backoff.max).into());
            }
        }
        match call.await {
            Err(Failure::Kernel(KernelError::HandlerUnavailable { cause, .. })) => {
                assert_eq!(cause, "timeout");
            }
            other => panic!("given up, not {:?}", other.map(drop)),
        }
        let sent = silent.0.lock().unwrap().clone();
        assert!(sent.iter().all(|one| *one == sent[0]), "the same command");
        assert_eq!(host.threads.spawned(), 0, "it is waited for in place");
    }
}

/// What a client of the bank's coordinator answers for one it cannot reach, the
/// transport's own text with it.
fn out_of_reach() -> CodedError {
    let args = [
        ("aggregate", "bank"),
        ("cause", "transport"),
        ("ext_err_txt", "connection refused"),
    ];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    CodedError::spec(crate::v1::AngzarrReason::HandlerUnavailable, args)
}

/// Why (diagnostics.md section 6): `transport` alone tells an operator that the
/// coordinator is away, and not whether its address is wrong, it refuses, or the
/// network is down. The transport's own text says it, and is carried word for
/// word to who called and into the log.
#[test]
fn a_command_that_did_not_arrive_says_in_the_transports_words_why() {
    let coordinator = FakeCoordinator::answering(Reply::Failed(out_of_reach()));
    let settings = Settings::new(registry_with(&coordinator));
    let kernel = Kernel::new(settings.on_retryable(crate::toys::no_retries()));
    let logged = crate::testing::Logged::new();
    let failed = logged
        .during(kernel.handle_any(&MemoryStore::new(), deposit(1), at(1)))
        .ready()
        .expect_err("its coordinator is away");
    let Failure::Kernel(error) = &failed else {
        panic!("no refusal")
    };
    let error = error.as_coded().expect("a spec key");
    let arg = |name: &str| error.args.get(name).map(String::as_str);
    assert_eq!(arg("cause"), Some("transport"));
    assert_eq!(arg("ext_err_txt"), Some("connection refused"));
    let [line] = &logged.of(crate::log::COMMAND)[..] else {
        panic!("one line")
    };
    let told = line.field(crate::log::ERROR).unwrap_or_default();
    assert!(told.contains("connection refused"), "{told}");
}

/// Why: the same, where nobody waits for the answer: the dead letter is all that
/// an operator has of a policy's command that did not arrive.
#[test]
fn a_dead_letter_for_a_target_that_is_away_keeps_the_transports_words() {
    let coordinator = FakeCoordinator::answering(Reply::Failed(out_of_reach()));
    let mut registry = registry_with(&coordinator);
    registry.dispatch_policy(till_to_bank()).unwrap();
    let settings = Settings::new(registry).on_retryable(crate::toys::no_retries());
    let store = MemoryStore::new();
    let ring = command(cover("till", 1), any("/toy.till.v1.Ring"));
    crate::testing::Attended::new(Kernel::new(settings))
        .handle_any(&store, ring, at(1))
        .ready()
        .expect("the till's command is taken");
    let letter = crate::toys::one_letter(&store);
    let crate::Why::Reason(reason) = &letter.latest.why else {
        panic!("a reason: {letter:?}")
    };
    assert_eq!(reason.code, "ANGZARR_REASON_HANDLER_UNAVAILABLE");
    let text = ("ext_err_txt".to_string(), "connection refused".to_string());
    assert!(
        reason.flat_args().into_iter().any(|arg| arg == text),
        "{reason:?}"
    );
}
