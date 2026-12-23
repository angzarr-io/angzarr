//! A **counter** aggregate and a **notes** policy written by hand, with no
//! macro: every impl the markup would generate (`Payload`, `State`,
//! `Aggregate`, `Routed`, `Decides`, `Policy`) is written here through
//! `markup`'s public functions, the ones the expansion calls. On
//! angzarr-embedded as a dependent sees it, `::angzarr_embedded`, so
//! nothing private is reached: what this compiles against is the API a
//! hand-written component has.
//!
//! What is pinned: a hand-written aggregate registered with
//! `Registry::aggregate` decides its commands as one decision (its event,
//! or its typed refusal with nothing committed), and a hand-written policy
//! registered with `Registry::policy` answers its source's event with a
//! command to another root of its own aggregate (never the trigger's own
//! stream, decision 14.71), which the kernel runs as the next step. A policy's target known by its name
//! and commands alone (`CommandTarget`), an aggregate a coordinator elsewhere
//! owns (`Registry::remote`), needs no stand-in aggregate: its step goes
//! to that coordinator. A policy's source known by its name and events
//! alone (`EventSource`), an aggregate a child process serves
//! (`Registry::command_handler`), needs none either: its events set the
//! policy off as a typed aggregate's do.
//!
//! Its kernel is driven as an App with no bus drives it, through the
//! public sync inline drive, `::angzarr_embedded::Driven`: every reaction has run when a call returns, and what a
//! reaction committed is read from the store.

use ::angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, CommandHandlerCoordinatorService, CommandResult,
};
use ::angzarr_embedded::angzarr_router::send::BoxFuture;
use ::angzarr_embedded::angzarr_router::Deadline;
use ::angzarr_embedded::Settings;
use std::convert::Infallible;
use std::fmt;
use std::sync::{Arc, Mutex};

use ::angzarr_embedded::angzarr_proto::v1::{
    component_descriptor, AggregateDescriptor, ComponentDescriptor,
};
use ::angzarr_embedded::angzarr_router::aggregate::AggregateDispatch;
use ::angzarr_embedded::angzarr_router::cpb;
use ::angzarr_embedded::angzarr_router::cpb::CommandHandlerService;
use ::angzarr_embedded::angzarr_router::error::CodedError;
use ::angzarr_embedded::markup::{
    self, Bug, CommandTarget, Commands, Context, Decides, DomainMessage, EventSource, Failed,
    Ingests, IntoBug as _, Policy, PolicyContext, Routed, TypeName, TypedRefusal, Unrefusable,
};
use ::angzarr_embedded::v1::{
    command_page, ClientProvenance, CommandBook, CommandPage, Cover, DeliveryOutcome, EventBook,
    EventPage, StateDescriptor, Uuid,
};
use ::angzarr_embedded::Driven;
use ::angzarr_embedded::{
    type_name, Aggregate, Answer, Any, Handled, Kernel, MemoryDeadLetters, OnRetryable, Payload,
    PayloadError, Registry, Sampled, State, Timestamp, WireError,
};
use coded_diagnostic::{Arg, Diagnostic, Report};

// ---------------------------------------------------------------- the wire

/// The prost messages the counter's types travel as.
mod wire {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Bump {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Bumped {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Note {}

    /// A typed refusal object: a bump by zero or less.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct NotPositive {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

    impl ::prost::Name for NotPositive {
        const NAME: &'static str = "NotPositive";
        const PACKAGE: &'static str = "toy.counter.v1";
    }

    /// A typed refusal object: a bump past the counter's limit.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct TooBig {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

    impl ::prost::Name for TooBig {
        const NAME: &'static str = "TooBig";
        const PACKAGE: &'static str = "toy.counter.v1";
    }

    /// A command of the remote bank's, which nothing here decides.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Deposit {
        #[prost(int64, tag = "1")]
        pub cents: i64,
    }

    impl ::prost::Name for Deposit {
        const NAME: &'static str = "Deposit";
        const PACKAGE: &'static str = "toy.bank.v1";
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Noted {}

    /// The counter's anchor: the state it registers, and never snapshots.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct CounterState {
        #[prost(int64, tag = "1")]
        pub total: i64,
    }

    impl ::prost::Name for CounterState {
        const NAME: &'static str = "CounterState";
        const PACKAGE: &'static str = "toy.counter.v1";
    }

    impl ::prost::Name for Bump {
        const NAME: &'static str = "Bump";
        const PACKAGE: &'static str = "toy.counter.v1";
    }

    impl ::prost::Name for Bumped {
        const NAME: &'static str = "Bumped";
        const PACKAGE: &'static str = "toy.counter.v1";
    }

    impl ::prost::Name for Note {
        const NAME: &'static str = "Note";
        const PACKAGE: &'static str = "toy.counter.v1";
    }

    impl ::prost::Name for Noted {
        const NAME: &'static str = "Noted";
        const PACKAGE: &'static str = "toy.counter.v1";
    }
}

// ------------------------------------------------------- the domain types

#[derive(Clone, Debug, PartialEq)]
pub struct Bump {
    by: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bumped {
    pub(crate) by: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Note;

#[derive(Clone, Debug, PartialEq)]
pub struct Noted;

#[derive(Clone, Debug, PartialEq)]
pub struct Deposit {
    cents: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TooBig {
    by: i64,
}

impl DomainMessage for TooBig {
    type Wire = wire::TooBig;

    fn to_wire(&self) -> wire::TooBig {
        wire::TooBig { by: self.by }
    }

    fn from_wire(wire: wire::TooBig) -> Result<Self, WireError> {
        Ok(TooBig { by: wire.by })
    }
}

impl fmt::Display for TooBig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for TooBig {
    fn code(&self) -> &str {
        "toy-counter-too-big"
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("by", self.by.into())]
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct NotPositive {
    by: i64,
}

impl DomainMessage for NotPositive {
    type Wire = wire::NotPositive;

    fn to_wire(&self) -> wire::NotPositive {
        wire::NotPositive { by: self.by }
    }

    fn from_wire(wire: wire::NotPositive) -> Result<Self, WireError> {
        Ok(NotPositive { by: wire.by })
    }
}

impl DomainMessage for Deposit {
    type Wire = wire::Deposit;

    fn to_wire(&self) -> wire::Deposit {
        wire::Deposit { cents: self.cents }
    }

    fn from_wire(wire: wire::Deposit) -> Result<Self, WireError> {
        Ok(Deposit { cents: wire.cents })
    }
}

impl DomainMessage for Bump {
    type Wire = wire::Bump;

    fn to_wire(&self) -> wire::Bump {
        wire::Bump { by: self.by }
    }

    fn from_wire(wire: wire::Bump) -> Result<Self, WireError> {
        Ok(Bump { by: wire.by })
    }
}

impl DomainMessage for Bumped {
    type Wire = wire::Bumped;

    fn to_wire(&self) -> wire::Bumped {
        wire::Bumped { by: self.by }
    }

    fn from_wire(wire: wire::Bumped) -> Result<Self, WireError> {
        Ok(Bumped { by: wire.by })
    }
}

impl DomainMessage for Note {
    type Wire = wire::Note;

    fn to_wire(&self) -> wire::Note {
        wire::Note {}
    }

    fn from_wire(_wire: wire::Note) -> Result<Self, WireError> {
        Ok(Note)
    }
}

impl DomainMessage for Noted {
    type Wire = wire::Noted;

    fn to_wire(&self) -> wire::Noted {
        wire::Noted {}
    }

    fn from_wire(_wire: wire::Noted) -> Result<Self, WireError> {
        Ok(Noted)
    }
}

// ------------------------------------------------------- the payload sets

/// The counter's commands, as one payload.
#[derive(Clone, Debug)]
pub enum CounterCommand {
    Bump(Bump),
    Note(Note),
}

impl Payload for CounterCommand {
    fn to_message(&self) -> ::angzarr_embedded::Message {
        ::angzarr_embedded::Message::new(
            ::angzarr_embedded::Payload::to_any(self).type_url,
            self.clone(),
        )
    }

    fn to_any(&self) -> Any {
        match self {
            CounterCommand::Bump(command) => markup::pack_message(command),
            CounterCommand::Note(command) => markup::pack_message(command),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        if let Some(command) = markup::decode_message::<Bump>(any)? {
            return Ok(CounterCommand::Bump(command));
        }
        if let Some(command) = markup::decode_message::<Note>(any)? {
            return Ok(CounterCommand::Note(command));
        }
        Err(PayloadError::UnknownType {
            type_url: any.type_url.clone(),
        })
    }

    fn type_urls() -> Vec<String> {
        vec![markup::type_url_of::<Bump>(), markup::type_url_of::<Note>()]
    }
}

/// The counter's events, as one payload.
#[derive(Clone, Debug)]
pub enum CounterEvent {
    Bumped(Bumped),
    Noted(Noted),
}

impl From<Bumped> for CounterEvent {
    fn from(event: Bumped) -> Self {
        CounterEvent::Bumped(event)
    }
}

impl From<Noted> for CounterEvent {
    fn from(event: Noted) -> Self {
        CounterEvent::Noted(event)
    }
}

impl Payload for CounterEvent {
    fn to_message(&self) -> ::angzarr_embedded::Message {
        ::angzarr_embedded::Message::new(
            ::angzarr_embedded::Payload::to_any(self).type_url,
            self.clone(),
        )
    }

    fn to_any(&self) -> Any {
        match self {
            CounterEvent::Bumped(event) => markup::pack_message(event),
            CounterEvent::Noted(event) => markup::pack_message(event),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        if let Some(event) = markup::decode_message::<Bumped>(any)? {
            return Ok(CounterEvent::Bumped(event));
        }
        if let Some(event) = markup::decode_message::<Noted>(any)? {
            return Ok(CounterEvent::Noted(event));
        }
        Err(PayloadError::UnknownType {
            type_url: any.type_url.clone(),
        })
    }

    fn type_urls() -> Vec<String> {
        vec![
            markup::type_url_of::<Bumped>(),
            markup::type_url_of::<Noted>(),
        ]
    }
}

// --------------------------------------------------------- the aggregate

/// The typed refusals a bump lists (`refuses(NotPositive)`): the choice
/// the markup would build.
#[derive(Clone, Debug, PartialEq)]
pub enum BumpRefuses {
    NotPositive(NotPositive),
}

impl From<BumpRefuses> for TypedRefusal {
    fn from(choice: BumpRefuses) -> TypedRefusal {
        match choice {
            BumpRefuses::NotPositive(object) => TypedRefusal::of(&object),
        }
    }
}

impl markup::Fails<Counter> for BumpRefuses {
    fn into_failed(self) -> Failed<TypedRefusal> {
        Failed::rejected(self)
    }
}

/// A running total, written by hand.
#[derive(Clone, Debug, Default)]
pub struct Counter {
    pub(crate) total: i64,
}

impl Counter {
    fn bump(&self, command: Bump, _ctx: &Context) -> Result<Bumped, BumpRefuses> {
        match command.by > 0 {
            true => Ok(Bumped { by: command.by }),
            false => Err(BumpRefuses::NotPositive(NotPositive { by: command.by })),
        }
    }

    /// A note lists no refusal: it cannot refuse.
    fn note(&self, _command: Note, _ctx: &Context) -> Result<Noted, Failed<Unrefusable>> {
        Ok(Noted)
    }
}

/// Registered as its anchor, and keeping both defaults: it offers no
/// snapshot, so every load replays.
impl State for Counter {
    type Anchor = wire::CounterState;
}

impl Aggregate for Counter {
    type State = Self;
    type Command = CounterCommand;
    type Fact = Infallible;
    type Event = CounterEvent;
    type Rejection = TypedRefusal;

    const NAME: &'static str = "counter";

    fn apply(state: &mut Self, event: &CounterEvent, _: &::angzarr_embedded::PageContext<'_>) {
        if let CounterEvent::Bumped(bumped) = event {
            state.total += bumped.by;
        }
    }
}

impl Counter {
    /// The counter's descriptor, as angzarr-build generates it from its
    /// proto: what it is registered with ([`Registry::aggregate`]), its
    /// declarations the descriptor's alone (ruling R9).
    fn descriptor() -> ComponentDescriptor {
        ComponentDescriptor {
            name: Counter::NAME.to_string(),
            rules_version: "v1".to_string(),
            kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
                aggregate: Counter::NAME.to_string(),
                state: Some(markup::state_descriptor::<wire::CounterState>()),
                commands: Counter::commands(),
                ..AggregateDescriptor::default()
            })),
        }
    }

    /// Bump declares its refusal, Note none; each emits every event.
    fn commands() -> Vec<::angzarr_embedded::v1::CommandDescriptor> {
        let command =
            |name: TypeName, refuses: Vec<String>| ::angzarr_embedded::v1::CommandDescriptor {
                type_name: name.full_name(),
                refuses,
                emits: vec![
                    TypeName::of::<wire::Bumped>().full_name(),
                    TypeName::of::<wire::Noted>().full_name(),
                ],
                ..Default::default()
            };
        vec![
            command(
                TypeName::of::<wire::Bump>(),
                vec![TypeName::of::<wire::NotPositive>().full_name()],
            ),
            command(TypeName::of::<wire::Note>(), Vec::new()),
        ]
    }
}

impl Routed for Counter {
    fn route(table: AggregateDispatch<Counter>) -> AggregateDispatch<Counter> {
        table
            .on_command(
                &TypeName::of::<wire::Bump>().full_name(),
                |any, state, cctx| {
                    markup::run_command::<Counter, Bump, _, _>(any, state, cctx, Counter::bump)
                },
            )
            .on_command(
                &TypeName::of::<wire::Note>().full_name(),
                |any, state, cctx| {
                    markup::run_command::<Counter, Note, _, _>(any, state, cctx, Counter::note)
                },
            )
    }
}

impl Decides<Bump> for Counter {}
impl Decides<Note> for Counter {}

// ------------------------------------------------------------- the policy

/// Notes every bump on the notes counter, [`notes`]: its own aggregate at
/// another root, as a policy may address it (never its trigger's own
/// stream, decision 14.71).
pub struct NoteBumps;

impl Policy for NoteBumps {
    type Sources = Counter;
    fn on_event(
        &self,
        event: &::angzarr_embedded::markup::Received<'_>,
        _: &PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, Bug> {
        let event = event.any();
        let Some(_bumped) =
            markup::decode_message::<Bumped>(event).map_err(|e| Report::of(&e).into_bug())?
        else {
            return Ok(None);
        };
        Ok(Some(
            Commands::<Counter>::none().to(notes(), Note).into_outputs(),
        ))
    }
}

impl NoteBumps {
    /// Its descriptor, as its proto declares it.
    fn descriptor() -> ComponentDescriptor {
        policy_descriptor("counter-notes", "counter", TypeName::of::<wire::Note>())
    }
}

/// A policy's descriptor, as angzarr-build generates it: `name`, reading
/// `source`, sending `sends`.
fn policy_descriptor(name: &str, source: &str, sends: TypeName) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Policy(
            ::angzarr_embedded::v1::PolicyDescriptor {
                input_aggregates: vec![source.to_string()],
                per_call: 0,
                sends: vec![sends.full_name()],
            },
        )),
    }
}

// ------------------------------------------------- a remote aggregate's target

/// The bank's commands: an aggregate a coordinator elsewhere owns, known here
/// by its name and the commands it decides alone. No aggregate stands in
/// for it.
pub struct Bank;

impl CommandTarget for Bank {
    const AGGREGATE: &'static str = "bank";

    fn command_types() -> Vec<String> {
        vec![TypeName::of::<wire::Deposit>().full_name()]
    }
}

impl Decides<Deposit> for Bank {}

/// Banks every bump: a deposit to the bank account of the counter's own
/// root.
pub struct BankBumps;

impl Policy for BankBumps {
    type Sources = Counter;
    fn on_event(
        &self,
        event: &::angzarr_embedded::markup::Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, Bug> {
        let event = event.any();
        let Some(bumped) =
            markup::decode_message::<Bumped>(event).map_err(|e| Report::of(&e).into_bug())?
        else {
            return Ok(None);
        };
        Ok(Some(
            Commands::<Bank>::none()
                .to(
                    ctx.source_root().clone(),
                    Deposit {
                        cents: bumped.by * 100,
                    },
                )
                .into_outputs(),
        ))
    }
}

impl BankBumps {
    /// Its descriptor, as its proto declares it.
    fn descriptor() -> ComponentDescriptor {
        policy_descriptor("counter-bank", "counter", TypeName::of::<wire::Deposit>())
    }
}

/// The bank's coordinator, elsewhere: every command it is handed, a
/// client's or a policy's, each answered with one `Deposited`.
#[derive(Clone, Default)]
struct BankCoordinator {
    delivered: Arc<Mutex<Vec<CommandBook>>>,
}

impl CommandHandlerCoordinatorService for BankCoordinator {
    /// One `Deposited`, applied.
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.delivered.lock().unwrap().push(book.clone());
        let mut accepted = Accepted {
            events: Some(EventBook {
                cover: book.cover.clone(),
                pages: vec![EventPage {
                    body: Some(::angzarr_embedded::v1::event_page::Body::Event(Any {
                        type_url: "/toy.bank.v1.Deposited".to_string(),
                        value: Default::default(),
                    })),
                    ..EventPage::default()
                }],
                ..EventBook::default()
            }),
            ..Accepted::default()
        };
        accepted.set_delivery(DeliveryOutcome::Applied);
        Box::pin(std::future::ready(Ok(CommandResult {
            answer: Some(command_result::Answer::Accepted(accepted)),
        })))
    }

    crate::toys::never_called! {
        record(crate::v1::ReferenceBook) -> Accepted,
        handle_sync(angzarr_proto_transport_distributed::v1::HandleSyncRequest) -> angzarr_proto_transport_distributed::v1::CommandSyncResult,
        record_sync(angzarr_proto_transport_distributed::v1::RecordSyncRequest) -> angzarr_proto_transport_distributed::v1::AcceptedSync,
        handle_async(CommandBook) -> (),
    }
}

// ---------------------------------------------------------------- running

type Mem = ::angzarr_embedded::angzarr_ports::memory::MemoryStore;

fn root() -> Uuid {
    Uuid::from_bytes([0x3c; 16])
}

/// The counter [`NoteBumps`] notes every bump on.
fn notes() -> Uuid {
    Uuid::from_bytes([0x3d; 16])
}

/// A bump by `by` of the counter at [`root`], as a client sends it.
fn bump(by: i64) -> CommandBook {
    CommandBook {
        cover: Some(Cover {
            aggregate: Counter::NAME.to_string(),
            root: Some(root()),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(markup::pack_message(&Bump { by })),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            ..CommandPage::default()
        }),
    }
}

/// The event types `store` holds on `cover`, in order.
fn types_on(store: &Mem, cover: &Cover) -> Vec<String> {
    use ::angzarr_embedded::angzarr_ports::EventStore as _;
    let stream = ::angzarr_embedded::StreamRef::try_from(cover).expect("a stream");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let read = runtime.block_on(store.read(stream, 0, None));
    (read.expect("the in-memory store reads").pages.iter())
        .map(|page| {
            let event = ::angzarr_embedded::angzarr_router::page_event(page).unwrap();
            type_name(&event.type_url).to_string()
        })
        .collect()
}

/// The counter at `root`.
fn counter(root: Uuid) -> Cover {
    Cover {
        aggregate: "counter".to_string(),
        root: Some(root),
        edition: None,
    }
}

/// `book` through the kernel, driven, and a fresh store, every policy step
/// it sets off included: the root and event types of each counter stream
/// (the command's, then the notes') holding events.
fn settle(registry: &Arc<Registry>, book: CommandBook) -> Result<Vec<(Uuid, Vec<String>)>, String> {
    let store = Mem::default();
    let log = Arc::new(MemoryDeadLetters::new());
    let sampled = Sampled {
        now: Timestamp {
            seconds: 1,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x71; 16]),
    };
    let kernel = Driven::new(Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(OnRetryable {
                max_retries: 0,
                ..OnRetryable::default()
            }),
    ));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let handled = runtime.block_on(kernel.handle::<Counter, _>(&store, book, &sampled));
    match handled {
        Ok(Answer::Accepted(Handled::Applied(_))) => Ok([root(), notes()]
            .into_iter()
            .map(|at| (at.clone(), types_on(&store, &counter(at))))
            .filter(|(_, types)| !types.is_empty())
            .collect()),
        Ok(Answer::Accepted(_)) => Err("not applied".to_string()),
        Ok(Answer::Refused(rejected)) => Err(rejected.code().to_string()),
        Err(other) => Err(format!("{other:?}")),
    }
}

/// The counter and its policy, registered as the markup's are.
fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .aggregate::<Counter>(Counter::descriptor(), Counter::default)
        .unwrap()
        .policy(NoteBumps::descriptor(), NoteBumps)
        .unwrap();
    registry
}

/// A hand-written aggregate decides its command, and a hand-written
/// policy answers the event with a command to the trigger's own root,
/// which the counter decides as the next step.
#[test]
fn a_hand_written_aggregate_and_policy_run_as_marked_up_ones_do() {
    assert_eq!(
        settle(&Arc::new(registry()), bump(2)),
        Ok(vec![
            (root(), vec!["toy.counter.v1.Bumped".to_string()]),
            (notes(), vec!["toy.counter.v1.Noted".to_string()]),
        ])
    );
}

/// A hand-written aggregate's typed refusal is the command's answer,
/// keyed by its refusal object's type (decision 14.124), and nothing runs
/// after it.
#[test]
fn a_hand_written_aggregates_refusal_is_the_callers() {
    assert_eq!(
        settle(&Arc::new(registry()), bump(0)),
        Err("toy.counter.v1.NotPositive".to_string())
    );
}

/// A hand-written aggregate's refusal comes back typed, as the aggregate's
/// rejection: the typed refusal its handler made, its object matched as a
/// value, never by its code.
#[test]
fn a_hand_written_aggregates_refusal_comes_back_typed_as_its_rejection() {
    let registry = Arc::new(registry());
    let store = Mem::default();
    let sampled = Sampled {
        now: Timestamp {
            seconds: 1,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x71; 16]),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let answer = runtime
        .block_on(
            Kernel::new(Settings::new(registry.clone())).handle::<Counter, _>(
                &store,
                bump(0),
                &sampled,
            ),
        )
        .expect("answered");
    let rejected = match answer {
        Answer::Refused(rejected) => rejected,
        Answer::Accepted(_) => panic!("refused, not accepted"),
    };
    let rejection = rejected
        .rejection::<<Counter as Aggregate>::Rejection>()
        .expect("typed");
    assert_eq!(
        rejection.object::<NotPositive>(),
        Some(NotPositive { by: 0 })
    );
    assert_eq!(
        rejected.refusal::<NotPositive>(),
        Some(NotPositive { by: 0 })
    );
}

/// The hand-written payload sets round-trip through the public packing
/// functions, and a payload of no type of theirs is unknown, by its type.
#[test]
fn hand_written_payloads_round_trip() {
    let packed = CounterCommand::Bump(Bump { by: 4 }).to_any();
    assert_eq!(packed.type_url, "/toy.counter.v1.Bump");
    assert!(matches!(
        CounterCommand::from_any(&packed),
        Ok(CounterCommand::Bump(Bump { by: 4 }))
    ));
    let other = markup::pack_message(&Noted);
    assert!(matches!(
        CounterCommand::from_any(&other),
        Err(PayloadError::UnknownType { type_url }) if type_url == "/toy.counter.v1.Noted"
    ));
}

/// A policy whose target is a remote aggregate's command set: the counter's
/// event sets off a step the kernel hands the bank's coordinator, its
/// command for the bank account of the trigger's root, produced by the
/// policy (decision 14.119), with no aggregate of the bank's here.
#[test]
fn a_policy_targets_a_remote_aggregate_by_its_command_set_alone() {
    let bank = BankCoordinator::default();
    let mut registry = Registry::new();
    registry
        .aggregate::<Counter>(Counter::descriptor(), Counter::default)
        .unwrap();
    registry.remote(Bank::AGGREGATE, bank.clone()).unwrap();
    registry.policy(BankBumps::descriptor(), BankBumps).unwrap();
    let registry = Arc::new(registry);
    // Only the counter's step is committed here: the bank's events are its
    // coordinator's.
    assert_eq!(
        settle(&registry, bump(3)),
        Ok(vec![(root(), vec!["toy.counter.v1.Bumped".to_string()])])
    );
    let delivered = bank.delivered.lock().unwrap().clone();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    let cover = delivered[0].cover.clone().unwrap_or_default();
    assert_eq!(
        (cover.aggregate.as_str(), cover.root),
        ("bank", Some(root()))
    );
    let page = delivered[0].page.clone().unwrap_or_default();
    assert_eq!(
        page.payload,
        Some(markup::pack_message(&Deposit { cents: 300 }))
    );
    let Some(command_page::Provenance::Produced(produced)) = page.provenance else {
        panic!("a policy's command is produced: {page:?}");
    };
    assert_eq!(produced.component, "counter-bank");
    assert_eq!(produced.depth, 1);
}

/// An aggregate's command set, as a policy's target reads it, is the
/// aggregate's: its name and the full names of its commands.
#[test]
fn an_aggregate_is_its_own_command_target() {
    assert_eq!(<Counter as CommandTarget>::AGGREGATE, "counter");
    assert_eq!(
        <Counter as CommandTarget>::command_types(),
        ["toy.counter.v1.Bump", "toy.counter.v1.Note"]
    );
}

/// A typed refusal object reads back as its own type, and as no other.
#[test]
fn a_typed_refusal_reads_back_as_its_type() {
    let refusal = markup::TypedRefusal::of(&TooBig { by: 9 });
    assert_eq!(refusal.object::<TooBig>(), Some(TooBig { by: 9 }));
    assert_eq!(refusal.object::<Bump>(), None);
}

// ------------------------------------------------ a child-hosted source

/// The player's events: an aggregate a child process serves (not Rust), known
/// here by its name and the events it records. No aggregate stands in for
/// it.
pub struct Player;

const MOVE_DECIDED: &str = "toy.player.v1.MoveDecided";

impl EventSource for Player {
    const AGGREGATE: &'static str = "player";

    fn event_types() -> Vec<String> {
        vec![MOVE_DECIDED.to_string()]
    }
}

/// The fact a HandleRefusal callback of the player's policy would answer: one
/// the player ingests, written beside its event set as `Decides` is beside
/// a command set.
impl Ingests<Noted> for Player {}

/// The child, as the host registers it: every command is answered with
/// one `MoveDecided`.
struct PlayerChild;

impl CommandHandlerService for PlayerChild {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![Any {
                        type_url: format!("/{MOVE_DECIDED}"),
                        value: Default::default(),
                    }],
                    state: None,
                    outputs: Vec::new(),
                    causes: Vec::new(),
                })),
                rules_version: "player-1".to_string(),
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the player takes no facts here") })
    }
}

/// The child's descriptor, as it answers `Describe`.
fn player_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "Player".to_string(),
        rules_version: "player-1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: Player::AGGREGATE.to_string(),
            state: Some(StateDescriptor {
                type_name: "toy.player.v1.State".to_string(),
            }),
            commands: vec![crate::toys::emitting(
                "toy.player.v1.Decide",
                &[MOVE_DECIDED],
            )],
            ..AggregateDescriptor::default()
        })),
    }
}

/// Bumps the counter of the player's own root for every move the player
/// decides. It names no `EVENTS`, so it reads every event its source
/// records: the source's `event_types`.
pub struct PlayerBumps;

impl Policy for PlayerBumps {
    type Sources = Player;
    fn on_event(
        &self,
        event: &::angzarr_embedded::markup::Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, Bug> {
        let event = event.any();
        if type_name(&event.type_url) != MOVE_DECIDED {
            return Ok(None);
        }
        Ok(Some(
            Commands::<Counter>::none()
                .to(ctx.source_root().clone(), Bump { by: 1 })
                .into_outputs(),
        ))
    }
}

impl PlayerBumps {
    /// Its descriptor, as its proto declares it.
    fn descriptor() -> ComponentDescriptor {
        policy_descriptor("player-bumps", "player", TypeName::of::<wire::Bump>())
    }
}

/// A decision of the player at [`root`], as a client sends it.
fn decide() -> CommandBook {
    CommandBook {
        cover: Some(Cover {
            aggregate: Player::AGGREGATE.to_string(),
            root: Some(root()),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(Any {
                type_url: "/toy.player.v1.Decide".to_string(),
                value: Default::default(),
            }),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            ..CommandPage::default()
        }),
    }
}

/// A policy whose source is a child-hosted aggregate's event set: the
/// player's event, recorded here through its child, sets off the
/// counter's step, with no aggregate of the player's here.
#[test]
fn a_policy_is_sourced_from_a_child_hosted_aggregate_by_its_event_set_alone() {
    let mut registry = Registry::new();
    registry
        .aggregate::<Counter>(Counter::descriptor(), Counter::default)
        .unwrap();
    registry
        .command_handler(Player::AGGREGATE, PlayerChild, player_descriptor())
        .unwrap();
    registry
        .policy(PlayerBumps::descriptor(), PlayerBumps)
        .unwrap();
    let registry = Arc::new(registry);
    let store = Mem::default();
    let log = Arc::new(MemoryDeadLetters::new());
    let sampled = Sampled {
        now: Timestamp {
            seconds: 1,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x72; 16]),
    };
    let kernel = Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let handled = runtime.block_on(kernel.handle_any(&store, decide(), &sampled));
    match handled {
        Ok(Answer::Accepted(Handled::Applied(_))) => {}
        Ok(_) => panic!("not applied"),
        Err(failure) => panic!("{failure:?}"),
    };
    let player = decide().cover.expect("the player's stream");
    let steps: Vec<(String, Vec<String>)> = [player, counter(root())]
        .iter()
        .map(|cover| (cover.aggregate.clone(), types_on(&store, cover)))
        .collect();
    assert_eq!(
        steps,
        [
            ("player".to_string(), vec![MOVE_DECIDED.to_string()]),
            (
                "counter".to_string(),
                vec!["toy.counter.v1.Bumped".to_string()]
            ),
        ]
    );
    assert!(log.letters().is_empty(), "{:?}", log.letters());
}

/// An aggregate's event set, as a policy's source reads it, is the aggregate's:
/// its name and the full names of its events.
#[test]
fn an_aggregate_is_its_own_event_source() {
    assert_eq!(<Counter as EventSource>::AGGREGATE, "counter");
    assert_eq!(
        <Counter as EventSource>::event_types(),
        ["toy.counter.v1.Bumped", "toy.counter.v1.Noted"]
    );
}

/// The re-fold digest of an aggregate that takes no snapshot (the counter,
/// whose state offers none) lists its streams with their heads, and no state: it
/// has no form of one to show, and a stand-in would compare nothing
/// (store-export-import.plan.md, section 5.3.2).
#[test]
fn a_digest_of_an_aggregate_with_no_snapshot_form_gives_no_state() {
    let registry = Arc::new(registry());
    let store = Mem::default();
    let sampled = Sampled {
        now: Timestamp {
            seconds: 1,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x72; 16]),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let kernel = Driven::new(Kernel::new(Settings::new(registry.clone())));
    runtime
        .block_on(kernel.handle::<Counter, _>(&store, bump(2), &sampled))
        .unwrap_or_else(|failure| panic!("{failure:?}"));
    let folded = runtime
        .block_on(kernel.fold_digest::<Counter, _>(&store))
        .expect("it folds");
    assert_eq!(
        folded.len(),
        2,
        "the counter and the counter its policy notes on"
    );
    assert!(
        folded.iter().all(|f| f.state.is_none() && f.head == 1),
        "{folded:?}"
    );
}

/// A hand-written state that keeps `State`'s defaults offers no snapshot:
/// its writes store none, though the kernel stores one at every write by
/// default, and it is registered as its anchor. Its restore refuses one,
/// naming the anchor: no build of it offered one.
#[test]
fn a_state_keeping_the_defaults_writes_no_snapshot_and_restores_none() {
    use ::angzarr_embedded::angzarr_ports::SnapshotStore;
    use ::angzarr_embedded::StreamRef;

    let registry = Arc::new(registry());
    let store = Mem::default();
    let sampled = Sampled {
        now: Timestamp {
            seconds: 1,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x73; 16]),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let kernel = Kernel::new(Settings::new(registry.clone()));
    let book = bump(3);
    let cover = book.cover.clone().expect("a cover");
    runtime
        .block_on(kernel.handle::<Counter, _>(&store, book, &sampled))
        .unwrap_or_else(|failure| panic!("{failure:?}"));
    let stream = StreamRef::try_from(&cover).expect("a stream");
    assert_eq!(runtime.block_on(store.read_snapshot(stream)), Ok(None));
    assert_eq!(
        registry.catalog().state(Counter::NAME).map(|s| s.type_name),
        Some("toy.counter.v1.CounterState".to_string())
    );

    let refused = State::restore(&mut Counter::default(), wire::CounterState { total: 3 });
    let refusal = refused.expect_err("the default restore refuses");
    assert_eq!(refusal.code(), "angzarr-embedded-not-snapshotted");
    assert_eq!(
        refusal,
        Report::of(&::angzarr_embedded::NotSnapshotted {
            anchor: "toy.counter.v1.CounterState".to_string()
        })
    );
}
