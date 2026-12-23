//! Toy aggregates for the kernel's tests, their payloads prost messages under
//! versioned packages, as hatpick's will be:
//!
//! - an **account**: a fee on every withdrawal, facts from a payment
//!   provider, an old command type (`toy.account.cmd.v0.Credit`, whole
//!   euros) and an old event type (`toy.account.v0.Credited`) that upcast
//!   to the current ones;
//! - a **shelf**: shaped like hatpick's `ListState`, a prost state that is
//!   its own snapshot form;
//! - a **ledger** a policy commands from the account, which refuses large
//!   amounts, for the chain. Its state is a plain Rust type whose snapshot
//!   form is a prost message, as a generated aggregate state's is.

use crate::Settings;
use std::convert::Infallible;
use std::fmt;
use std::sync::Arc;

pub use angzarr_ports::memory::MemoryStore;

use crate::angzarr_router::aggregate::{AggregateDispatch, CommandContext, Emit, InputArm};
use crate::markup::{Commands, PolicyContext};
use crate::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, Cover, EventPage,
    FactOrigin, FactPage, Handling, ReferenceBook, Sequence, Uuid,
};
use crate::{
    ids, pack, Aggregate, Any, Decoder, Misconfigured, Payload, PayloadError, Policy, Registry,
    Sampled, State, Timestamp, Upcaster,
};
use crate::{EventStore, ListStreams, PositionKey, PositionStore, Store, StreamRef};
use angzarr_proto_transport_distributed::v1 as wire;
use coded_diagnostic::{Arg, Diagnostic, Report};

/// The router-shaped error a kernel `failure` is: a coded key and its
/// args.
#[track_caller]
pub(crate) fn coded<R: fmt::Debug>(
    failure: &crate::Failure<R>,
) -> &crate::angzarr_router::error::CodedError {
    match failure {
        crate::Failure::Kernel(crate::KernelError::Router(coded)) => coded,
        other => panic!("the router's error, not {other:?}"),
    }
}

/// The calls of a service its test never makes: each named with its request
/// and its answer, and a panic if it is made.
macro_rules! never_called {
    ($($call:ident($request:ty) -> $answer:ty),+ $(,)?) => {
        $(fn $call<'a>(
            &'a self,
            _: &'a $request,
            _: $crate::angzarr_router::Deadline,
        ) -> $crate::angzarr_router::send::BoxFuture<
            'a,
            Result<$answer, $crate::angzarr_router::error::CodedError>,
        > {
            unreachable!("the test never calls {}", stringify!($call))
        })+
    };
}
pub(crate) use never_called;

/// A coordinator elsewhere that is never called: registering an aggregate
/// as its only routes to it.
pub(crate) struct Elsewhere;

impl wire::CommandHandlerCoordinatorService for Elsewhere {
    never_called! {
        handle(CommandBook) -> wire::CommandResult,
        record(ReferenceBook) -> wire::Accepted,
        handle_sync(wire::HandleSyncRequest) -> wire::CommandSyncResult,
        record_sync(wire::RecordSyncRequest) -> wire::AcceptedSync,
        handle_async(CommandBook) -> (),
    }
}

/// A message under `package`, with its `prost::Name`.
macro_rules! named {
    ($package:literal, $name:ident { $($(#[$attr:meta])* $field:ident : $ty:ty),* $(,)? }) => {
        #[derive(Clone, PartialEq, ::prost::Message)]
        pub struct $name {
            $($(#[$attr])* pub $field: $ty,)*
        }

        impl ::prost::Name for $name {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = $package;
        }
    };
}

/// A hand-written policy's `sends` ([`Named`]): the full names of the
/// given messages, built once.
macro_rules! sends {
    ($($ty:ty),* $(,)?) => {{
        static SENDS: ::std::sync::OnceLock<Vec<String>> = ::std::sync::OnceLock::new();
        SENDS
            .get_or_init(|| vec![$(<$ty as ::prost::Name>::full_name()),*])
            .as_slice()
    }};
}
pub(crate) use sends;

/// A hand-written policy's `input_aggregates` ([`Named`]), built once.
macro_rules! sources {
    ($($aggregate:literal),* $(,)?) => {{
        static SOURCES: ::std::sync::OnceLock<Vec<String>> = ::std::sync::OnceLock::new();
        SOURCES
            .get_or_init(|| vec![$($aggregate.to_string()),*])
            .as_slice()
    }};
}
pub(crate) use sources;

// ---------------------------------------------------------------- ids

/// A UUID whose first byte is `tag` and whose last bytes are `n`: ids of
/// different kinds never collide.
pub fn tagged(tag: u8, n: u128) -> Uuid {
    let mut bytes = n.to_be_bytes();
    bytes[0] = tag;
    Uuid::from_bytes(bytes)
}

/// Stream root `n`.
pub fn root(n: u128) -> Uuid {
    tagged(0x0a, n)
}

/// The client-supplied command id `n`.
pub fn command_id(n: u128) -> Uuid {
    tagged(0xc1, n)
}

/// The correlation `n`.
pub fn correlation(n: u128) -> Uuid {
    tagged(0x43, n)
}

/// The command id the application minted at `seconds` (a UUIDv7's
/// stand-in: the kernel never inspects a version).
pub fn minted(seconds: i64) -> Uuid {
    tagged(0x07, seconds as u128)
}

/// The instant `seconds` after the epoch.
pub fn instant(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

/// What the application sampled at `seconds`: that instant and the command
/// id it minted then.
pub fn at(seconds: i64) -> Sampled {
    Sampled {
        now: instant(seconds),
        command_id: minted(seconds),
    }
}

// ---------------------------------------------------------------- books

/// `aggregate`'s stream `n`, on the main timeline.
pub fn cover(aggregate: &str, n: u128) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root(n)),
        edition: None,
    }
}

/// `aggregate`'s stream `n` in `edition`.
pub fn cover_in(aggregate: &str, n: u128, edition: &str) -> Cover {
    Cover {
        edition: Some(edition.to_string()),
        ..cover(aggregate, n)
    }
}

/// A client's command to `cover`, with no ids and no expected sequence.
pub fn command(cover: Cover, payload: Any) -> CommandBook {
    CommandBook {
        cover: Some(cover),
        page: Some(CommandPage {
            payload: Some(payload),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            ..CommandPage::default()
        }),
    }
}

/// The toy payment provider's origin for `external_id`.
pub fn origin(external_id: &str) -> FactOrigin {
    FactOrigin {
        external_id: external_id.to_string(),
        description: "toy payments webhook".to_string(),
    }
}

/// A fact to `cover` from `external_id`, its id the one derived from its
/// origin (identity-and-streams.md §6.4), its correlation left to the
/// kernel.
pub fn fact(cover: Cover, payload: Any, external_id: &str) -> ReferenceBook {
    let origin = origin(external_id);
    ReferenceBook {
        cover: Some(cover),
        page: Some(FactPage {
            payload: Some(payload),
            fact_id: None,
            provenance: Some(fact_page::Provenance::External(origin)),
            correlation_id: None,
        }),
    }
}

/// Edits to a command's book, for building cases.
pub trait Edit: Sized {
    fn page_mut(&mut self) -> &mut CommandPage;

    /// With the client-supplied command id `n`.
    fn id(mut self, n: u128) -> Self {
        self.page_mut().command_id = Some(command_id(n));
        self
    }

    /// In the correlation `n`.
    fn correlated(mut self, n: u128) -> Self {
        self.page_mut().correlation_id = Some(correlation(n));
        self
    }

    /// A client's command expecting the stream at `sequence` (its
    /// `Handling`).
    fn expecting(mut self, sequence: u64) -> Self {
        if let Some(command_page::Provenance::Client(client)) = self.page_mut().provenance.as_mut()
        {
            client.handling = Some(Handling {
                expected_sequence: Some(Sequence::at(sequence)),
            });
        }
        self
    }
}

impl Edit for CommandBook {
    fn page_mut(&mut self) -> &mut CommandPage {
        self.page.get_or_insert_with(CommandPage::default)
    }
}

/// Edits to a fact's book, for building cases.
pub trait EditFact: Sized {
    fn page_mut(&mut self) -> &mut FactPage;

    /// In the correlation `n`.
    fn correlated(mut self, n: u128) -> Self {
        self.page_mut().correlation_id = Some(correlation(n));
        self
    }
}

impl EditFact for ReferenceBook {
    fn page_mut(&mut self) -> &mut FactPage {
        self.page.get_or_insert_with(FactPage::default)
    }
}

// ---------------------------------------------------------------- handlers

/// What a toy's handler reads besides the state and its input: the
/// router's `CommandContext` (the stream, the input's ids, a fact's
/// origin), the instant the kernel records at, and the aggregate's rules
/// version. (A fixture standing in for an aggregate's handlers.)
pub struct ToyCtx<'a, D: Aggregate> {
    pub stream: Cover,
    pub command_id: Uuid,
    pub correlation_id: Uuid,
    pub source: Option<FactOrigin>,
    pub recorded_at: Timestamp,
    pub rules_version: &'a str,
    pub aggregate: std::marker::PhantomData<fn() -> D>,
    /// The stream's next sequence.
    pub head: u64,
    /// Whether the stream had history.
    pub had_prior_events: bool,
    /// The expected sequence a client's command was sent with.
    pub expected_sequence: Option<u64>,
}

// ------------------------------------------------------ declared fixtures
//
// What angzarr-build generates from a component's proto, its descriptor,
// stood in for by the test components' Rust: each fixture trait below
// lists what the proto would declare, and [`Declares`] registers the
// component with the descriptor built from it, as a generated `register`
// does with the generated one (ruling R9: the kernel reads only the
// descriptor).

/// The rules version a test policy's or projector's descriptor carries.
pub const TOY_RULES: &str = "toy";

/// What a test aggregate's proto would declare: its rules version and its
/// commands', events' and facts' descriptors (none by default).
pub trait Declared: Aggregate {
    const RULES_VERSION: &'static str;

    fn commands() -> Vec<crate::v1::CommandDescriptor> {
        Vec::new()
    }

    fn events() -> Vec<crate::v1::EventDescriptor> {
        Vec::new()
    }

    fn facts() -> Vec<crate::v1::FactDescriptor> {
        Vec::new()
    }
}

/// What a test policy's proto would declare: its name and what it sends
/// (its sources are its `Policy` types').
pub trait DeclaredPolicy: Policy {
    const NAME: &'static str;
    const SENDS: &'static [crate::markup::TypeName];
}

/// A policy's descriptor: `name`, reading `inputs`, sending `sends` (full
/// names).
pub fn policy_descriptor<S: AsRef<str>>(
    name: &str,
    inputs: &[S],
    sends: &[S],
) -> crate::v1::ComponentDescriptor {
    let strings = |all: &[S]| all.iter().map(|s| s.as_ref().to_string()).collect();
    crate::v1::ComponentDescriptor {
        name: name.to_string(),
        rules_version: TOY_RULES.to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Policy(
            crate::v1::PolicyDescriptor {
                input_aggregates: strings(inputs),
                per_call: 0,
                sends: strings(sends),
            },
        )),
    }
}

/// A projector's descriptor: `name`, projecting `sources`.
pub fn projector_descriptor<S: AsRef<str>>(
    name: &str,
    sources: &[S],
) -> crate::v1::ComponentDescriptor {
    crate::v1::ComponentDescriptor {
        name: name.to_string(),
        rules_version: TOY_RULES.to_string(),
        kind: Some(crate::v1::component_descriptor::Kind::Projector(
            crate::v1::ProjectorDescriptor {
                input_aggregates: sources.iter().map(|s| s.as_ref().to_string()).collect(),
                accepts_resequenced: false,
                keeps_position: false,
                per_call: 0,
            },
        )),
    }
}

/// The descriptor test policy `P` stands in for.
pub fn declared_policy<P: DeclaredPolicy>() -> crate::v1::ComponentDescriptor {
    use crate::policy::EventSources;
    let inputs: Vec<&str> = <P::Sources as EventSources>::sources()
        .into_iter()
        .map(|(aggregate, _)| aggregate)
        .collect();
    let sends: Vec<String> = P::SENDS.iter().map(|t| t.full_name()).collect();
    let sends: Vec<&str> = sends.iter().map(String::as_str).collect();
    policy_descriptor(P::NAME, &inputs, &sends)
}

/// What a hand-written test projector or policy is declared as: what its
/// descriptor would say, were there a proto to generate it from. Its
/// service says none of it.
pub trait Named {
    fn name(&self) -> &str;

    fn input_aggregates(&self) -> &[String] {
        &[]
    }

    fn sends(&self) -> &[String] {
        &[]
    }

    /// Whether a projector keeps its own position (decision 14.172).
    fn keeps_position(&self) -> bool {
        false
    }
}

/// `projector` as a bus's subscription holds it.
pub fn held(
    projector: impl crate::angzarr_router::cpb::ProjectorService + Named + 'static,
) -> crate::Projector {
    let (name, keeps) = (projector.name().to_string(), projector.keeps_position());
    crate::Projector::new(name, projector).keeping_position(keeps)
}

impl Named for crate::angzarr_router::policy::PolicyDispatch {
    fn name(&self) -> &str {
        self.name()
    }

    fn input_aggregates(&self) -> &[String] {
        self.input_aggregates()
    }

    fn sends(&self) -> &[String] {
        self.sends()
    }
}

impl<P> Named for crate::angzarr_router::projector::ProjectorDispatch<P> {
    fn name(&self) -> &str {
        self.name()
    }
}

/// The descriptor a hand-written policy stands in for.
pub fn component_descriptor(policy: &impl Named) -> crate::v1::ComponentDescriptor {
    policy_descriptor(policy.name(), policy.input_aggregates(), policy.sends())
}

/// The toys' registry with test policy `P` registered as its descriptor
/// declares it: what a bus serves it from.
pub fn serving<P: DeclaredPolicy>(policy: P) -> Registry {
    let mut served = registry();
    served.policy(declared_policy::<P>(), policy).unwrap();
    served
}

/// The toys' registry with `policy`, a hand-written one, registered.
pub fn serving_component(
    policy: impl crate::angzarr_router::cpb::PolicyService + Named + 'static,
) -> Registry {
    let mut served = registry();
    (served.described_policy(component_descriptor(&policy), policy)).unwrap();
    served
}

/// The toys' registry with process manager `handler` registered as
/// `descriptor` declares it; refused as the registry refuses it.
pub fn serving_manager(
    descriptor: crate::v1::ComponentDescriptor,
    handler: impl crate::angzarr_router::cpb::CommandHandlerService + 'static,
) -> Result<Registry, Misconfigured> {
    let mut served = registry();
    served.described_process_manager(descriptor, handler)?;
    Ok(served)
}

/// Registering a test component with the descriptor its fixture traits
/// stand in for.
pub trait Declares {
    fn declared_policy<P: DeclaredPolicy>(
        &mut self,
        policy: P,
    ) -> Result<&mut Registry, Misconfigured>;

    /// A policy built as angzarr-router's dispatch table, its name,
    /// sources, target and sends its own.
    fn dispatch_policy(
        &mut self,
        table: crate::angzarr_router::policy::PolicyDispatch,
    ) -> Result<&mut Registry, Misconfigured>;

    /// A hand-written policy.
    fn component_policy(
        &mut self,
        policy: impl crate::angzarr_router::cpb::PolicyService + Named + 'static,
    ) -> Result<&mut Registry, Misconfigured>;

    /// A hand-written projector, of `sources`.
    fn handler_projector(
        &mut self,
        sources: &[&str],
        projector: impl crate::angzarr_router::cpb::ProjectorService + Named + 'static,
    ) -> Result<&mut Registry, Misconfigured>;
}

impl Declares for Registry {
    fn declared_policy<P: DeclaredPolicy>(
        &mut self,
        policy: P,
    ) -> Result<&mut Registry, Misconfigured> {
        self.policy(declared_policy::<P>(), policy)
    }

    fn dispatch_policy(
        &mut self,
        table: crate::angzarr_router::policy::PolicyDispatch,
    ) -> Result<&mut Registry, Misconfigured> {
        self.component_policy(table)
    }

    fn component_policy(
        &mut self,
        policy: impl crate::angzarr_router::cpb::PolicyService + Named + 'static,
    ) -> Result<&mut Registry, Misconfigured> {
        self.described_policy(component_descriptor(&policy), policy)
    }

    fn handler_projector(
        &mut self,
        sources: &[&str],
        projector: impl crate::angzarr_router::cpb::ProjectorService + Named + 'static,
    ) -> Result<&mut Registry, Misconfigured> {
        let mut descriptor = projector_descriptor(projector.name(), sources);
        if let Some(crate::v1::component_descriptor::Kind::Projector(declared)) =
            &mut descriptor.kind
        {
            declared.keeps_position = projector.keeps_position();
        }
        self.described_projector(descriptor, projector)
    }
}

/// A toy aggregate's handlers, written against the state: its command
/// handler, which may refuse (its rejection travels as the typed
/// [`ToyRefusal`], FAILED_PRECONDITION, and is kept for the caller), and
/// its fact handler, which may not. Registered on the router's table by
/// [`register`].
pub trait Toy: Declared {
    fn decide(
        cmd: &Self::Command,
        state: &Self::State,
        ctx: &ToyCtx<'_, Self>,
    ) -> Result<Vec<Self::Event>, Self::Rejection>;

    fn ingest(state: &Self::State, fact: &Self::Fact, ctx: &ToyCtx<'_, Self>) -> Vec<Self::Event> {
        let _ = (state, fact, ctx);
        unreachable!("{} takes no facts", Self::NAME)
    }
}

/// The router's context, with the kernel's instant and the aggregate's rules
/// version, as a toy reads it.
fn toy_ctx<'a, D: Declared>(cctx: &CommandContext) -> ToyCtx<'a, D> {
    ToyCtx {
        stream: cctx.cover.clone().unwrap_or_default(),
        command_id: cctx.input_id.clone().unwrap_or_default(),
        correlation_id: cctx.correlation_id.clone().unwrap_or_default(),
        source: match &cctx.arm {
            InputArm::Fact {
                provenance: Some(fact_page::Provenance::External(origin)),
            } => Some(origin.clone()),
            _ => None,
        },
        recorded_at: cctx.recorded_at.unwrap_or_default(),
        rules_version: D::RULES_VERSION,
        aggregate: std::marker::PhantomData,
        head: cctx.next_sequence,
        had_prior_events: cctx.had_prior_events,
        expected_sequence: match &cctx.arm {
            InputArm::Command {
                provenance: Some(command_page::Provenance::Client(client)),
            } => (client.handling.as_ref())
                .and_then(|handling| handling.expected_sequence.as_ref())
                .map(|sequence| sequence.sequence),
            _ => None,
        },
    }
}

named!(
    "toy.v1",
    ToyRefusal {
        /// The toy rejection's code.
        #[prost(string, tag = "1")]
        code: String,
    }
);

/// The full names of every event of `D` (its `Event`'s types): what a toy
/// declares each of its inputs may emit.
fn every_event<D: Aggregate>() -> Vec<String> {
    (<D::Event as Payload>::type_urls().iter())
        .map(|url| crate::type_name(url).to_string())
        .collect()
}

/// Every command of toy `D`, as its descriptor lists it: STRICT, declaring
/// the toy refusal every toy refuses with.
pub fn toy_commands<D: Aggregate>() -> Vec<crate::v1::CommandDescriptor> {
    use prost::Name as _;
    (<D::Command as Payload>::type_urls().iter())
        .map(|url| crate::v1::CommandDescriptor {
            type_name: crate::type_name(url).to_string(),
            conflict: crate::v1::ConflictMode::Unspecified as i32,
            refuses: vec![ToyRefusal::full_name()],
            emits: every_event::<D>(),
            ..Default::default()
        })
        .collect()
}

/// Command `command` (a full name) as a hand-written aggregate's
/// descriptor lists it: STRICT, refusing nothing, emitting `events` (full
/// names).
pub fn emitting(command: &str, events: &[&str]) -> crate::v1::CommandDescriptor {
    crate::v1::CommandDescriptor {
        type_name: command.to_string(),
        emits: events.iter().map(|e| e.to_string()).collect(),
        ..Default::default()
    }
}

/// Fact `fact` (a full name) as a hand-written aggregate's descriptor
/// lists it, emitting `events` (full names).
pub fn recording(fact: &str, events: &[&str]) -> crate::v1::FactDescriptor {
    crate::v1::FactDescriptor {
        type_name: fact.to_string(),
        emits: events.iter().map(|e| e.to_string()).collect(),
        ..Default::default()
    }
}

/// Every fact of toy `D`, as its descriptor lists it: emitting any of the
/// toy's events.
pub fn toy_facts<D: Aggregate>() -> Vec<crate::v1::FactDescriptor> {
    (<D::Fact as Payload>::type_urls().iter())
        .map(|url| crate::v1::FactDescriptor {
            type_name: crate::type_name(url).to_string(),
            emits: every_event::<D>(),
            ..Default::default()
        })
        .collect()
}

/// A toy's rejection as the typed refusal it travels as.
pub fn toy_refusal(rejection: &dyn Diagnostic) -> Any {
    pack(&ToyRefusal {
        code: rejection.code().to_string(),
    })
}

/// `D`'s handlers, on the router's table.
pub fn handlers<D: Toy>() -> impl FnOnce(AggregateDispatch<D::State>) -> AggregateDispatch<D::State>
{
    move |mut table| {
        for url in <D::Command as Payload>::type_urls() {
            table = table.on_command(crate::type_name(&url), decided::<D>);
        }
        for url in <D::Fact as Payload>::type_urls() {
            table = table.on_fact(crate::type_name(&url), move |any, state, cctx| {
                let fact = D::Fact::from_any(any).expect("the router routed it by type");
                let ctx = toy_ctx::<D>(cctx);
                let events = D::ingest(state, &fact, &ctx);
                Ok(angzarr_router::aggregate::FactEmit::of(
                    events.iter().map(Payload::to_any),
                ))
            });
        }
        table
    }
}

/// Toy `D`'s decision on command `any` over `state`, as the router hands
/// it: its events, or its refusal.
fn decided<D: Toy>(
    any: &Any,
    state: &D::State,
    cctx: &CommandContext,
) -> Result<Emit<D::State>, angzarr_router::error::HandlerError> {
    let cmd = D::Command::from_any(any).expect("the router routed it by type");
    let ctx = toy_ctx::<D>(cctx);
    match D::decide(&cmd, state, &ctx) {
        Ok(events) => Ok(Emit::of(events.iter().map(Payload::to_any))),
        Err(rejection) => {
            let refusal = toy_refusal(&rejection);
            Err(crate::rejection(rejection, refusal))
        }
    }
}

/// Register toy `D` with `upcaster`, its handlers [`handlers`].
pub fn register<D: Toy>(registry: &mut Registry, upcaster: Upcaster) -> Result<(), Misconfigured> {
    registry
        .register::<D>(crate::toys::generated::<D>(), upcaster, handlers::<D>())
        .map(drop)
}

/// The descriptor angzarr-build generates for typed aggregate `D` when a
/// handler the kernel does not build serves it, under `rules_version`.
pub fn descriptor_of<D: Declared>(rules_version: &str) -> crate::v1::ComponentDescriptor {
    use crate::v1::component_descriptor::Kind;
    let state = Some(crate::markup::state_descriptor::<<D::State as State>::Anchor>());
    crate::v1::ComponentDescriptor {
        name: D::NAME.to_string(),
        rules_version: rules_version.to_string(),
        kind: Some(Kind::Aggregate(crate::v1::AggregateDescriptor {
            aggregate: D::NAME.to_string(),
            state,
            commands: D::commands(),
            events: D::events(),
            facts: D::facts(),
        })),
    }
}

/// The descriptor angzarr-build generates for aggregate `D` from its
/// proto, at its rules version: what registers a toy, a component written
/// by hand ([`Registry::register`]). (A fixture standing in for the
/// generated descriptor: the toy's declarations, as its Rust lists them.)
pub fn generated<D: Declared>() -> crate::v1::ComponentDescriptor {
    descriptor_of::<D>(D::RULES_VERSION)
}

/// The registry every test runs: the three toys, each with an upcaster
/// that has no rules (registering the account's v0 rules is
/// [`registry_with_upcasters`]'s).
pub fn registry() -> Registry {
    let mut registry = Registry::new();
    register::<Account>(&mut registry, Upcaster::new("account-upcaster", "account")).unwrap();
    register::<Shelf>(&mut registry, Upcaster::new("shelf-upcaster", "shelf")).unwrap();
    register::<Ledger>(&mut registry, Upcaster::new("ledger-upcaster", "ledger")).unwrap();
    registry
}

/// The account and the ledger, the ledger answering every record as `how`
/// (a handler's fault, a retryable failure, its own ABORTED): what a
/// policy's or a process manager's command meets at a ledger that cannot
/// take it.
pub fn failing_ledger(how: fn() -> angzarr_router::error::HandlerError) -> Registry {
    let mut registry = Registry::new();
    register::<Account>(&mut registry, Upcaster::new("account-upcaster", "account")).unwrap();
    let upcaster = Upcaster::new("ledger-upcaster", "ledger");
    registry
        .register::<Ledger>(generated::<Ledger>(), upcaster, move |mut table| {
            for url in <ledger::Record as Payload>::type_urls() {
                table = table.on_command(crate::type_name(&url), move |_, _, _| Err(how()));
            }
            table
        })
        .unwrap();
    registry
}

/// [`failing_ledger`], but the ledger answers `how` to its first record
/// alone and decides every later one as the toy does: of two steps relayed
/// to it, the first fails on its own, before any write, and only the
/// second reaches the store.
pub fn ledger_failing_first(how: fn() -> angzarr_router::error::HandlerError) -> Registry {
    let account = Upcaster::new("account-upcaster", "account");
    ledger_failing_first_upcasting(how, account)
}

/// [`ledger_failing_first`], the account upcasting through `account`.
pub fn ledger_failing_first_upcasting(
    how: fn() -> angzarr_router::error::HandlerError,
    account: Upcaster,
) -> Registry {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut registry = Registry::new();
    register::<Account>(&mut registry, account).unwrap();
    let failed = std::sync::Arc::new(AtomicBool::new(false));
    let upcaster = Upcaster::new("ledger-upcaster", "ledger");
    registry
        .register::<Ledger>(generated::<Ledger>(), upcaster, move |mut table| {
            for url in <ledger::Record as Payload>::type_urls() {
                let failed = std::sync::Arc::clone(&failed);
                table =
                    table.on_command(crate::type_name(&url), move |any, state, cctx| match failed
                        .swap(true, Ordering::SeqCst)
                    {
                        false => Err(how()),
                        true => decided::<Ledger>(any, state, cctx),
                    });
            }
            table
        })
        .unwrap();
    registry
}

/// [`registry`], the account upcasting its v0 command and event.
pub fn registry_with_upcasters() -> Registry {
    let mut registry = Registry::new();
    register::<Account>(&mut registry, account_upcaster()).unwrap();
    register::<Shelf>(&mut registry, Upcaster::new("shelf-upcaster", "shelf")).unwrap();
    register::<Ledger>(&mut registry, Upcaster::new("ledger-upcaster", "ledger")).unwrap();
    registry
}

// ---------------------------------------------------------------- domain types

/// The ledger's command and the toys' refusal as domain types, each beside
/// the wire message it travels as ([`crate::markup::DomainMessage`]): what
/// markup's typed readers (a refused policy's command and refusal, a typed
/// refusal's object, `decode_message`) take. (A fixture standing in for
/// angzarr-codegen's domain layer.)
pub mod domain {
    use crate::markup::DomainMessage;
    use crate::WireError;

    /// The ledger's `Record`, as a domain type.
    #[derive(Clone, PartialEq, Debug)]
    pub struct Record {
        pub source_sequence: u64,
        pub cents: i64,
    }

    impl DomainMessage for Record {
        type Wire = super::ledger::Record;

        fn to_wire(&self) -> super::ledger::Record {
            super::ledger::Record {
                source_sequence: self.source_sequence,
                cents: self.cents,
            }
        }

        fn from_wire(wire: super::ledger::Record) -> Result<Self, WireError> {
            Ok(Record {
                source_sequence: wire.source_sequence,
                cents: wire.cents,
            })
        }
    }

    /// The toys' refusal, as a domain type: one with no code is no
    /// refusal, so a wire value without one is refused.
    #[derive(Clone, PartialEq, Debug)]
    pub struct Refusal {
        pub code: String,
    }

    impl DomainMessage for Refusal {
        type Wire = super::ToyRefusal;

        fn to_wire(&self) -> super::ToyRefusal {
            super::ToyRefusal {
                code: self.code.clone(),
            }
        }

        fn from_wire(wire: super::ToyRefusal) -> Result<Self, WireError> {
            match wire.code.is_empty() {
                true => Err(WireError::Missing {
                    message: "toy.v1.ToyRefusal",
                    field: "code",
                }),
                false => Ok(Refusal { code: wire.code }),
            }
        }
    }
}

// ---------------------------------------------------------------- the account

pub mod account {
    use std::collections::BTreeMap;

    named!("toy.account.v1", AccountState {
        #[prost(bool, tag = "1")] open: bool,
        #[prost(int64, tag = "2")] cents: i64,
        #[prost(int64, tag = "3")] unmatched: i64,
        /// Received payments, by external id, with what ingest's context said.
        #[prost(btree_map = "string, message", tag = "4")] received: BTreeMap<String, super::account::Received>,
    });

    // Current events.
    named!("toy.account.v1", Opened {});
    named!(
        "toy.account.v1",
        Deposited {
            #[prost(int64, tag = "1")]
            cents: i64,
        }
    );
    named!(
        "toy.account.v1",
        Withdrew {
            #[prost(int64, tag = "1")]
            cents: i64,
        }
    );
    // A payment, ingested: what the fact said and what ingest's read-only
    // context said about it.
    named!(
        "toy.account.v1",
        Received {
            #[prost(int64, tag = "1")]
            cents: i64,
            #[prost(string, tag = "2")]
            external_id: String,
            #[prost(int64, tag = "3")]
            recorded_seconds: i64,
            #[prost(string, tag = "4")]
            rules_version: String,
            #[prost(bool, tag = "5")]
            matched: bool,
        }
    );

    /// The old deposit event: whole euros.
    pub mod v0 {
        named!(
            "toy.account.v0",
            Credited {
                #[prost(int64, tag = "1")]
                euros: i64,
            }
        );
    }

    // Commands.
    pub mod cmd {
        named!("toy.account.cmd.v1", Open {});
        named!(
            "toy.account.cmd.v1",
            Deposit {
                #[prost(int64, tag = "1")]
                cents: i64,
            }
        );
        named!(
            "toy.account.cmd.v1",
            Withdraw {
                #[prost(int64, tag = "1")]
                cents: i64,
            }
        );
        // Withdraws everything, or nothing if the balance is 0: a
        // decision that may emit no events.
        named!("toy.account.cmd.v1", Sweep {});

        /// The old command: whole euros. Upcast to `Deposit`
        /// (discouraged, here to pin that it works).
        pub mod v0 {
            named!(
                "toy.account.cmd.v0",
                Credit {
                    #[prost(int64, tag = "1")]
                    euros: i64,
                }
            );
        }
    }

    /// Facts from the payment provider.
    pub mod fact {
        named!(
            "toy.account.fact.v1",
            PaymentReceived {
                #[prost(int64, tag = "1")]
                cents: i64,
            }
        );
    }

    /// A type no account code knows: written by a later release, say.
    pub mod v9 {
        named!(
            "toy.account.v9",
            Bonus {
                #[prost(int64, tag = "1")]
                cents: i64,
            }
        );
    }
}

use account::AccountState;

/// The fee taken from every withdrawal, in cents.
pub const FEE: i64 = 1;

/// v0 → v1 for the command and the event, both in cents.
pub fn account_upcaster() -> Upcaster {
    Upcaster::new("account-upcaster", "account")
        .rule::<account::cmd::v0::Credit, account::cmd::Deposit>(|c| {
            Ok(account::cmd::Deposit {
                cents: c.euros * 100,
            })
        })
        .rule::<account::v0::Credited, account::Deposited>(|c| {
            Ok(account::Deposited {
                cents: c.euros * 100,
            })
        })
}

/// The account's state, its own snapshot form, described by its type name.
/// (A fixture standing in for generated code.)
impl State for AccountState {
    /// A prost state is its own anchor, and takes snapshots of itself.
    type Anchor = Self;

    fn snapshot(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn restore(&mut self, anchor: Self) -> Result<(), Report> {
        *self = anchor;
        Ok(())
    }
}

pub struct Account;

#[derive(Clone, PartialEq, Debug)]
pub enum AccountCmd {
    Open,
    Deposit(i64),
    Withdraw(i64),
    Sweep,
}

#[derive(Clone, PartialEq, Debug)]
pub enum AccountFact {
    PaymentReceived(i64),
}

#[derive(Clone, PartialEq, Debug)]
pub enum AccountEvent {
    Opened,
    Deposited(i64),
    Withdrew(i64),
    Received(account::Received),
}

impl Payload for AccountCmd {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            AccountCmd::Open => pack(&account::cmd::Open {}),
            AccountCmd::Deposit(cents) => pack(&account::cmd::Deposit { cents: *cents }),
            AccountCmd::Withdraw(cents) => pack(&account::cmd::Withdraw { cents: *cents }),
            AccountCmd::Sweep => pack(&account::cmd::Sweep {}),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        account_commands().decode(any)
    }

    fn type_urls() -> Vec<String> {
        account_commands().type_urls()
    }
}

fn account_commands() -> Decoder<AccountCmd> {
    Decoder::new()
        .on::<account::cmd::Open>(|_| AccountCmd::Open)
        .on::<account::cmd::Deposit>(|d| AccountCmd::Deposit(d.cents))
        .on::<account::cmd::Withdraw>(|w| AccountCmd::Withdraw(w.cents))
        .on::<account::cmd::Sweep>(|_| AccountCmd::Sweep)
}

impl Payload for AccountFact {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            AccountFact::PaymentReceived(cents) => {
                pack(&account::fact::PaymentReceived { cents: *cents })
            }
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        account_facts().decode(any)
    }

    fn type_urls() -> Vec<String> {
        account_facts().type_urls()
    }
}

fn account_facts() -> Decoder<AccountFact> {
    Decoder::new().on::<account::fact::PaymentReceived>(|p| AccountFact::PaymentReceived(p.cents))
}

impl Payload for AccountEvent {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            AccountEvent::Opened => pack(&account::Opened {}),
            AccountEvent::Deposited(cents) => pack(&account::Deposited { cents: *cents }),
            AccountEvent::Withdrew(cents) => pack(&account::Withdrew { cents: *cents }),
            AccountEvent::Received(r) => pack(r),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        account_events().decode(any)
    }

    fn type_urls() -> Vec<String> {
        account_events().type_urls()
    }
}

pub fn account_events() -> Decoder<AccountEvent> {
    Decoder::new()
        .on::<account::Opened>(|_| AccountEvent::Opened)
        .on::<account::Deposited>(|d| AccountEvent::Deposited(d.cents))
        .on::<account::Withdrew>(|w| AccountEvent::Withdrew(w.cents))
        .on::<account::Received>(AccountEvent::Received)
}

#[derive(Clone, PartialEq, Debug)]
pub enum Refused {
    AlreadyOpen,
    NotOpen,
    Overdrawn { short: i64 },
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Refused::AlreadyOpen => f.write_str("the account is already open"),
            Refused::NotOpen => f.write_str("the account is not open"),
            Refused::Overdrawn { short } => write!(f, "{short} cents short"),
        }
    }
}

impl Diagnostic for Refused {
    fn code(&self) -> &str {
        match self {
            Refused::AlreadyOpen => "toy-account-already-open",
            Refused::NotOpen => "toy-account-not-open",
            Refused::Overdrawn { .. } => "toy-account-overdrawn",
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match *self {
            Refused::Overdrawn { short } => vec![("short", short.into())],
            _ => vec![],
        }
    }
}

thread_local! {
    /// How many account events this thread has folded ([`Account`]'s
    /// `apply`): what a test of how often a step folds counts.
    pub static APPLIED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Aggregate for Account {
    type State = AccountState;
    type Command = AccountCmd;
    type Fact = AccountFact;
    type Event = AccountEvent;
    type Rejection = Refused;

    const NAME: &'static str = "account";

    fn apply(s: &mut AccountState, e: &AccountEvent, _: &crate::PageContext<'_>) {
        APPLIED.with(|applied| applied.set(applied.get() + 1));
        match e {
            AccountEvent::Opened => s.open = true,
            AccountEvent::Deposited(cents) => s.cents += cents,
            AccountEvent::Withdrew(cents) => s.cents -= cents + FEE,
            AccountEvent::Received(r) => {
                if r.matched {
                    s.cents += r.cents;
                } else {
                    s.unmatched += r.cents;
                }
                s.received.insert(r.external_id.clone(), r.clone());
            }
        }
    }
}

impl crate::toys::Declared for Account {
    const RULES_VERSION: &'static str = "v2";
    fn commands() -> Vec<crate::v1::CommandDescriptor> {
        toy_commands::<Self>()
    }
    fn facts() -> Vec<crate::v1::FactDescriptor> {
        toy_facts::<Self>()
    }
}

impl Toy for Account {
    fn decide(
        cmd: &AccountCmd,
        s: &AccountState,
        _: &ToyCtx<'_, Self>,
    ) -> Result<Vec<AccountEvent>, Refused> {
        Ok(match *cmd {
            AccountCmd::Open => {
                if s.open {
                    return Err(Refused::AlreadyOpen);
                }
                vec![AccountEvent::Opened]
            }
            AccountCmd::Deposit(cents) => {
                if !s.open {
                    return Err(Refused::NotOpen);
                }
                vec![AccountEvent::Deposited(cents)]
            }
            AccountCmd::Withdraw(cents) => {
                let total = cents + FEE;
                if total > s.cents {
                    return Err(Refused::Overdrawn {
                        short: total - s.cents,
                    });
                }
                vec![AccountEvent::Withdrew(cents)]
            }
            AccountCmd::Sweep => {
                let all = s.cents - FEE;
                match all > 0 {
                    true => vec![AccountEvent::Withdrew(all)],
                    false => Vec::new(),
                }
            }
        })
    }

    /// A payment is recorded whether or not the account is open (never
    /// refused), with what the context says about it. A payment of a
    /// negative amount is a provider bug this toy does not handle: it
    /// panics, standing in for a fact handler's bug.
    fn ingest(s: &AccountState, fact: &AccountFact, ctx: &ToyCtx<'_, Self>) -> Vec<AccountEvent> {
        let AccountFact::PaymentReceived(cents) = *fact;
        assert!(cents >= 0, "toy ingest bug: a negative payment");
        // What the rest of the context says, pinned here: a wrong value is a
        // panic, so the fact tests fail on it.
        assert_eq!(ctx.stream.aggregate, "account");
        // An outside system's fact is identified by its external id; a
        // produced one (a policy's fact, a refusal fact) by its stamp, its
        // text standing in for the external id.
        let external_id = match &ctx.source {
            Some(source) => {
                assert_eq!(ctx.command_id, ids::external_fact_id(&source.external_id));
                source.external_id.clone()
            }
            None => ctx.command_id.to_string(),
        };
        assert!(ctx.correlation_id.is_well_formed());
        vec![AccountEvent::Received(account::Received {
            cents,
            external_id,
            recorded_seconds: ctx.recorded_at.seconds,
            rules_version: ctx.rules_version.to_string(),
            matched: s.open,
        })]
    }
}

// ---------------------------------------------------------------- a shelf

pub mod shelf {
    use std::collections::BTreeMap;

    // The state, as if generated from
    //
    // ```text
    // message ShelfState {
    //   map<string, int64> items = 1;
    //   repeated string columns = 2;
    //   Settings settings = 3;
    //   string notes = 4;
    // }
    // ```
    named!("toy.shelf.v1", ShelfState {
        #[prost(btree_map = "string, int64", tag = "1")] items: BTreeMap<String, i64>,
        #[prost(string, repeated, tag = "2")] columns: Vec<String>,
        #[prost(message, optional, tag = "3")] settings: Option<Settings>,
        #[prost(string, tag = "4")] notes: String,
    });
    named!(
        "toy.shelf.v1",
        Settings {
            #[prost(uint32, tag = "1")]
            cooldown_days: u32,
        }
    );

    // Commands.
    named!(
        "toy.shelf.cmd.v1",
        Set {
            #[prost(string, tag = "1")]
            item: String,
            #[prost(int64, tag = "2")]
            count: i64,
            /// Unread: kept so the wire shape is as before.
            #[prost(bool, tag = "3")]
            resolve: bool,
        }
    );
    named!("toy.shelf.cmd.v1", Columns {
        #[prost(string, repeated, tag = "1")] columns: Vec<String>,
    });
    named!(
        "toy.shelf.cmd.v1",
        Cooldown {
            #[prost(uint32, tag = "1")]
            days: u32,
        }
    );
    named!(
        "toy.shelf.cmd.v1",
        Note {
            #[prost(string, tag = "1")]
            note: String,
        }
    );

    // Events.
    named!("toy.shelf.v1", WasSet {
        #[prost(string, tag = "1")] item: String,
        #[prost(int64, tag = "2")] count: i64,
        /// Unset: kept so the wire shape is as before.
        #[prost(uint64, optional, tag = "3")] window: Option<u64>,
    });
    named!("toy.shelf.v1", ColumnsSet {
        #[prost(string, repeated, tag = "1")] columns: Vec<String>,
    });
    named!(
        "toy.shelf.v1",
        CooldownSet {
            #[prost(uint32, tag = "1")]
            days: u32,
        }
    );
    named!(
        "toy.shelf.v1",
        Noted {
            #[prost(string, tag = "1")]
            note: String,
        }
    );
}

pub use shelf::ShelfState;

/// **A test fixture standing in for generated code**: what angzarr's
/// generator emits for `ShelfState`. Never hand-write this for a real
/// aggregate.
impl State for ShelfState {
    /// A prost state is its own anchor, and takes snapshots of itself.
    type Anchor = Self;

    fn snapshot(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn restore(&mut self, anchor: Self) -> Result<(), Report> {
        *self = anchor;
        Ok(())
    }
}

pub struct Shelf;

#[derive(Clone, PartialEq, Debug)]
pub enum ShelfCmd {
    Set(shelf::Set),
    Columns(Vec<String>),
    Cooldown(u32),
    Note(String),
}

#[derive(Clone, PartialEq, Debug)]
pub enum ShelfEvent {
    WasSet(shelf::WasSet),
    ColumnsSet(Vec<String>),
    CooldownSet(u32),
    Noted(String),
}

/// Set `item` to `count`.
pub fn set(item: &str, count: i64) -> Any {
    pack(&shelf::Set {
        item: item.to_string(),
        count,
        resolve: true,
    })
}

impl Payload for ShelfCmd {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            ShelfCmd::Set(set) => pack(set),
            ShelfCmd::Columns(columns) => pack(&shelf::Columns {
                columns: columns.clone(),
            }),
            ShelfCmd::Cooldown(days) => pack(&shelf::Cooldown { days: *days }),
            ShelfCmd::Note(note) => pack(&shelf::Note { note: note.clone() }),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Decoder::new()
            .on::<shelf::Set>(ShelfCmd::Set)
            .on::<shelf::Columns>(|c| ShelfCmd::Columns(c.columns))
            .on::<shelf::Cooldown>(|c| ShelfCmd::Cooldown(c.days))
            .on::<shelf::Note>(|n| ShelfCmd::Note(n.note))
            .decode(any)
    }

    fn type_urls() -> Vec<String> {
        Decoder::<ShelfCmd>::new()
            .on::<shelf::Set>(ShelfCmd::Set)
            .on::<shelf::Columns>(|c| ShelfCmd::Columns(c.columns))
            .on::<shelf::Cooldown>(|c| ShelfCmd::Cooldown(c.days))
            .on::<shelf::Note>(|n| ShelfCmd::Note(n.note))
            .type_urls()
    }
}

fn shelf_events() -> Decoder<ShelfEvent> {
    Decoder::new()
        .on::<shelf::WasSet>(ShelfEvent::WasSet)
        .on::<shelf::ColumnsSet>(|c| ShelfEvent::ColumnsSet(c.columns))
        .on::<shelf::CooldownSet>(|c| ShelfEvent::CooldownSet(c.days))
        .on::<shelf::Noted>(|n| ShelfEvent::Noted(n.note))
}

impl Payload for ShelfEvent {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            ShelfEvent::WasSet(set) => pack(set),
            ShelfEvent::ColumnsSet(columns) => pack(&shelf::ColumnsSet {
                columns: columns.clone(),
            }),
            ShelfEvent::CooldownSet(days) => pack(&shelf::CooldownSet { days: *days }),
            ShelfEvent::Noted(note) => pack(&shelf::Noted { note: note.clone() }),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        shelf_events().decode(any)
    }

    fn type_urls() -> Vec<String> {
        shelf_events().type_urls()
    }
}

impl Aggregate for Shelf {
    type State = ShelfState;
    type Command = ShelfCmd;
    type Fact = Infallible;
    type Event = ShelfEvent;
    type Rejection = Infallible;

    const NAME: &'static str = "shelf";

    fn apply(s: &mut ShelfState, e: &ShelfEvent, _: &crate::PageContext<'_>) {
        match e {
            ShelfEvent::WasSet(set) => {
                s.items.insert(set.item.clone(), set.count);
            }
            ShelfEvent::ColumnsSet(columns) => s.columns = columns.clone(),
            ShelfEvent::CooldownSet(days) => {
                s.settings
                    .get_or_insert_with(Default::default)
                    .cooldown_days = *days
            }
            ShelfEvent::Noted(note) => s.notes = note.clone(),
        }
    }
}

impl crate::toys::Declared for Shelf {
    const RULES_VERSION: &'static str = "v1";
    fn commands() -> Vec<crate::v1::CommandDescriptor> {
        toy_commands::<Self>()
    }
    fn facts() -> Vec<crate::v1::FactDescriptor> {
        toy_facts::<Self>()
    }
}

impl Toy for Shelf {
    fn decide(
        cmd: &ShelfCmd,
        _: &ShelfState,
        _: &ToyCtx<'_, Self>,
    ) -> Result<Vec<ShelfEvent>, Infallible> {
        let event = match cmd {
            ShelfCmd::Set(set) => ShelfEvent::WasSet(shelf::WasSet {
                item: set.item.clone(),
                count: set.count,
                window: None,
            }),
            ShelfCmd::Columns(columns) => ShelfEvent::ColumnsSet(columns.clone()),
            ShelfCmd::Cooldown(days) => ShelfEvent::CooldownSet(*days),
            ShelfCmd::Note(note) => ShelfEvent::Noted(note.clone()),
        };
        Ok(vec![event])
    }
}

// ---------------------------------------------------------------- a ledger

pub mod ledger {
    named!(
        "toy.ledger.v1",
        LedgerSnapshot {
            /// The next account sequence the ledger is owed: its position.
            #[prost(uint64, tag = "1")]
            next_source: u64,
            #[prost(int64, tag = "2")]
            total: i64,
        }
    );
    named!(
        "toy.ledger.cmd.v1",
        Record {
            #[prost(uint64, tag = "1")]
            source_sequence: u64,
            #[prost(int64, tag = "2")]
            cents: i64,
        }
    );
    named!(
        "toy.ledger.v1",
        Recorded {
            #[prost(uint64, tag = "1")]
            source_sequence: u64,
            #[prost(int64, tag = "2")]
            cents: i64,
        }
    );
}

/// The ledger's state, a domain type: its total is never negative, so a
/// snapshot claiming one is not a ledger.
#[derive(Clone, Default, PartialEq, Debug)]
pub struct LedgerState {
    /// The next account sequence the ledger is owed: its position.
    pub next_source: u64,
    pub total: i64,
}

/// A total below zero: the reason a ledger snapshot is refused.
#[derive(Clone, PartialEq, Debug)]
pub struct NegativeTotal {
    pub total: i64,
}

impl fmt::Display for NegativeTotal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a ledger total of {} is negative", self.total)
    }
}

impl Diagnostic for NegativeTotal {
    fn code(&self) -> &str {
        "toy-ledger-negative-total"
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("total", self.total.into())]
    }
}

/// The ledger's state, anchored on its snapshot message: a state that is
/// not its anchor, so its snapshot is a conversion, and a restore may
/// refuse what the wire holds.
impl State for LedgerState {
    type Anchor = ledger::LedgerSnapshot;

    fn snapshot(&self) -> Option<ledger::LedgerSnapshot> {
        Some(ledger::LedgerSnapshot {
            next_source: self.next_source,
            total: self.total,
        })
    }

    fn restore(&mut self, anchor: ledger::LedgerSnapshot) -> Result<(), Report> {
        if anchor.total < 0 {
            return Err(Report::of(&NegativeTotal {
                total: anchor.total,
            }));
        }
        *self = LedgerState {
            next_source: anchor.next_source,
            total: anchor.total,
        };
        Ok(())
    }
}

pub struct Ledger;

/// Deposits above this are refused by the ledger: a rejection three steps
/// from nowhere, for the chain.
pub const LEDGER_LIMIT: i64 = 1_000;

#[derive(Clone, PartialEq, Debug)]
pub struct TooLarge;

impl fmt::Display for TooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("too large for the ledger")
    }
}

impl Diagnostic for TooLarge {
    fn code(&self) -> &str {
        "toy-ledger-too-large"
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![]
    }
}

impl Payload for ledger::Record {
    fn to_any(&self) -> Any {
        pack(self)
    }

    fn to_message(&self) -> crate::Message {
        crate::Message::new(self.to_any().type_url, self.clone())
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Decoder::new().on::<ledger::Record>(|r| r).decode(any)
    }

    fn type_urls() -> Vec<String> {
        vec!["/toy.ledger.cmd.v1.Record".to_string()]
    }
}

impl Payload for ledger::Recorded {
    fn to_any(&self) -> Any {
        pack(self)
    }

    fn to_message(&self) -> crate::Message {
        crate::Message::new(self.to_any().type_url, self.clone())
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Decoder::new().on::<ledger::Recorded>(|r| r).decode(any)
    }

    fn type_urls() -> Vec<String> {
        vec!["/toy.ledger.v1.Recorded".to_string()]
    }
}

impl Aggregate for Ledger {
    type State = LedgerState;
    type Command = ledger::Record;
    type Fact = Infallible;
    type Event = ledger::Recorded;
    type Rejection = TooLarge;

    const NAME: &'static str = "ledger";

    fn apply(s: &mut LedgerState, e: &ledger::Recorded, _: &crate::PageContext<'_>) {
        s.next_source = e.source_sequence + 1;
        s.total += e.cents;
    }
}

impl crate::toys::Declared for Ledger {
    const RULES_VERSION: &'static str = "v1";
    fn commands() -> Vec<crate::v1::CommandDescriptor> {
        toy_commands::<Self>()
    }
    fn facts() -> Vec<crate::v1::FactDescriptor> {
        toy_facts::<Self>()
    }
}

impl Toy for Ledger {
    fn decide(
        cmd: &ledger::Record,
        _: &LedgerState,
        _: &ToyCtx<'_, Self>,
    ) -> Result<Vec<ledger::Recorded>, TooLarge> {
        if cmd.cents > LEDGER_LIMIT {
            return Err(TooLarge);
        }
        Ok(vec![ledger::Recorded {
            source_sequence: cmd.source_sequence,
            cents: cmd.cents,
        }])
    }
}

/// The ledger every account books into.
pub fn ledger_root() -> Uuid {
    ids::compute_root("ledger", "main").unwrap()
}

/// Account deposits → the ledger.
pub struct Bookkeeping;

impl Policy for Bookkeeping {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let event = event.any();
        let cents = match AccountEvent::from_any(event) {
            Ok(AccountEvent::Deposited(cents)) => cents,
            Ok(_) => 0,
            Err(_) => return Ok(None),
        };
        let record = ledger::Record {
            source_sequence: trigger_sequence(ctx),
            cents,
        };
        Ok(Some(
            Commands::<Ledger>::none()
                .send(ledger_root(), &record)
                .into_outputs(),
        ))
    }
}

impl crate::toys::DeclaredPolicy for Bookkeeping {
    const NAME: &'static str = "bookkeeping";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

/// Two ledgers per account event, a `Record` of 0 cents to each, in that
/// order: one step of a policy with several outputs (orders indexed in
/// target order).
pub struct TwoLedgers;

impl Policy for TwoLedgers {
    type Sources = Account;
    fn on_event(
        &self,
        _: &crate::markup::Received<'_>,
        ctx: &PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let record = ledger::Record {
            source_sequence: trigger_sequence(ctx),
            cents: 0,
        };
        let commands = Commands::<Ledger>::none()
            .send(two_ledgers_root(0), &record)
            .send(two_ledgers_root(1), &record);
        Ok(Some(commands.into_outputs()))
    }
}

impl crate::toys::DeclaredPolicy for TwoLedgers {
    const NAME: &'static str = "two-ledgers";
    const SENDS: &'static [crate::markup::TypeName] = &[
        crate::markup::TypeName::of::<ledger::Record>(),
        crate::markup::TypeName::of::<account::fact::PaymentReceived>(),
    ];
}

/// The root of the `n`th of [`TwoLedgers`]' ledgers.
pub fn two_ledgers_root(n: u8) -> Uuid {
    ids::compute_root("ledger", &n.to_string()).unwrap()
}

/// The `n`th of [`TwoLedgers`]' ledgers.
pub fn two_ledgers(n: u8) -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(two_ledgers_root(n)),
        edition: None,
    }
}

/// The plain sequence of the event `ctx`'s policy reacts to.
pub fn trigger_sequence(ctx: &PolicyContext) -> u64 {
    ctx.trigger().sequence.as_ref().map_or(0, |s| s.sequence)
}

// ---------------------------------------------------------------- running

/// Handle `book` through the kernel over `store`, its reactions run on the
/// bus sync inline as an App given no bus runs them
/// ([`crate::Driven`]), logging dead letters to nowhere the test
/// reads.
pub fn handle<D: Aggregate>(
    store: &impl Fed,
    registry: &Arc<Registry>,
    book: CommandBook,
    sampled: &Sampled,
) -> Result<crate::Answer, crate::Failure<Infallible>> {
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = crate::Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    let driven = crate::Driven::new(kernel);
    driven.handle::<D, _>(store, book, sampled).ready()
}

/// Record `book` through the kernel over `store`, as [`handle`] handles a
/// command.
pub fn record<D: Aggregate>(
    store: &impl Fed,
    registry: &Arc<Registry>,
    book: ReferenceBook,
    sampled: &Sampled,
) -> Result<crate::Handled, crate::Failure<Infallible>> {
    let log = Arc::new(crate::MemoryDeadLetters::new());
    let kernel = crate::Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    let driven = crate::Driven::new(kernel);
    driven.record::<D, _>(store, book, sampled).ready()
}

/// A store a bus is fed from: its outbox, its positions, its change feed
/// and its restart cursors ([`crate::Driven`]).
pub trait Fed:
    Store
    + crate::Outbox
    + angzarr_ports::Processed
    + angzarr_ports::Changes
    + angzarr_ports::FeedCursors
{
}

impl<S> Fed for S where
    S: Store
        + crate::Outbox
        + angzarr_ports::Processed
        + angzarr_ports::Changes
        + angzarr_ports::FeedCursors
{
}

/// What an accepted command came to. Panics on a refusal.
#[track_caller]
pub fn accepted(answer: crate::Answer) -> crate::Handled {
    match answer {
        crate::Answer::Accepted(handled) => handled,
        crate::Answer::Refused(rejected) => panic!("accepted, not refused {rejected:?}"),
    }
}

/// The refusal a command was answered with. Panics on an acceptance.
#[track_caller]
pub fn refused(answer: crate::Answer) -> crate::Rejected {
    match answer {
        crate::Answer::Refused(rejected) => rejected,
        crate::Answer::Accepted(_) => panic!("refused, not accepted"),
    }
}

/// Retrying turned off: what a test that is not about retrying runs with,
/// so a retryable failure comes back at once, as it did before.
pub fn no_retries() -> crate::OnRetryable {
    crate::OnRetryable {
        max_retries: 0,
        ..crate::OnRetryable::default()
    }
}

/// `stream`'s pages as stored: empty for no such stream.
pub fn pages(store: &impl EventStore, stream: &Cover) -> Vec<EventPage> {
    let stream = StreamRef::try_from(stream).expect("a well-formed cover");
    store.read(stream, 0, None).ready().unwrap().pages
}

/// `stream` as the ports key it.
pub fn sref(stream: &Cover) -> StreamRef<'_> {
    StreamRef::try_from(stream).expect("a well-formed cover")
}

/// `stream` as stored, with its head: empty at 0 for no such stream.
pub fn slice(store: &impl EventStore, stream: &Cover) -> crate::Slice {
    store.read(sref(stream), 0, None).ready().unwrap()
}

/// The fork of `stream`, an edition stream, off its main stream's head:
/// its `EditionCreated` meta-event, the page an explicit fork writes
/// (decision 14.107).
pub fn fork_page(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(crate::v1::event_page::Body::MetaEvent(
            crate::v1::MetaEvent {
                kind: Some(crate::v1::meta_event::Kind::Created(
                    crate::v1::EditionCreated { parent: None },
                )),
            },
        )),
        meta: None,
    }
}

/// Fork edition stream `stream` off its main stream's head, as an
/// application does through its store: its fork page written at that head.
pub fn fork(store: &impl Store, stream: &Cover) {
    let main = Cover {
        edition: None,
        ..stream.clone()
    };
    let head = slice(store, &main).next_sequence;
    store
        .write(crate::Write::append(
            sref(stream).aggregate,
            sref(stream),
            head,
            &[fork_page(head)],
        ))
        .ready()
        .expect("the fork is written");
}

/// The expected sequence and the actual head of `failure`, if it is the
/// kernel's ABORTED `ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH`
/// (conflict-modes.md).
pub fn mismatch_of<R>(failure: &crate::Failure<R>) -> Option<(u64, u64)> {
    use crate::v1::{reason_args, AngzarrReason};
    let crate::Failure::Kernel(crate::KernelError::Router(coded)) = failure else {
        return None;
    };
    if coded.key != AngzarrReason::ExpectedSequenceMismatch.as_str_name() {
        return None;
    }
    let arg = |name: &str| coded.args.get(name)?.parse().ok();
    Some((arg(reason_args::EXPECTED)?, arg(reason_args::ACTUAL)?))
}

/// Every stream holding an event, in every aggregate, in the ports' order.
pub fn streams(store: &MemoryStore) -> Vec<Cover> {
    let listed = store.list_streams(None).ready().unwrap();
    listed.into_iter().map(|(cover, _)| cover).collect()
}

/// The position just past the events `letter` holds.
pub fn letter_past(letter: &crate::angzarr_ports::KeptLetter) -> u64 {
    use crate::v1::angzarr_dead_letter::Payload;
    let Some(Payload::RejectedEvents(book)) = &letter.letter.letter.payload else {
        panic!("events: {letter:?}");
    };
    book.pages.last().expect("an event").plain_sequence() + 1
}

/// `letter` of `owner`'s kept again under a new id, parking nothing, and
/// `marks` written with it.
pub fn unparked(
    store: &(impl EventStore + crate::DeadLetterStore),
    owner: &str,
    letter: &crate::angzarr_ports::KeptLetter,
    marks: &[crate::angzarr_ports::Mark<'_>],
) {
    let keys = [letter.letter.key().expect("a key")];
    let removed = crate::DeadLetterStore::remove_dead_letters(store, &keys);
    removed.ready().expect("the parking letter removed");
    let letters = [letter.letter.clone()];
    let write = crate::Write {
        marks,
        dead_letters: &letters,
        ..crate::Write::by(owner)
    };
    EventStore::write(store, write).ready().expect("kept");
}

/// `letter` of `owner`'s left below its position, parking nothing
/// ([`unparked`]): what a failure found after the step's own write leaves
/// once its park is lifted.
pub fn moved_past(
    store: &(impl EventStore + PositionStore + crate::DeadLetterStore),
    owner: &str,
    letter: &crate::angzarr_ports::KeptLetter,
) {
    let stream = &letter.letter.stream;
    let mark = crate::angzarr_ports::Mark {
        stream: StreamRef::try_from(stream).expect("a stream"),
        expected: position(store, owner, stream),
        next: letter_past(letter),
        waiting: None,
    };
    unparked(store, owner, letter, &[mark]);
}

/// `handler`'s position on `stream`.
pub fn position(store: &impl PositionStore, handler: &str, stream: &Cover) -> u64 {
    let stream = StreamRef::try_from(stream).expect("a well-formed cover");
    store
        .position(PositionKey { handler, stream })
        .ready()
        .unwrap()
        .next
}

/// `handler` caught up on every stream it is behind on, as an operator
/// triggers it (decision 14.166): a start catches nothing up, and a test
/// that wants a handler's owed work run asks for it. Each stream's answer.
pub fn triggered<S: Fed + angzarr_ports::ListStreams>(
    kernel: &crate::Kernel,
    store: &S,
    handler: &str,
    sampled: &Sampled,
) -> Vec<StreamCatchUp> {
    let scope = every_behind();
    let caught = kernel.catch_up(store, handler, scope, sampled).ready();
    caught.expect("the catch-up is answered")
}

/// CatchUp's scope of every stream behind, of every source aggregate.
pub fn every_behind() -> Scope {
    Scope::Behind(CatchUpBehind { aggregate: None })
}

/// DeleteDeadLetter's answer for a letter removed.
pub fn removed() -> DeleteDeadLetterResponse {
    DeleteDeadLetterResponse {
        outcome: Some(Outcome::Removed(DeadLetterRemoved {})),
    }
}

/// DeleteDeadLetter's answer for an id with no letter.
pub fn no_entry() -> DeleteDeadLetterResponse {
    DeleteDeadLetterResponse {
        outcome: Some(Outcome::NoEntry(NoDeadLetter {})),
    }
}

/// A position or a head on the admin wire: plain sequence `n`.
pub fn seq(n: u64) -> Option<crate::v1::Sequence> {
    Some(crate::v1::Sequence::at(n))
}

/// `stream` as stored, a book of its pages.
pub fn stored(store: &impl EventStore, stream: &Cover) -> crate::v1::EventBook {
    crate::v1::EventBook {
        cover: Some(stream.clone()),
        pages: pages(store, stream),
        ..Default::default()
    }
}

/// Every payload in `books`, decoded as `E`, in order.
pub fn payloads<E: Payload>(books: &[crate::v1::EventBook]) -> Vec<E> {
    books
        .iter()
        .flat_map(|b| &b.pages)
        .map(|p| {
            E::from_any(crate::angzarr_router::page_event(p).expect("a page has an event")).unwrap()
        })
        .collect()
}

/// An open account `n` holding `cents`, through the kernel: commands 1 and
/// 2 (open, then deposit) at seconds 10 and 11.
pub fn opened(store: &impl Fed, registry: &Arc<Registry>, n: u128, cents: i64) {
    handle::<Account>(
        store,
        registry,
        command(cover("account", n), AccountCmd::Open.to_any()).id(1),
        &at(10),
    )
    .unwrap();
    handle::<Account>(
        store,
        registry,
        command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(2),
        &at(11),
    )
    .unwrap();
}

/// Every policy and projector `registry` holds for `stream`'s aggregate,
/// put at the stream's head, as if each had settled its history. Why:
/// readers registered for a test must have settled the stream's history
/// before the step under test; a policy left at 0 reacts to it
/// (policies.md §1, in stream order), and a projector left at 0 is
/// handed it before the step's events. For a test whose history was
/// written without them ([`opened`] through a registry without them).
pub fn caught_up(store: &impl Store, registry: &Registry, stream: &Cover) {
    let head = slice(store, stream).next_sequence;
    let projectors = (registry.projectors().iter())
        .filter(|projector| projector.sources.contains(&stream.aggregate))
        .map(|projector| projector.name.as_str());
    let policies = (registry.all_policies())
        .filter(|p| p.sources().contains(&stream.aggregate))
        .map(|p| p.name());
    for reader in policies.chain(projectors) {
        crate::testing::mark(store, reader, sref(stream), head)
            .ready()
            .expect("the positions are written");
    }
}

/// Run a future that is ready at once, as `MemoryStore`'s are, and its
/// method form: the test support's.
pub use crate::testing::{block_on_ready as ready, Ready};

// ---------------------------------------------------------------- dead letters

/// angzarr's wire `Diagnostic`: a key, as the spec spells it, and its args
/// as text, in name order: the order a kernel error's extras (a map by
/// name) are written in.
pub fn wire(code: &str, args: &[(&str, &str)]) -> crate::v1::Diagnostic {
    let by_name: std::collections::BTreeMap<String, String> = args
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    crate::v1::Diagnostic::with_text_args(code, by_name)
}

/// A letter's why: the reason `code` with `args` (decision 14.101).
pub fn reason(code: &str, args: &[(&str, &str)]) -> crate::v1::angzarr_dead_letter::Why {
    crate::v1::angzarr_dead_letter::Why::Reason(wire(code, args))
}

/// Account deposits → the ledger, but a deposit of 13 cents cannot happen:
/// the policy answers it with its error, a bug, not a command.
pub struct Unlucky;

impl crate::Policy for Unlucky {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let event = event.any();
        let Ok(crate::toys::AccountEvent::Deposited(cents)) =
            crate::toys::AccountEvent::from_any(event)
        else {
            return Ok(None);
        };
        if cents == 13 {
            let unlucky = crate::markup::Report::new("toy-unlucky-deposit").arg("cents", cents);
            return Err(crate::markup::IntoBug::into_bug(unlucky));
        }
        let record = ledger::Record {
            source_sequence: trigger_sequence(ctx),
            cents,
        };
        Ok(Some(
            crate::markup::Commands::<Ledger>::none()
                .send(ledger_root(), &record)
                .into_outputs(),
        ))
    }
}

impl crate::toys::DeclaredPolicy for Unlucky {
    const NAME: &'static str = "unlucky";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

/// Account deposits → the ledger, reading each deposit as a generated
/// adapter reads its trigger: here its bytes do not decode, so it answers
/// the payload's decode failure as the adapter does (`Report::of` the
/// [`crate::PayloadError`], into a [`crate::markup::Bug`]).
pub struct Undecodable;

impl crate::Policy for Undecodable {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        _ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let event = event.any();
        let Ok(crate::toys::AccountEvent::Deposited(_)) =
            crate::toys::AccountEvent::from_any(event)
        else {
            return Ok(None);
        };
        let garbled = crate::Any {
            type_url: event.type_url.clone(),
            value: vec![0xff_u8].into(),
        };
        match crate::toys::AccountEvent::from_any(&garbled) {
            Err(error) => Err(crate::markup::IntoBug::into_bug(crate::markup::Report::of(
                &error,
            ))),
            Ok(decoded) => panic!("garbled bytes decoded: {decoded:?}"),
        }
    }
}

impl crate::toys::DeclaredPolicy for Undecodable {
    const NAME: &'static str = "undecodable";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<crate::toys::ledger::Record>()];
}

/// The failures each drive of a [`crate::Driven`] reported, kept in the
/// order reported ([`Reports::told`] is its observer): where a test reads
/// a reaction's failure, its cause and the status a caller of the step
/// would have been answered, since a call's answer is its own decision
/// alone.
pub struct Reports {
    kept: Kept,
    told: Box<crate::Told>,
}

type Kept = std::sync::Arc<std::sync::Mutex<Vec<angzarr_bus::Failed>>>;

impl Reports {
    /// Nothing reported yet.
    pub fn new() -> Reports {
        let kept = Kept::default();
        let keeping = std::sync::Arc::clone(&kept);
        let told = move |report: &angzarr_bus::Report<'_>| {
            if let angzarr_bus::Report::Failed(failed) = report {
                let mut kept = keeping
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                kept.push((*failed).clone());
            }
        };
        Reports {
            kept,
            told: Box::new(told),
        }
    }

    /// The observer a [`crate::Driven`] is told its reports by: each
    /// failure kept.
    pub fn told(&self) -> &crate::Told {
        &*self.told
    }

    /// Every failure reported, in order.
    pub fn failed(&self) -> Vec<angzarr_bus::Failed> {
        self.locked().clone()
    }

    /// The failures of subscription `name`, in order.
    pub fn of(&self, name: &str) -> Vec<angzarr_bus::Failed> {
        let failed = self.locked();
        (failed.iter())
            .filter(|failed| failed.subscription == name)
            .cloned()
            .collect()
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, Vec<angzarr_bus::Failed>> {
        self.kept
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The one failure the drives reported of subscription `name`
/// ([`Reports`]): where a reaction's failure is read, its cause and the
/// status a caller of the step would have been answered.
#[track_caller]
pub fn one_failure(reports: &Reports, name: &str) -> angzarr_bus::Failed {
    let failed = reports.of(name);
    assert_eq!(
        failed.len(),
        1,
        "one failure of {name}: {:?}",
        reports.failed()
    );
    failed.into_iter().next().unwrap()
}

/// The one letter of `letters`.
pub fn one_letter(letters: Vec<crate::v1::AngzarrDeadLetter>) -> crate::v1::AngzarrDeadLetter {
    assert_eq!(letters.len(), 1, "one dead letter: {letters:?}");
    letters.into_iter().next().unwrap()
}

/// `letter` names the kind of the component that dead-lettered it,
/// `kind`; its why is `why` (decision 14.101) and its `retry_count`
/// `retries`, and its line leads with the why's key.
pub fn assert_letter(
    letter: &crate::v1::AngzarrDeadLetter,
    kind: crate::v1::ComponentKind,
    why: &crate::v1::angzarr_dead_letter::Why,
    retries: u32,
) {
    use crate::v1::angzarr_dead_letter::Why;
    assert_eq!(letter.source_component_kind(), kind, "{letter:?}");
    assert_eq!(letter.why.as_ref(), Some(why), "{letter:?}");
    assert_eq!(letter.retry_count, retries, "{letter:?}");
    let key = match why {
        Why::Reason(reason) => reason.code.clone(),
        Why::Refusal(refusal) => crate::type_name(&refusal.type_url).to_string(),
        Why::Transport(transport) => crate::type_name(&transport.type_url).to_string(),
    };
    let line = crate::dead_letter_line(letter);
    assert!(
        line.contains(&format!(": {key} ")) || line.ends_with(&format!(": {key}")),
        "the line leads with the key: {line}"
    );
}

/// What every kernel test over a store uses: the store, the helpers that
/// read it, and the ports' traits, so their methods are in scope.
pub use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::delete_dead_letter_response::Outcome;
pub use angzarr_proto_transport_distributed::v1::{CatchUpBehind, CatchUpOutcome, StreamCatchUp};
use angzarr_proto_transport_distributed::v1::{
    DeadLetterRemoved, DeleteDeadLetterResponse, NoDeadLetter,
};

pub mod prelude {
    pub use super::Declares as _;
    pub use super::{pages, position, slice, sref, streams, MemoryStore, Ready};
    #[cfg(feature = "purge")]
    pub use crate::Purge;
    pub use crate::{EventStore, PositionStore, SnapshotStore, Write};
}

/// A broker's error, as a broker adapter's is: coded, its args the
/// sequence it failed at, its `source` the client library's own error
/// (`connection refused`). Shared by the tests of publishing after commit.
#[derive(Debug)]
pub struct BrokerDown {
    pub sequence: u64,
    pub source: std::io::Error,
}

impl BrokerDown {
    /// Its code.
    pub const CODE: &'static str = "toy-broker-down";

    /// Down at `sequence`.
    pub fn at(sequence: u64) -> BrokerDown {
        BrokerDown {
            sequence,
            source: std::io::Error::other("connection refused"),
        }
    }
}

impl fmt::Display for BrokerDown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for BrokerDown {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl Diagnostic for BrokerDown {
    fn code(&self) -> &str {
        BrokerDown::CODE
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![("sequence", self.sequence.into())]
    }
}

/// A contention refusal as the log seam records it
/// ([`crate::log::contention`]): who lost, on which stream, the sequence
/// it expected and the one the store held, and what became of its step.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Contended {
    pub level: tracing::Level,
    pub component: String,
    pub stream: String,
    pub expected: u64,
    pub actual: u64,
    pub reason: String,
    pub outcome: String,
}

impl Contended {
    /// A refusal at warn: `component`'s write on `stream`, expecting
    /// `expected` where the store held `actual`, refused with the store's
    /// `reason` (its code) and come to `outcome`.
    pub fn warned(
        component: &str,
        stream: &Cover,
        (expected, actual): (u64, u64),
        reason: &str,
        outcome: &str,
    ) -> Contended {
        Contended {
            level: tracing::Level::WARN,
            component: component.to_string(),
            stream: crate::error::cover_text(stream),
            expected,
            actual,
            reason: reason.to_string(),
            outcome: outcome.to_string(),
        }
    }
}

/// Every contention refusal `logged` holds, in order.
pub fn contended(logged: &crate::testing::Logged) -> Vec<Contended> {
    let field = |event: &crate::testing::LoggedEvent, name: &str| {
        event.field(name).unwrap_or_default().to_string()
    };
    let number = |event: &crate::testing::LoggedEvent, name: &str| {
        field(event, name).parse::<u64>().expect("a sequence")
    };
    (logged.of(crate::log::CONTENTION).iter())
        .map(|event| Contended {
            level: event.level,
            component: field(event, crate::log::COMPONENT),
            stream: field(event, crate::log::STREAM),
            expected: number(event, crate::log::EXPECTED),
            actual: number(event, crate::log::ACTUAL),
            reason: field(event, crate::log::REASON),
            outcome: field(event, crate::log::OUTCOME),
        })
        .collect()
}

/// A host's clock a test sets, in whole seconds; its waits complete at
/// once, its every jitter draw 0.5.
#[derive(Default)]
pub struct Clock(std::sync::atomic::AtomicI64);

impl Clock {
    /// A clock at `seconds`.
    pub fn at(seconds: i64) -> Clock {
        let clock = Clock::default();
        clock.set(seconds);
        clock
    }

    /// The clock at `seconds`.
    pub fn set(&self, seconds: i64) {
        self.0.store(seconds, std::sync::atomic::Ordering::SeqCst);
    }
}

impl crate::Time for Clock {
    fn sleep(
        &self,
        _: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::ready(()))
    }

    fn draw(&self) -> f64 {
        0.5
    }

    fn now(&self) -> crate::UnixTime {
        let seconds = self.0.load(std::sync::atomic::Ordering::SeqCst);
        let seconds = u64::try_from(seconds).unwrap_or_default();
        crate::UnixTime::from_since_epoch(std::time::Duration::from_secs(seconds))
    }
}
