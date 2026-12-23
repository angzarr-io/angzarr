//! Every component an application runs: what each is, its [`Catalog`]
//! entry, and the handler behind it, which the kernel dispatches through.
//!
//! A registration lists the component in the catalog by its descriptor
//! (generated for a Rust component, a child's for a remote one) and keeps
//! its service, each the spec's own, as its generated trait: an aggregate's
//! [`CommandHandlerService`] and, for a typed [`Aggregate`], its factory; a
//! policy's [`PolicyService`]; a reactor's [`ReactorService`]; a process
//! manager's [`CommandHandlerService`]; a projector's
//! [`ProjectorService`]; an ingester's [`IngesterService`]; a remote
//! aggregate's [`CommandHandlerCoordinatorService`]. What a registration
//! is given is the same whether the component runs in this process or
//! answers over gRPC. Every registration answers `Result<_,`
//! [`Misconfigured`]`>`: a refused one lists and keeps nothing.
//!
//! Built once at start-up and shared: it is `Send + Sync`.

use std::any::Any as AnyType;
use std::collections::BTreeMap;
use std::sync::Arc;

use angzarr_ports::Codec;
use angzarr_proto::v1::ComponentDescriptor;
use angzarr_proto::v1::{component_descriptor, ComponentKind, ReactorDescriptor, RefusedCommand};
use angzarr_proto_transport_distributed::v1::CommandHandlerCoordinatorService;
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb::{
    self, CommandHandlerService, IngesterService, PolicyService, ProjectorService, ReactorService,
    UpcasterService,
};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::aggregate::{Aggregate, State};
use super::catalog::{aggregate_of, Catalog, Description};
use super::hatch::Projector;
use super::markup::{self, AsyncProjector};
use super::misconfigured::Misconfigured;
use super::payload::Payload;
use super::reactor::Reacting;
use super::route;
use super::upcast::Upcaster;
use super::upcast_rules::UpcasterDescription;

/// A typed [`Aggregate`]'s parts, erased.
struct Typed {
    /// Every fresh `D::State`: a `Factory<D::State>`, boxed.
    fresh: Box<dyn AnyType + Send + Sync>,
    /// Whether a snapshot's state, of the anchor's type, is one a fresh
    /// `D::State` restores ([`State::restore`]): a state that takes no
    /// snapshots restores none.
    restores: Box<dyn Fn(&angzarr_proto::Any) -> bool + Send + Sync>,
}

/// A factory of `S`.
type Factory<S> = Arc<dyn Fn() -> S + Send + Sync>;

/// What dispatches an aggregate's inputs here.
struct Handler {
    /// Its service.
    dispatch: Box<dyn CommandHandlerService>,
    /// What only a typed aggregate has: its factory.
    typed: Option<Typed>,
}

/// A registered projector: its service (a generated one's through
/// [`markup::Projected`]), with the aggregates whose committed events it is
/// run for.
///
/// Its handler is shared, so the bus that feeds it (decision 14.171) holds
/// the one the registry holds.
pub(crate) struct ProjectorEntry {
    pub(crate) name: String,
    pub(crate) sources: Vec<String>,
    pub(crate) handler: Projector,
    /// Its descriptor's `accepts_resequenced` (decision 14.168): it takes
    /// an event older than those it has projected, so a replay of its
    /// letter below its position is handed to it, resequenced.
    pub(crate) accepts_resequenced: bool,
}

/// A registered ingester (decision 14.173), as its descriptor declares
/// it: its name and the facts it may record, with the component the
/// runtime pulls from, shared, so the serve that pulls from it holds the
/// registry's own ([`Ingest`](super::Ingest)).
#[derive(Clone)]
pub(crate) struct IngesterEntry {
    /// Its name: its facts' description and its letters' component.
    pub(crate) name: String,
    /// The full names of the facts it may record (its descriptor's
    /// `sends`).
    pub(crate) sends: Vec<String>,
    pub(crate) handler: Arc<dyn IngesterService>,
}

/// A registered policy or reactor (decision 14.173), as a policy's step
/// dispatches it, held in the registry's one list in registration order;
/// its dispatch shared, so the bus that feeds it holds the registry's own.
/// A reactor's dispatch is its [`Reacting`](super::reactor::Reacting): its
/// verdict, then its effect, in a policy's React's place. Public only
/// inside the bus's policy type ([`Subscribed`](super::handle::Subscribed)).
#[derive(Clone)]
pub struct PolicyEntry {
    name: String,
    /// The aggregates whose events it handles.
    sources: Vec<String>,
    /// The full names of the commands and facts it may send.
    sends: Vec<String>,
    service: Arc<dyn PolicyService>,
    /// `COMPONENT_KIND_POLICY` or `COMPONENT_KIND_REACTOR`: what its dead
    /// letters and its readiness name it.
    pub(crate) kind: ComponentKind,
}

impl PolicyEntry {
    /// Its name: its commands' component and its position's handler.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The aggregates whose events it handles.
    pub(crate) fn sources(&self) -> &[String] {
        &self.sources
    }

    /// Its reaction to `req`'s book.
    pub(crate) async fn react(
        &self,
        req: &cpb::ReactRequest,
    ) -> Result<cpb::ReactResponse, CodedError> {
        self.service.react(req, Deadline::NONE).await
    }

    /// Its answer to `req`, a refusal of a command it sent. One that does
    /// not implement `HandleRefusal` has no refusal callback, and is
    /// answered for as a [`Policy`](super::Policy) with none is:
    /// `ANGZARR_REASON_NO_REFUSAL_HANDLER`.
    pub(crate) async fn handle_refusal(
        &self,
        req: &RefusedCommand,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let answered = self.service.handle_refusal(req, Deadline::NONE).await;
        answered.map_err(|error| {
            let callback = cpb::policy_service_calls::HANDLE_REFUSAL;
            super::policy::or_no_callback(error, callback, req)
        })
    }

    /// What its outputs are held to: its name, its `sends`, and what this
    /// answer may send its trigger's own stream: anything, a reactor's;
    /// a fact, a policy's refusal callback's (`refusal`); nothing, a
    /// policy's React (decisions 14.71 and 14.184).
    pub(crate) fn declared(&self, refusal: bool) -> super::policy::Declared<'_> {
        super::policy::Declared {
            name: &self.name,
            sends: &self.sends,
            own_stream: match (self.kind, refusal) {
                (ComponentKind::Reactor, _) => super::policy::OwnStream::Anything,
                (_, true) => super::policy::OwnStream::Facts,
                (_, false) => super::policy::OwnStream::Nothing,
            },
        }
    }

    /// It, as a dead letter's source.
    pub(crate) fn component(&self) -> super::dead_letter::Component<'_> {
        super::dead_letter::Component {
            name: self.name(),
            kind: self.kind,
        }
    }
}

/// A registered process manager (decision 14.136), as its descriptor
/// declares it, with the handler angzarr-router dispatches it through,
/// shared, so the bus that feeds it holds the registry's own. Public only
/// inside the bus's policy type ([`Subscribed`](super::handle::Subscribed)).
#[derive(Clone)]
pub struct ProcessManagerEntry {
    /// Its name: its outputs' component, its position's handler.
    pub(crate) name: String,
    /// The aggregate its instances' streams are of.
    pub(crate) aggregate: String,
    /// The aggregates whose events it handles.
    pub(crate) sources: Vec<String>,
    /// The full names of the event types that may start an instance.
    starting: Vec<String>,
    /// The full names of the commands and facts it may send.
    pub(crate) sends: Vec<String>,
    /// The full names of its own events.
    events: Vec<String>,
    /// The rules version it is registered at: its answers must report it.
    pub(crate) rules_version: String,
    /// The full name of its state's type: the snapshots of its instances
    /// it takes are of it (snapshots.md §3). Empty for one declaring no
    /// state, which is never snapshotted (decision 14.170).
    state_type: String,
    pub(crate) handler: Arc<dyn CommandHandlerService>,
}

impl ProcessManagerEntry {
    /// What its outputs are held to, as [`PolicyEntry::declared`]: it may
    /// send its trigger's own stream anything (decision 14.184).
    pub(crate) fn declared(&self) -> crate::policy::Declared<'_> {
        crate::policy::Declared {
            name: &self.name,
            sends: &self.sends,
            own_stream: crate::policy::OwnStream::Anything,
        }
    }

    /// `handler` as `descriptor`, a process manager's, declares it.
    pub(crate) fn new(
        descriptor: &ComponentDescriptor,
        handler: impl CommandHandlerService + 'static,
    ) -> Result<ProcessManagerEntry, Misconfigured> {
        super::misconfigured::validate_descriptor(descriptor)?;
        let Some(component_descriptor::Kind::ProcessManager(declared)) = &descriptor.kind else {
            return Err(Misconfigured::DescriptorNoKind {
                component: descriptor.name.clone(),
            });
        };
        Ok(ProcessManagerEntry {
            name: descriptor.name.clone(),
            aggregate: declared.aggregate.clone(),
            sources: declared.input_aggregates.clone(),
            starting: declared.starting_types.clone(),
            sends: declared.sends.clone(),
            events: declared.events.clone(),
            rules_version: descriptor.rules_version.clone(),
            state_type: (declared.state.as_ref()).map_or_else(String::new, |s| s.type_name.clone()),
            handler: Arc::new(handler),
        })
    }

    /// Whether `snapshot` of one of its instances may be offered with a
    /// step (snapshots.md §3): its state of the type it registered, its
    /// rules version passing the compatibility rule against its own (§4),
    /// as an aggregate's is judged.
    pub(crate) fn snapshot_usable(&self, snapshot: &angzarr_proto::v1::Snapshot) -> bool {
        let typed = self.snapshotted()
            && (snapshot.state.as_ref())
                .is_some_and(|s| super::payload::type_name(&s.type_url) == self.state_type);
        typed && super::catalog::compatible(&snapshot.rules_version, &self.rules_version)
    }

    /// Whether it declares a state, and so is snapshotted (decision
    /// 14.170): one declaring none takes no snapshot, is never offered one
    /// and is never cached.
    pub(crate) fn snapshotted(&self) -> bool {
        !self.state_type.is_empty()
    }

    /// Whether an event of `event_type` (its full name) may start an
    /// instance.
    pub(crate) fn starts(&self, event_type: &str) -> bool {
        self.starting.iter().any(|starting| starting == event_type)
    }

    /// `event`, answered for an `input_type` event, when it is one of its
    /// own; else its bug, INTERNAL `ANGZARR_REASON_UNDECLARED_EVENT` naming
    /// it, the input and the event (decision 14.146).
    pub(crate) fn owns(
        &self,
        input_type: &str,
        event: &angzarr_proto::Any,
    ) -> Result<(), angzarr_router::error::CodedError> {
        use angzarr_proto::v1::reason_args as args;
        let event_type = super::payload::type_name(&event.type_url);
        if self.events.iter().any(|own| own == event_type) {
            return Ok(());
        }
        Err(route::spec_coded(
            angzarr_proto::v1::AngzarrReason::UndeclaredEvent,
            [
                (args::COMPONENT.to_string(), self.name.clone()),
                (args::INPUT_TYPE.to_string(), input_type.to_string()),
                (args::EVENT_TYPE.to_string(), event_type.to_string()),
            ],
        ))
    }

    /// It, as a dead letter's source.
    pub(crate) fn component(&self) -> super::dead_letter::Component<'_> {
        super::dead_letter::Component {
            name: &self.name,
            kind: ComponentKind::ProcessManager,
        }
    }
}

/// Every component an application runs: the [`Catalog`] of what each is,
/// and the handlers behind them.
#[derive(Default)]
pub struct Registry {
    catalog: Catalog,
    /// The aggregates handled here, by name.
    handlers: BTreeMap<String, Handler>,
    /// The aggregates whose streams a coordinator elsewhere owns, by name
    /// ([`Registry::remote`]): never one of `handlers`.
    remotes: BTreeMap<String, Box<dyn CommandHandlerCoordinatorService>>,
    /// The registered policies, in registration order: the one list.
    policies: Vec<PolicyEntry>,
    /// The registered process managers, in registration order.
    managers: Vec<ProcessManagerEntry>,
    projectors: Vec<ProjectorEntry>,
    /// The registered ingesters, in registration order.
    ingesters: Vec<IngesterEntry>,
    /// The application's codec, when the host handed it one
    /// ([`Registry::codec`]).
    codec: Option<Arc<dyn Codec>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Read the store back through `codec`, the application's
    /// ([`MessageCodec`](super::MessageCodec), generated for it): each
    /// event a call reads back from the store, that it did not commit
    /// itself, is decoded once, however many handlers it is handed to, and
    /// handed to each typed. Without one, the events read back are handed
    /// as bytes, each handler decoding what it reads. An event a call
    /// commits is handed typed either way: it never was bytes in memory.
    pub fn codec(&mut self, codec: impl Codec + 'static) -> &mut Self {
        self.codec = Some(Arc::new(codec));
        self
    }

    /// The application's codec, if the host handed it one.
    pub(crate) fn decoder(&self) -> Option<&dyn Codec> {
        self.codec.as_deref()
    }

    /// [`Self::decoder`], shared.
    pub(crate) fn shared_decoder(&self) -> Option<Arc<dyn Codec>> {
        self.codec.clone()
    }

    /// What is registered, read-only: every component's descriptor and
    /// configuration.
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The kind of the component registered as `name`: a projector, a
    /// policy, a reactor or a process manager by its registered name, an aggregate
    /// handled here by its own; `None` for a name none is registered as.
    /// What its readiness reports it as (decision 14.159).
    pub fn kind_of(&self, name: &str) -> Option<ComponentKind> {
        let catalog = &self.catalog;
        if let Some(kind) = catalog.reader_kind(name) {
            return Some(kind);
        }
        if self.managers.iter().any(|entry| entry.name == name) {
            return Some(ComponentKind::ProcessManager);
        }
        if self.ingester(name).is_some() {
            return Some(ComponentKind::Ingester);
        }
        catalog.is_here(name).then_some(ComponentKind::Aggregate)
    }

    /// Register `D`, an aggregate written by hand on the untyped traits (the
    /// escape hatch, [`GeneratedDescriptors`](super::GeneratedDescriptors)),
    /// as `descriptor`, its generated descriptor (found by its proto
    /// component name), declares it: its rules version (stamped on every
    /// event), its commands' and facts' `emits` and `refuses`: `D` declares
    /// nothing of itself (ruling R9). Its upcaster reads its old events (and, discouraged,
    /// commands), and `handlers` registers its handlers on the router's
    /// table for `D` (`AggregateDispatch`, over `D::State`, already folding
    /// through `D` and offering and restoring snapshots through `D::State`),
    /// with `on_command` and `on_fact`. Refused as a child's descriptor is,
    /// for a descriptor of another aggregate than `D::NAME`
    /// ([`Misconfigured::DescriptorNotItsComponent`]), and for a process
    /// manager's, which takes no command and no fact (decision 14.118;
    /// [`Misconfigured::DescriptorNoKind`]): it registers by
    /// [`Registry::process_manager`]; for a command it takes that an
    /// ingester registered here sends
    /// ([`Misconfigured::IngesterSendsCommand`]); and refused, nothing of
    /// it kept, for an upcaster [`Registry::upcast_with`] refuses.
    pub fn register<D: Aggregate>(
        &mut self,
        descriptor: ComponentDescriptor,
        upcaster: Upcaster,
        handlers: impl FnOnce(AggregateDispatch<D::State>) -> AggregateDispatch<D::State>,
    ) -> Result<&mut Self, Misconfigured> {
        let fresh: Factory<D::State> = Arc::new(D::State::default);
        self.typed::<D>(descriptor, Some(upcaster), fresh, handlers)
    }

    /// Register typed `D` as `descriptor` declares it, its payloads upcast
    /// through `upcaster` if any, built fresh by `fresh`, its handlers
    /// registered by `handlers`.
    fn typed<D: Aggregate>(
        &mut self,
        descriptor: ComponentDescriptor,
        upcaster: Option<Upcaster>,
        fresh: Factory<D::State>,
        handlers: impl FnOnce(AggregateDispatch<D::State>) -> AggregateDispatch<D::State>,
    ) -> Result<&mut Self, Misconfigured> {
        an_aggregates(&descriptor)?;
        let aggregate = D::NAME.to_string();
        if let Some(upcaster) = &upcaster {
            its_own(&aggregate, upcaster)?;
        }
        if aggregate_of(&descriptor).is_some_and(|named| named != aggregate) {
            return Err(Misconfigured::DescriptorNotItsComponent {
                component: aggregate,
                kind: super::misconfigured::kind_of(&descriptor)
                    .as_str_name()
                    .to_string(),
            });
        }
        let rules_version = descriptor.rules_version.clone();
        let current = (D::Event::type_urls().into_iter())
            .chain(D::Command::type_urls())
            .chain(D::Fact::type_urls())
            .map(|url| super::payload::type_name(&url).to_string())
            .collect();
        self.catalog.no_ingester_sends(&descriptor)?;
        self.catalog.list_aggregate(descriptor, current, upcaster)?;
        let table = route::table::<D>(Arc::clone(&fresh), &rules_version);
        let probe = Arc::clone(&fresh);
        let restores = move |any: &angzarr_proto::Any| {
            use prost::Message;
            let anchor = <<D::State as State>::Anchor as prost::Name>::full_name();
            super::payload::type_name(&any.type_url) == anchor
                && <D::State as State>::Anchor::decode(any.value.clone())
                    .is_ok_and(|wire| probe().restore(wire).is_ok())
        };
        let handler = Handler {
            dispatch: Box::new(route::Offering(handlers(table))),
            typed: Some(Typed {
                fresh: Box::new(fresh),
                restores: Box::new(restores),
            }),
        };
        self.handlers.insert(aggregate, handler);
        Ok(self)
    }

    /// Register `handler` as aggregate `aggregate`: any
    /// `CommandHandlerService` (an `AggregateDispatch` built by hand, or a handler in
    /// another process behind one), described by `descriptor`, its
    /// generated `ComponentDescriptor` (decision 14.42: angzarr-build's
    /// `angzarr-descriptors.rs`, or the one a child answers `Describe`
    /// with). The kernel knows only what the descriptor says: its state's
    /// descriptor and its rules version, which its events are stamped
    /// with. Refused as [`validate_descriptor`](super::validate_descriptor)
    /// refuses it, for a descriptor of another aggregate than `aggregate`,
    /// and for a process manager's, which takes no command and no fact
    /// (decision 14.118; [`Misconfigured::DescriptorNoKind`]): one
    /// registers by [`Registry::described_process_manager`]; and for a
    /// command it takes that an ingester registered here sends
    /// ([`Misconfigured::IngesterSendsCommand`]). Its streams
    /// are dispatched like any
    /// aggregate's; with no typed [`Aggregate`] behind it, what a chain recorded
    /// of it is its pages alone ([`Recorded::events`](super::Recorded::events)
    /// decodes a typed aggregate's).
    pub fn command_handler(
        &mut self,
        aggregate: &str,
        handler: impl CommandHandlerService + 'static,
        descriptor: ComponentDescriptor,
    ) -> Result<&mut Self, Misconfigured> {
        self.described_handler(aggregate, handler, descriptor)?;
        Ok(self)
    }

    /// [`Registry::command_handler`], answering the aggregate's
    /// [`Description`]: what its coordinator replaces its descriptor
    /// through when the aggregate is described again (a child restarted,
    /// C-0563).
    pub fn described_handler(
        &mut self,
        aggregate: &str,
        handler: impl CommandHandlerService + 'static,
        descriptor: ComponentDescriptor,
    ) -> Result<Description, Misconfigured> {
        an_aggregates(&descriptor)?;
        if aggregate_of(&descriptor).is_some_and(|named| named != aggregate) {
            return Err(Misconfigured::DescriptorNotItsComponent {
                component: aggregate.to_string(),
                kind: super::misconfigured::kind_of(&descriptor)
                    .as_str_name()
                    .to_string(),
            });
        }
        self.catalog.no_ingester_sends(&descriptor)?;
        let description = self.catalog.list_aggregate(descriptor, Vec::new(), None)?;
        let handler = Handler {
            dispatch: Box::new(handler),
            typed: None,
        };
        self.handlers.insert(aggregate.to_string(), handler);
        Ok(description)
    }

    /// Upcast `aggregate`'s payloads through `upcaster`, in process (decision
    /// 14.39): its one upcaster, which every reader reads through (the
    /// command path, projectors, policies, [`Kernel::load`](super::Kernel::load),
    /// a call's [`state`](super::Handled::state),
    /// [`Stream::replay`](super::Stream::replay) and
    /// [`Stream::resume`](super::Stream::resume), the
    /// [replay fixtures](super::assert_replay_fixtures)), called directly and
    /// answering at once. It is described by the rules registered with it
    /// (decision 14.155): only the payloads a rule takes are run through it.
    /// Refused for an aggregate not registered
    /// ([`Misconfigured::UpcasterUnknownAggregate`]), an upcaster of another
    /// aggregate ([`Misconfigured::UpcasterForAnotherAggregate`]), and the
    /// first problem 14.155 finds in its rules against the aggregate's
    /// current types, under the key [`Registry::check`] names it by: a rule
    /// taking a current type ([`Misconfigured::UpcastFromCurrentType`]), two
    /// rules taking one type ([`Misconfigured::UpcastRuleDuplicate`]), a
    /// chain not ending in current types
    /// ([`Misconfigured::UpcastChainNotCurrent`]). Refused, the upcaster the
    /// aggregate had is kept.
    pub fn upcast_with(
        &mut self,
        aggregate: &str,
        upcaster: Upcaster,
    ) -> Result<&mut Self, Misconfigured> {
        its_own(aggregate, &upcaster)?;
        self.catalog.upcast_with(aggregate, upcaster)?;
        Ok(self)
    }

    /// Upcast `aggregate`'s payloads through `port`, its upcaster sidecar,
    /// configured as `name` (decision 14.39): its one upcaster, every
    /// reader's, as [`Registry::upcast_with`]'s is, its answer awaited.
    /// Until its coordinator hands in the sidecar's description, checked,
    /// through the [`UpcasterDescription`] answered (decision 14.155: at
    /// start-up and on every reconnect), the sidecar counts as unreachable:
    /// nothing of `aggregate` that may need upcasting is delivered, and a
    /// waiting caller is answered UNAVAILABLE
    /// `ANGZARR_REASON_UPCASTER_UNAVAILABLE`. Described, only the payloads
    /// its rules take are sent to it. The kernel sets its calls no deadline:
    /// a child's has its host's call timeout, but one of the host's own that
    /// never answers holds the stream it was asked for. Refused for an
    /// aggregate not registered
    /// ([`Misconfigured::UpcasterUnknownAggregate`]).
    pub fn upcast_sidecar<P: UpcasterService + 'static>(
        &mut self,
        aggregate: &str,
        name: &str,
        port: P,
    ) -> Result<UpcasterDescription, Misconfigured> {
        self.catalog.upcast_sidecar(aggregate, name, Arc::new(port))
    }

    /// Register the generated aggregate `D` (angzarr-codegen's adapter) as
    /// `descriptor`, its generated descriptor, declares it, with `factory`,
    /// which builds every fresh instance: `D::default` for one with no
    /// configuration, or a closure
    /// over immutable reference configuration. Replay starts from its
    /// output, and resuming from a snapshot builds from it, then
    /// [restores](super::State::restore), so the configuration survives.
    /// The factory is called once per stream and reads nothing that
    /// changes.
    ///
    /// Its rules version, commands' and facts' `emits`, `refuses`, conflict
    /// modes and roots, and its events' commuting are the descriptor's
    /// (ruling R9: the proto is the only declaration). Its handlers are its adapter's table
    /// ([`Routed`](super::markup::Routed)); nothing of it is upcast until
    /// [`Registry::upcast_with`] gives it its upcaster.
    /// Refused as [`Registry::register`] refuses an aggregate.
    pub fn aggregate<D>(
        &mut self,
        descriptor: ComponentDescriptor,
        factory: impl Fn() -> D + Send + Sync + 'static,
    ) -> Result<&mut Self, Misconfigured>
    where
        D: Aggregate<State = D> + markup::Routed,
    {
        self.typed::<D>(descriptor, None, Arc::new(factory), D::route)
    }

    /// Register the generated policy `policy` as `descriptor`, its
    /// generated descriptor, declares it: its name, sources and
    /// `sends` the descriptor's, its reactions the adapter's
    /// ([`Policy`](super::Policy)), each event of its sources handed to it.
    /// In the ONE list, in registration order, which is the order the kernel
    /// runs every policy of a source in, for each of its events. Refused for
    /// a descriptor that is not a policy's
    /// ([`Misconfigured::DescriptorNoKind`]) or names a source `P` does not
    /// read ([`Misconfigured::DescriptorNotItsComponent`]), a name
    /// registered already ([`Misconfigured::DuplicateComponent`]) and a
    /// remote aggregate's events ([`Misconfigured::RemoteSource`]).
    pub fn policy<P: super::Policy>(
        &mut self,
        descriptor: ComponentDescriptor,
        policy: P,
    ) -> Result<&mut Self, Misconfigured> {
        let dispatch = super::policy::described(&descriptor, policy)?;
        self.described_policy(descriptor, dispatch)
    }

    /// Register `policy`, a policy written by hand on its
    /// `PolicyService` (the escape hatch: a hand-built `PolicyDispatch`,
    /// say; or one in another process), as `descriptor`, its generated descriptor (found by its proto
    /// component name), declares it: its name, its sources, its output
    /// aggregate and its `sends`; the kernel holds
    /// its outputs to the descriptor at run time
    /// (`ANGZARR_REASON_UNDECLARED_OUTPUT`). In the ONE list, as
    /// [`Registry::policy`] registers one, and refused as it is, and for a
    /// descriptor that is not a policy's
    /// ([`Misconfigured::DescriptorNoKind`]).
    pub fn described_policy(
        &mut self,
        descriptor: ComponentDescriptor,
        policy: impl PolicyService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let declared = super::hatch::policy_of(&descriptor)?;
        self.push_reader(PolicyEntry {
            name: descriptor.name,
            sources: declared.input_aggregates,
            sends: declared.sends,
            service: Arc::new(policy),
            kind: ComponentKind::Policy,
        })
    }

    /// `entry`, a policy or a reactor, in the ONE list.
    fn push_reader(&mut self, entry: PolicyEntry) -> Result<&mut Self, Misconfigured> {
        self.reader_free(&entry.name)?;
        (self.catalog).list_reader(&entry.name, entry.kind, &entry.sources)?;
        self.policies.push(entry);
        Ok(self)
    }

    /// Register `reactor` (decision 14.173), an event handler that may do
    /// I/O, on its `ReactorService`, its own `Verdict` among its calls, as
    /// `descriptor`, its generated descriptor,
    /// declares it: its name, its sources and its `sends`. Run on a
    /// policy's step ([`Reacting`](super::reactor::Reacting)): before each
    /// effect, its trigger's or a refusal's, its verdict is asked; DELIVER
    /// runs the effect, SKIP sends the outputs the verdict carries instead.
    /// Its outputs go to any aggregate, each to the one whose declaration
    /// takes its type. In the ONE list, after the policies registered
    /// before it. Refused for a descriptor that is not a reactor's
    /// ([`Misconfigured::DescriptorNoKind`]) or declares it
    /// idempotent ([`Misconfigured::DescriptorNotItsComponent`]: one
    /// registers by [`Registry::idempotent_reactor`]), no source, a name
    /// registered already and a remote source.
    pub fn reactor(
        &mut self,
        descriptor: ComponentDescriptor,
        reactor: impl ReactorService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        self.push_reactor(descriptor, reactor, false)
    }

    /// Register `reactor` (decision 14.173), declared idempotent by
    /// `descriptor`, its generated descriptor: every effect it runs
    /// tolerates running again, so its `Verdict` is never asked, and its
    /// runtime answers DELIVER in the verdict's place, with no call
    /// ([`Delivers`](super::reactor::Delivers)); every delivery, a
    /// redelivery included, runs its effect. Otherwise as
    /// [`Registry::reactor`] registers one, and refused as it is, but for a
    /// descriptor NOT declaring it idempotent
    /// ([`Misconfigured::DescriptorNotItsComponent`]): its verdict could
    /// not be asked.
    pub fn idempotent_reactor(
        &mut self,
        descriptor: ComponentDescriptor,
        reactor: impl ReactorService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        self.push_reactor(descriptor, reactor, true)
    }

    /// `reactor` as `descriptor` declares it, registered as one that is
    /// `idempotent` or not.
    fn push_reactor(
        &mut self,
        descriptor: ComponentDescriptor,
        reactor: impl ReactorService + 'static,
        idempotent: bool,
    ) -> Result<&mut Self, Misconfigured> {
        let name = descriptor.name.clone();
        let (reacting, declared): (Reacting, ReactorDescriptor) =
            Reacting::new(descriptor, Arc::new(reactor), idempotent)?;
        self.push_reader(PolicyEntry {
            name,
            sources: declared.input_aggregates,
            sends: declared.sends,
            service: Arc::new(reacting),
            kind: ComponentKind::Reactor,
        })
    }

    /// Register the generated process manager `P` (angzarr-codegen's
    /// adapter, or one written by hand on the typed
    /// [`ProcessManager`](super::ProcessManager)) as `descriptor`, its
    /// generated descriptor, declares it, with `factory`, which builds
    /// every fresh instance, as [`Registry::aggregate`]'s builds an
    /// aggregate's: its name, starting types, own events and `sends` the
    /// descriptor's (ruling R9), its handlers and folds `P`'s. Refused as
    /// [`Registry::described_process_manager`] refuses one, and for a
    /// descriptor naming another aggregate than `P::AGGREGATE` or a source
    /// `P` does not read ([`Misconfigured::DescriptorNotItsComponent`]).
    pub fn process_manager<P: super::ProcessManager>(
        &mut self,
        descriptor: ComponentDescriptor,
        factory: impl Fn() -> P + Send + Sync + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let dispatch = super::managed::described(&descriptor, factory)?;
        self.described_process_manager(descriptor, dispatch)
    }

    /// Register `handler`, a process manager (decision 14.136) written by
    /// hand on its `CommandHandlerService` (the escape hatch,
    /// or one in another process behind it), as `descriptor`, its
    /// generated descriptor, declares it: its name, the
    /// aggregate its instances' streams are of, the aggregates whose events
    /// it handles, the event types that may start an instance, the
    /// commands and facts it sends and its own events. Its aggregate is
    /// listed as the process manager's, taking no command and no fact.
    /// Refused as [`validate_descriptor`](super::validate_descriptor)
    /// refuses the descriptor, for a descriptor of another kind, a process
    /// manager reading no aggregate or a remote one, and an aggregate
    /// taken already.
    pub fn described_process_manager(
        &mut self,
        descriptor: ComponentDescriptor,
        handler: impl CommandHandlerService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let entry = ProcessManagerEntry::new(&descriptor, handler)?;
        self.reader_free(&entry.name)?;
        if entry.sources.is_empty() {
            return Err(Misconfigured::NoInputAggregate {
                component: entry.name,
                kind: ComponentKind::ProcessManager.as_str_name().to_string(),
            });
        }
        if let Some(remote) = (entry.sources.iter()).find(|source| self.catalog.is_remote(source)) {
            return Err(Misconfigured::RemoteSource {
                aggregate: remote.clone(),
                component: entry.name,
            });
        }
        self.catalog.list_aggregate(descriptor, Vec::new(), None)?;
        self.managers.push(entry);
        Ok(self)
    }

    /// Whether a reader is registered as `name`: a policy, a reactor, a
    /// projector or a process manager, whose positions are keyed by its
    /// name, or an ingester, whose letters are.
    pub(crate) fn reads_as(&self, name: &str) -> bool {
        self.catalog.reader_kind(name).is_some()
            || self.managers.iter().any(|entry| entry.name == name)
            || self.ingesters.iter().any(|entry| entry.name == name)
    }

    /// Register `ingester` (decision 14.173), an outside feed's reader
    /// that records what it reads as facts, on its `IngesterService` (one
    /// in another process, or one written by hand), as `descriptor`, its
    /// generated descriptor, declares it: its name and its sends, the facts
    /// it may record. It is run by a serve the host hands its task
    /// ([`Ingest::serve`](super::Ingest::serve)), never inside a call.
    /// Refused for a descriptor that is not an ingester's
    /// ([`Misconfigured::DescriptorNoKind`]), a name registered
    /// already, and sends naming a command an aggregate registered here
    /// takes ([`Misconfigured::IngesterSendsCommand`]): an ingester records
    /// facts only. The check holds whichever registers first: an aggregate
    /// registered after the ingester is refused the same way, and so is an
    /// aggregate's new descriptor ([`Description::replace`]). Any other
    /// type its sends name it may not record is refused as it answers it,
    /// its bug.
    pub fn described_ingester(
        &mut self,
        descriptor: ComponentDescriptor,
        ingester: impl IngesterService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let declared = super::hatch::ingester_of(&descriptor)?;
        self.reader_free(&descriptor.name)?;
        (self.catalog).list_ingester(&descriptor.name, &declared.sends)?;
        self.ingesters.push(IngesterEntry {
            name: descriptor.name,
            sends: declared.sends,
            handler: Arc::new(ingester),
        });
        Ok(self)
    }

    /// The ingester registered as `name`.
    pub(crate) fn ingester(&self, name: &str) -> Option<&IngesterEntry> {
        self.ingesters.iter().find(|entry| entry.name == name)
    }

    /// Refused when a reader of any kind is registered as `name` already
    /// ([`Misconfigured::DuplicateComponent`]): a reader's position is
    /// keyed by its name, so two readers of one name would share one
    /// position, each skipping the events the other handled.
    fn reader_free(&self, name: &str) -> Result<(), Misconfigured> {
        match self.reads_as(name) {
            true => Err(Misconfigured::DuplicateComponent {
                component: name.to_string(),
            }),
            false => Ok(()),
        }
    }

    /// Every registered process manager, in registration order.
    pub(crate) fn all_managers(&self) -> impl Iterator<Item = &ProcessManagerEntry> {
        self.managers.iter()
    }

    /// The policy (or reactor) or process manager registered as `name`:
    /// whose outbox entries a relay sends.
    pub(crate) fn outbox_owner(&self, name: &str) -> Option<super::handle::OutboxOwner<'_>> {
        use super::handle::OutboxOwner;
        let policy = self.policies.iter().find(|entry| entry.name() == name);
        let manager = || self.managers.iter().find(|entry| entry.name == name);
        (policy.map(OutboxOwner::Policy)).or_else(|| manager().map(OutboxOwner::Manager))
    }

    /// Every registered policy, in registration order.
    pub(crate) fn all_policies(&self) -> impl Iterator<Item = &PolicyEntry> {
        self.policies.iter()
    }

    /// `aggregate`'s handler: what the kernel dispatches its inputs through.
    pub(crate) fn handler(&self, aggregate: &str) -> Option<&dyn CommandHandlerService> {
        self.handlers.get(aggregate).map(|h| &*h.dispatch)
    }

    /// Register `projector`, the ONE instance of a generated projector
    /// this process runs, holding its ports, as `descriptor`, its generated
    /// descriptor, declares it, as its `ProjectorService`
    /// ([`markup::Projected`]): as
    /// [`Registry::described_projector`] registers any projector, and
    /// refused as it is. Refused too for a descriptor declaring
    /// `keeps_position` ([`Misconfigured::DescriptorNotItsComponent`]): a
    /// generated projector answers `Project` alone, so it could never say
    /// where it is; one that keeps its own position is written by hand and
    /// registers by [`Registry::described_projector`].
    pub fn projector<P: AsyncProjector>(
        &mut self,
        descriptor: ComponentDescriptor,
        projector: P,
    ) -> Result<&mut Self, Misconfigured> {
        if super::hatch::projector_of(&descriptor)?.keeps_position {
            return Err(Misconfigured::DescriptorNotItsComponent {
                component: descriptor.name,
                kind: ComponentKind::Projector.as_str_name().to_string(),
            });
        }
        let projected = markup::Projected::new(projector);
        self.described_projector(descriptor, projected)
    }

    /// Register `projector`, a `ProjectorService` (one in another process:
    /// the host's remote projector; one written by hand, the escape hatch;
    /// a generated one, [`Registry::projector`]), as `descriptor`, its
    /// generated descriptor (found by its proto component name), declares
    /// it: its name, its sources, at least one, and whether it keeps its
    /// own position (decision 14.172), in which case the runtime asks its
    /// service for it and keeps none. The bus
    /// feeds it (decision 14.171): each event of them committed, an event
    /// at a time, driven after the call when the host serves none. A
    /// failure does not stop the other projectors, and is reported, never
    /// the caller's (the events stay committed), each by its class
    /// (decision 14.37, 14.41): a retryable one is run again under the
    /// kernel's [`OnRetryable`](super::OnRetryable) when served, then
    /// dead-lettered, and any other (a bug, its own ABORTED among them) is
    /// dead-lettered at once.
    /// To run one caught up from the store instead, see
    /// [`CatchUp`](super::CatchUp). Refused for a descriptor that is not a
    /// projector's ([`Misconfigured::DescriptorNoKind`]), no source
    /// ([`Misconfigured::NoInputAggregate`]), a name registered already and
    /// a remote source.
    pub fn described_projector(
        &mut self,
        descriptor: ComponentDescriptor,
        projector: impl ProjectorService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let declared = super::hatch::projector_of(&descriptor)?;
        let name = descriptor.name;
        self.reader_free(&name)?;
        let sources = &declared.input_aggregates;
        (self.catalog).list_reader(&name, ComponentKind::Projector, sources)?;
        self.projectors.push(ProjectorEntry {
            handler: Projector::new(name.clone(), projector)
                .keeping_position(declared.keeps_position),
            name,
            sources: declared.input_aggregates,
            accepts_resequenced: declared.accepts_resequenced,
        });
        Ok(self)
    }

    /// Whether a load of an `aggregate` stream may start from `snapshot`
    /// (docs/design/snapshots.md section 3): the catalog's rules (its
    /// state type and rules version, [`Catalog::snapshot_usable`]), and,
    /// for a typed aggregate, its state restores it ([`State::restore`]), so
    /// a snapshot its state does not restore (a state that takes no
    /// snapshots restores none) is not offered: the stream is replayed from
    /// its first event. Any other aggregate listed here (one a hand-written
    /// handler takes, in this process or a child's) is held to the
    /// catalog's rules alone; one not listed here (a remote aggregate, an
    /// unknown one) has no usable snapshot.
    pub(crate) fn snapshot_usable(
        &self,
        aggregate: &str,
        snapshot: &angzarr_proto::v1::Snapshot,
    ) -> bool {
        let restores = || match self.handlers.get(aggregate).and_then(|h| h.typed.as_ref()) {
            Some(typed) => snapshot
                .state
                .as_ref()
                .is_some_and(|any| (typed.restores)(any)),
            None => true,
        };
        self.catalog.snapshot_usable(aggregate, snapshot) && restores()
    }

    /// A fresh `D` state: the factory `D` was registered with, else
    /// `D::State::default()` (`D` not registered as a typed aggregate here).
    pub(crate) fn fresh<D: Aggregate>(&self) -> D::State {
        self.handlers
            .get(D::NAME)
            .and_then(|handler| handler.typed.as_ref())
            .and_then(|typed| typed.fresh.downcast_ref::<Factory<D::State>>())
            .map_or_else(D::State::default, |factory| factory())
    }

    /// Every projector, in registration order.
    pub(crate) fn projectors(&self) -> &[ProjectorEntry] {
        &self.projectors
    }

    /// The aggregates whose streams may be held by event handler `name`'s
    /// letters (decision 14.163): those it reads, for a projector, a policy
    /// or a process manager the registry holds; every aggregate of the
    /// catalog for one it does not (a handler a bus serves, its scope the
    /// bus's), as a host's readiness reads them, its letters being only
    /// ever on streams it reads.
    pub(crate) fn sources_of(&self, name: &str) -> Vec<String> {
        let policy = self.policies.iter().find(|entry| entry.name() == name);
        if let Some(policy) = policy {
            return policy.sources().to_vec();
        }
        let manager = self.managers.iter().find(|entry| entry.name == name);
        if let Some(manager) = manager {
            return manager.sources.clone();
        }
        (self.projectors.iter())
            .find(|entry| entry.name == name)
            .map_or_else(
                || self.catalog().aggregates().map(str::to_string).collect(),
                |entry| entry.sources.clone(),
            )
    }

    /// Check every upcaster's chain against its aggregate's current types
    /// as they are now (decision 14.155): an in-process upcaster's rules as
    /// registered (checked when registered too, against the types then), a
    /// sidecar's as its last description states them, each refused for a
    /// rule taking a current type, two rules taking one type, or a chain not
    /// ending in current types; a sidecar's description is also held to its
    /// component and aggregate. What CI runs beside the golden replay
    /// fixtures ([`assert_replay_fixtures`](super::assert_replay_fixtures)).
    /// A sidecar not described yet cannot be checked: it is named in
    /// [`UpcastersChecked::unchecked`], never passed.
    pub fn check(&self) -> Result<UpcastersChecked, Vec<Misconfigured>> {
        let mut checked = UpcastersChecked::default();
        let mut problems = Vec::new();
        for aggregate in self.catalog.upcast_aggregates() {
            match self.catalog.check_upcaster(aggregate) {
                Some(found) => problems.extend(found),
                None => checked.unchecked.push(aggregate.to_string()),
            }
        }
        match problems.is_empty() {
            true => Ok(checked),
            false => Err(problems),
        }
    }

    /// Route `aggregate` to `coordinator`, a coordinator elsewhere that owns
    /// its streams, on angzarr's `CommandHandlerCoordinatorService`: every
    /// command naming it, the application's and every policy step's, is
    /// checked and identified here (its id fixed before it leaves, so a
    /// retry is deduplicated there), then handed to it (`Handle`, or
    /// `Record` for a fact), and nothing of it is loaded or written here.
    /// Its answer comes back as a local aggregate's would. Refused for an aggregate
    /// registered already, here or remote, and for one whose events a
    /// policy, projector or process manager here handles
    /// ([`Misconfigured::RemoteSource`]), whichever registered first: a
    /// remote aggregate stays remote, its events never here.
    pub fn remote(
        &mut self,
        aggregate: &str,
        coordinator: impl CommandHandlerCoordinatorService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let manager = (self.managers.iter())
            .find(|entry| entry.sources.iter().any(|source| source == aggregate))
            .map(|entry| entry.name.as_str());
        self.catalog.list_remote(aggregate, manager)?;
        self.remotes
            .insert(aggregate.to_string(), Box::new(coordinator));
        Ok(self)
    }

    /// The coordinator elsewhere that owns `aggregate`'s streams
    /// ([`Registry::remote`]); `None` for one handled here, or unknown.
    pub(crate) fn remote_coordinator(
        &self,
        aggregate: &str,
    ) -> Option<&dyn CommandHandlerCoordinatorService> {
        self.remotes.get(aggregate).map(|elsewhere| &**elsewhere)
    }
}

/// What [`Registry::check`] did not check.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UpcastersChecked {
    /// The aggregates whose upcaster it could not check, in name order: a
    /// sidecar's not described yet.
    pub unchecked: Vec<String>,
}

/// Refused when `upcaster`, given for `aggregate`, upcasts another
/// aggregate's payloads ([`Misconfigured::UpcasterForAnotherAggregate`]).
fn its_own(aggregate: &str, upcaster: &Upcaster) -> Result<(), Misconfigured> {
    match upcaster.aggregate() == aggregate {
        true => Ok(()),
        false => Err(Misconfigured::UpcasterForAnotherAggregate {
            aggregate: aggregate.to_string(),
            upcaster: upcaster.aggregate().to_string(),
        }),
    }
}

/// Refused when `descriptor` is a process manager's: one takes no command
/// and no fact (decision 14.118), so it registers as a process manager,
/// never as an aggregate.
fn an_aggregates(descriptor: &ComponentDescriptor) -> Result<(), Misconfigured> {
    let kind = super::misconfigured::kind_of(descriptor);
    if kind != ComponentKind::ProcessManager {
        return Ok(());
    }
    Err(Misconfigured::DescriptorNoKind {
        component: descriptor.name.clone(),
    })
}

#[cfg(test)]
#[path = "registry.test.rs"]
mod tests;
