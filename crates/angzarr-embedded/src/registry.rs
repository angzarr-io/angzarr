//! Every component an application runs: what each is, its [`Catalog`]
//! entry, and the handler behind it, which the kernel dispatches through.
//!
//! A registration lists the component in the catalog by its descriptor
//! (generated for a Rust component, a child's for a remote one) and keeps
//! its service, each the spec's own, as its generated trait: an aggregate's
//! [`CommandHandlerService`] and, for a typed [`Aggregate`], its factory; a
//! policy's [`PolicyService`]; a reactor's [`ReactorService`]; a projector's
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

use angzarr_ports::DynEventRead;
use angzarr_proto::v1::{ComponentDescriptor, Cover};
use angzarr_proto::v1::{ComponentKind, ReactorDescriptor, RefusedCommand};
use angzarr_router::aggregate::AggregateDispatch;
use angzarr_router::cpb::{
    self, CommandHandlerService, IngesterService, PolicyService, ProjectorService, ReactorService,
    UpcasterService,
};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::aggregate::{restored, Aggregate};
use super::attempts::Attempts;
use super::catalog::{aggregate_of, Catalog, Description};
use super::error::PayloadError;
use super::hatch::Projector;
use super::log;
use super::markup::{self, AsyncProjector};
use super::misconfigured::{deletes_enabled, Misconfigured};
use super::payload::Payload;
use super::reactor::{Reacting, Reaction};
use super::remote::Remote;
use super::route;
use super::upcast::Upcaster;
use super::upcast_rules::UpcasterDescription;

/// A typed [`Aggregate`]'s parts, erased.
struct Typed {
    /// Every fresh `D::State`: a `Factory<D::State>`, boxed.
    fresh: Box<dyn AnyType + Send + Sync>,
    /// Why a fresh `D::State` does not restore a snapshot's state, if it does
    /// not ([`restored`]): a state that takes no snapshots restores none.
    restores: Box<Restores>,
}

/// Why a snapshot's state is not restored, if it is not.
type Restores = dyn Fn(&angzarr_proto::Any) -> Result<(), PayloadError> + Send + Sync;

/// A factory of `S`.
type Factory<S> = Arc<dyn Fn() -> S + Send + Sync>;

/// What dispatches an aggregate's inputs here.
struct Handler {
    /// Its service.
    dispatch: Arc<dyn CommandHandlerService>,
    /// What only a typed aggregate has: its factory.
    typed: Option<Typed>,
}

/// A registered projector: its service (a generated one's through
/// [`markup::Projected`]), with the aggregates whose committed events it is
/// run for.
///
/// Its handler is shared, so what runs it holds
/// the one the registry holds.
pub(crate) struct ProjectorEntry {
    pub(crate) name: String,
    pub(crate) sources: Vec<String>,
    pub(crate) handler: Projector,
}

/// A registered ingester (decision 14.173), as its descriptor declares
/// it: its name and the facts it may record, with the component the
/// runtime pulls from, shared, so the serve that pulls from it holds the
/// registry's own ([`Ingest`](super::Ingest)).
#[derive(Clone)]
pub(crate) struct IngesterEntry {
    /// Its name: its facts' description.
    pub(crate) name: String,
    /// The full names of the facts it may record (its descriptor's
    /// `sends`).
    pub(crate) sends: Vec<String>,
    pub(crate) handler: Arc<dyn IngesterService>,
}

/// A registered policy or reactor (decision 14.173), as a policy's step
/// dispatches it, held in the registry's one list in registration order;
/// its dispatch shared, so what runs it holds the registry's own.
/// A reactor's dispatch is its [`Reacting`](super::reactor::Reacting): its
/// verdict, then its effect, in a policy's React's place.
#[derive(Clone)]
pub(crate) struct PolicyEntry {
    name: String,
    /// The aggregates whose events it handles.
    sources: Vec<String>,
    /// The full names of the commands and facts it may send.
    sends: Vec<String>,
    /// Those of them that any aggregate may take.
    shared_facts: Vec<String>,
    service: Arc<dyn PolicyService>,
    /// `service`, where it is a reactor's.
    reactor: Option<Arc<Reacting>>,
    /// `COMPONENT_KIND_POLICY` or `COMPONENT_KIND_REACTOR`: what its dead
    /// letters name it.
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

    /// Its reaction to `req`'s book, the event of `tries`, held to the
    /// policy's limit.
    pub(crate) async fn react(
        &self,
        req: &Arc<cpb::ReactRequest>,
        tries: &Attempts<'_>,
    ) -> Result<Reaction, CodedError> {
        let (service, req) = (Arc::clone(&self.service), Arc::clone(req));
        let (reactor, acting) = (self.reactor.clone(), tries.acting.cloned());
        let traces = tries.traces();
        let call = || async move {
            if let Some(reactor) = reactor {
                let under = (&*traces, acting.as_deref());
                return reactor.reacted(&req, under).await;
            }
            let answer = service.react(&req, Deadline::NONE).await?;
            Ok(Reaction {
                outputs: answer.outputs,
                already_done: false,
            })
        };
        tries.asked(call).await
    }

    /// Its answer to `req`, a refusal of a command it sent for the event of
    /// `tries`, held to the policy's limit. One that does
    /// not implement `HandleRefusal` has no refusal callback, and is
    /// answered for as a [`Policy`](super::Policy) with none is:
    /// `ANGZARR_REASON_NO_REFUSAL_HANDLER`.
    pub(crate) async fn handle_refusal(
        &self,
        req: &Arc<RefusedCommand>,
        tries: &Attempts<'_>,
    ) -> Result<cpb::HandleRefusalResponse, CodedError> {
        let (service, asked) = (Arc::clone(&self.service), Arc::clone(req));
        let (reactor, acting) = (self.reactor.clone(), tries.acting.cloned());
        let traces = tries.traces();
        let call = || async move {
            match reactor {
                Some(reactor) => {
                    let under = (&*traces, acting.as_deref());
                    reactor.refused(&asked, under).await
                }
                None => service.handle_refusal(&asked, Deadline::NONE).await,
            }
        };
        let answered = tries.asked(call).await;
        answered.map_err(|error| {
            let callback = cpb::policy_service_calls::HANDLE_REFUSAL;
            super::policy::or_no_callback(error, callback, req)
        })
    }

    /// Whether only one copy of it may be at work on an event: a reactor that is not
    /// declared idempotent.
    pub(crate) fn acts_once(&self) -> bool {
        (self.reactor.as_ref()).is_some_and(|reactor| !reactor.is_idempotent())
    }

    /// What its outputs are held to: its name, its `sends`, and which of them
    /// any aggregate may take.
    pub(crate) fn declared(&self) -> super::policy::Declared<'_> {
        super::policy::Declared {
            name: &self.name,
            sends: &self.sends,
            shared_facts: &self.shared_facts,
        }
    }
}

/// A component's service, by its kind: what a program that serves it alone
/// answers its coordinator with ([`Registry::logic`]).
#[derive(Clone)]
pub enum Logic {
    Aggregate(Arc<dyn CommandHandlerService>),
    Policy(Arc<dyn PolicyService>),
    Projector(Arc<dyn ProjectorService>),
    Reactor(Arc<dyn ReactorService>),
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
    remotes: BTreeMap<String, Remote>,
    /// Where every other aggregate is ([`Registry::others`]), if anywhere.
    others: Option<Remote>,
    /// The registered policies, in registration order: the one list.
    policies: Vec<PolicyEntry>,
    projectors: Vec<ProjectorEntry>,
    /// The registered ingesters, in registration order.
    ingesters: Vec<IngesterEntry>,
    /// Every component's descriptor as it was registered, in that order.
    descriptors: Vec<ComponentDescriptor>,
    /// Another program does what its component answers ([`Registry::of_a_served_one`]).
    is_served: bool,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// The registry of a program that serves one component alone ([`Registry::logic`]). A
    /// policy or a reactor that declares deletes is registered whether this build can
    /// delete or not: the coordinator that is given its answers is who deletes, and refuses
    /// it if it cannot ([`Misconfigured::HandlerDeletesNotEnabled`]).
    pub fn of_a_served_one() -> Self {
        Registry {
            is_served: true,
            ..Registry::default()
        }
    }

    /// Registers `components`: a crate's generated `Components`, one component
    /// alone (`adapters::Wallet(value)`), or a function that registers what is
    /// written by hand. Refused at the first that cannot be registered.
    pub fn with(&mut self, components: impl Register) -> Result<&mut Self, Misconfigured> {
        components.register(self)?;
        Ok(self)
    }

    /// Registers `component` under `name` in place of the one it declares, so one
    /// policy, reactor or projector may stand here several times, each with a value of
    /// its own. The name is what its positions and dead letters are kept under, so
    /// a later one finds none of them. An aggregate has no second name: its name
    /// is where its streams are.
    ///
    /// **Warning:** a reactor under a new name acts again on everything old: for it no
    /// event was handled yet. Each stream's whole history is handed to it with the
    /// stream's next event, or by a catch-up. Where that must not be, say from which
    /// instant on it handles events
    /// ([`Settings::component_handles_from`](super::Settings::component_handles_from)),
    /// before it first runs. In an application with an angzarr.yaml the name needs an
    /// entry there too.
    pub fn with_name(
        &mut self,
        name: &str,
        component: impl RegisterAs,
    ) -> Result<&mut Self, Misconfigured> {
        if name.is_empty() {
            return Err(Misconfigured::Unnamed);
        }
        component.register_as(name, self)?;
        Ok(self)
    }

    /// What is registered, read-only: every component's descriptor and
    /// configuration.
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Every component's descriptor as it was registered, unchanged, in that
    /// order: what a program that serves one answers `Describe` with.
    pub fn descriptors(&self) -> &[ComponentDescriptor] {
        &self.descriptors
    }

    /// The service of the one component registered, where it is an aggregate, a
    /// policy, a projector or a reactor, its own verdict among its calls: what a
    /// program that serves it alone hands to its coordinator. `None` for any other registry, and for one component whose
    /// payloads something upcasts, which its service does not do.
    pub fn logic(&self) -> Option<Logic> {
        let upcast = self.catalog.upcast().next().is_some();
        if self.descriptors.len() != 1 || upcast {
            return None;
        }
        if let Some(handler) = self.handlers.values().next() {
            return Some(Logic::Aggregate(Arc::clone(&handler.dispatch)));
        }
        if let Some(projector) = self.projectors.first() {
            return Some(Logic::Projector(Arc::clone(projector.handler.service())));
        }
        let policy = self.policies.first()?;
        Some(match &policy.reactor {
            Some(reactor) => Logic::Reactor(Arc::clone(reactor.service())),
            None => Logic::Policy(Arc::clone(&policy.service)),
        })
    }

    /// The name of every event handler: the projectors', then the policies' and the
    /// reactors', each in the order of their registration.
    pub fn event_handlers(&self) -> impl Iterator<Item = &str> {
        let projectors = self.projectors.iter().map(|entry| entry.name.as_str());
        projectors.chain(self.policies.iter().map(PolicyEntry::name))
    }

    /// The kind of the component registered as `name`: a projector, a policy or
    /// a reactor by its registered name, an aggregate handled here by its
    /// component's; `None` for a name none is registered as, an aggregate's
    /// own among them. What its readiness reports it
    /// as (decision 14.159).
    pub fn kind_of(&self, name: &str) -> Option<ComponentKind> {
        let catalog = &self.catalog;
        if let Some(kind) = catalog.reader_kind(name) {
            return Some(kind);
        }
        if self.ingester(name).is_some() {
            return Some(ComponentKind::Ingester);
        }
        catalog.owns_as(name).then_some(ComponentKind::Aggregate)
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
    /// ([`Misconfigured::DescriptorNotItsComponent`]), and for a command it takes that an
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
        let registered = descriptor.clone();
        self.catalog.list_aggregate(descriptor, current, upcaster)?;
        self.descriptors.push(registered);
        let table = route::table::<D>(Arc::clone(&fresh), &rules_version);
        let probe = Arc::clone(&fresh);
        let restores = move |any: &angzarr_proto::Any| restored(probe(), any).map(drop);
        let handler = Handler {
            dispatch: Arc::new(route::Offering(handlers(table))),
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
    /// `descriptors::DESCRIPTORS`, or the one a child answers `Describe`
    /// with). The kernel knows only what the descriptor says: its state's
    /// descriptor and its rules version, which its events are stamped
    /// with. Refused as [`validate_descriptor`](super::validate_descriptor)
    /// refuses it, for a descriptor of another aggregate than `aggregate`,
    /// and for a command it takes that an ingester registered here sends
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
        if aggregate_of(&descriptor).is_some_and(|named| named != aggregate) {
            return Err(Misconfigured::DescriptorNotItsComponent {
                component: aggregate.to_string(),
                kind: super::misconfigured::kind_of(&descriptor)
                    .as_str_name()
                    .to_string(),
            });
        }
        self.catalog.no_ingester_sends(&descriptor)?;
        let registered = descriptor.clone();
        let description = self.catalog.list_aggregate(descriptor, Vec::new(), None)?;
        self.descriptors.push(registered);
        let handler = Handler {
            dispatch: Arc::new(handler),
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
    /// never answers holds the stream it was asked for.
    ///
    /// `aggregate` may name a policy, a projector or a reactor registered here instead:
    /// the sidecar is its own then, and each event that it is about to be given goes
    /// through it, after the aggregate's own. That is for an event that waited in a
    /// broker while a release came that does not know its type any more, which it would
    /// else answer with nothing. **Warning:** a handler does not say which types it
    /// knows, so its sidecar's rules are checked for two that take one type and for a
    /// cycle alone: a rule that leads to a type that the handler does not know is not
    /// noticed, and the event is passed over. Until the sidecar has first been
    /// described every event waits, and while it is away later, what it took by its last
    /// description.
    ///
    /// Refused for a name not registered here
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
    /// modes, and its events' commuting are the descriptor's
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
    /// read ([`Misconfigured::DescriptorNotItsComponent`]), and a name
    /// registered already ([`Misconfigured::DuplicateComponent`]).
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
        let registered = descriptor.clone();
        let entry = PolicyEntry {
            name: descriptor.name,
            sources: declared.input_aggregates,
            sends: declared.sends,
            shared_facts: declared.shared_facts,
            service: Arc::new(policy),
            reactor: None,
            kind: ComponentKind::Policy,
        };
        self.push_reader(registered, entry)
    }

    /// `entry`, a policy or a reactor, in the ONE list, as `descriptor` declares
    /// it.
    fn push_reader(
        &mut self,
        descriptor: ComponentDescriptor,
        entry: PolicyEntry,
    ) -> Result<&mut Self, Misconfigured> {
        deletes_enabled(&descriptor, self.is_served || cfg!(feature = "delete"))?;
        self.catalog.unnamed(&entry.name)?;
        self.catalog.list_reader(&entry.name, entry.kind);
        self.policies.push(entry);
        self.descriptors.push(descriptor);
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
        let (registered, name) = (descriptor.clone(), descriptor.name.clone());
        let (reacting, declared): (Reacting, ReactorDescriptor) =
            Reacting::new(descriptor, Arc::new(reactor), idempotent)?;
        let reacting = Arc::new(reacting);
        let entry = PolicyEntry {
            name,
            sources: declared.input_aggregates,
            sends: declared.sends,
            shared_facts: declared.shared_facts,
            service: Arc::<Reacting>::clone(&reacting),
            reactor: Some(reacting),
            kind: ComponentKind::Reactor,
        };
        self.push_reader(registered, entry)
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
        self.catalog.unnamed(&descriptor.name)?;
        (self.catalog).list_ingester(&descriptor.name, &declared.sends)?;
        self.descriptors.push(descriptor.clone());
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

    /// The policy (or reactor) registered as `name`.
    pub(crate) fn policy_named(&self, name: &str) -> Option<&PolicyEntry> {
        self.policies.iter().find(|entry| entry.name() == name)
    }

    /// Every registered policy, in registration order.
    pub(crate) fn all_policies(&self) -> impl Iterator<Item = &PolicyEntry> {
        self.policies.iter()
    }

    /// `aggregate`'s handler: what the kernel dispatches its inputs through.
    pub(crate) fn handler(&self, aggregate: &str) -> Option<&Arc<dyn CommandHandlerService>> {
        self.handlers.get(aggregate).map(|h| &h.dispatch)
    }

    /// Register `projector`, the ONE instance of a generated projector
    /// this process runs, holding its ports, as `descriptor`, its generated
    /// descriptor, declares it, as its `ProjectorService`
    /// ([`markup::Projected`]): as
    /// [`Registry::described_projector`] registers any projector, and
    /// refused as it is.
    pub fn projector<P: AsyncProjector>(
        &mut self,
        descriptor: ComponentDescriptor,
        projector: P,
    ) -> Result<&mut Self, Misconfigured> {
        let projected = markup::Projected::new(projector);
        self.described_projector(descriptor, projected)
    }

    /// Register `projector`, a `ProjectorService` (one in another process:
    /// the host's remote projector; one written by hand, the escape hatch;
    /// a generated one, [`Registry::projector`]), as `descriptor`, its
    /// generated descriptor (found by its proto component name), declares
    /// it: its name and its sources, at least one. It
    /// is handed each event of them committed, an event at a time, apart
    /// from the call that committed it. A failure does not stop the other projectors, and is reported, never
    /// the caller's (the events stay committed), each by its class
    /// (decision 14.37, 14.41): a retryable one is run again under the
    /// kernel's [`OnRetryable`](super::OnRetryable) first, any other (a bug, its
    /// own ABORTED among them) is not; then its event is dead-lettered.
    /// Refused for a descriptor that is not a
    /// projector's ([`Misconfigured::DescriptorNoKind`]), no source
    /// ([`Misconfigured::NoInputAggregate`]), a name registered already and
    /// a remote source.
    pub fn described_projector(
        &mut self,
        descriptor: ComponentDescriptor,
        projector: impl ProjectorService + 'static,
    ) -> Result<&mut Self, Misconfigured> {
        let declared = super::hatch::projector_of(&descriptor)?;
        let name = descriptor.name.clone();
        self.catalog.unnamed(&name)?;
        (self.catalog).list_reader(&name, ComponentKind::Projector);
        self.descriptors.push(descriptor);
        self.projectors.push(ProjectorEntry {
            handler: Projector::new(name.clone(), projector),
            name,
            sources: declared.input_aggregates,
        });
        Ok(self)
    }

    /// Whether a load of `stream` may start from its `snapshot`
    /// (docs/design/snapshots.md section 3): the catalog's rules (its
    /// state type and rules version, [`Catalog::snapshot_usable`]), and,
    /// for a typed aggregate, its state restores it ([`State::restore`]), so
    /// a snapshot its state does not restore (a state that takes no
    /// snapshots restores none) is logged ([`log::snapshot_unread`]) and not
    /// offered: the stream is replayed from its first event. Any other
    /// aggregate listed here (one a hand-written handler takes, in this process
    /// or a child's) is held to the catalog's rules alone: whether its state is
    /// one that it decodes, its logic says
    /// (`Contextual::snapshot_undecoded`). One not listed here (a remote
    /// aggregate, an unknown one) has no usable snapshot.
    pub(crate) fn snapshot_usable(
        &self,
        stream: &Cover,
        snapshot: &angzarr_proto::v1::Snapshot,
    ) -> bool {
        let handler = self.handlers.get(&stream.aggregate);
        let typed = handler.and_then(|handler| handler.typed.as_ref());
        if !(self.catalog).snapshot_usable(&stream.aggregate, snapshot) {
            return false;
        }
        let read = (typed.zip(snapshot.state.as_ref())).map(|(typed, any)| (typed.restores)(any));
        let unread = read.and_then(Result::err);
        if let Some(why) = &unread {
            log::snapshot_unread(stream, why);
        }
        unread.is_none()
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

    /// The aggregates whose streams event handler `name` reads; every aggregate
    /// of the catalog for one the registry does not hold.
    pub(crate) fn sources_of(&self, name: &str) -> Vec<String> {
        if let Some(policy) = self.policy_named(name) {
            return policy.sources().to_vec();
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
        for of in self.catalog.upcast() {
            match self.catalog.check_upcaster(of) {
                Some(found) => problems.extend(found),
                None => checked.unchecked.push(of.to_string()),
            }
        }
        match problems.is_empty() {
            true => Ok(checked),
            false => Err(problems),
        }
    }

    /// Route `aggregate` to `remote`, the process that has its streams: every
    /// command naming it, the application's and every policy step's, is
    /// checked and identified here (its id fixed before it leaves, so a
    /// retry is deduplicated there), then handed to it (`Handle`, or
    /// `Record` for a fact), and nothing of it is loaded or written here.
    /// Its answer comes back as a local aggregate's would. Refused for an aggregate
    /// registered already, here or remote. Its events are handled here only where they
    /// are read ([`Remote::events`]) and fed
    /// ([`Settings::fed_by`](super::Settings::fed_by)) from there.
    pub fn remote(&mut self, aggregate: &str, remote: Remote) -> Result<&mut Self, Misconfigured> {
        limited(aggregate, &remote)?;
        self.catalog.list_remote(aggregate)?;
        self.remotes.insert(aggregate.to_string(), remote);
        Ok(self)
    }

    /// Route every aggregate that is registered nowhere, here or by
    /// [`Registry::remote`], to `remote`, which finds the process that has it by
    /// the cover of what it is given. For a program that runs one component alone: a
    /// policy's description says what it sends, and not to which aggregates. The
    /// last one given holds.
    ///
    /// **Warning:** no name is unknown then. A message for an aggregate that is
    /// nowhere is not refused as malformed: it goes to `remote`, and what that
    /// answers decides.
    pub fn others(&mut self, remote: Remote) -> Result<&mut Self, Misconfigured> {
        limited("others", &remote)?;
        self.catalog.others_elsewhere();
        self.others = Some(remote);
        Ok(self)
    }

    /// The process that has `aggregate`'s streams ([`Registry::remote`],
    /// [`Registry::others`]); `None` for one handled here, or unknown.
    pub(crate) fn elsewhere(&self, aggregate: &str) -> Option<&Remote> {
        let other = || {
            self.others
                .as_ref()
                .filter(|_| self.catalog.is_remote(aggregate))
        };
        self.remotes.get(aggregate).or_else(other)
    }

    /// Where `aggregate`'s events are read, one elsewhere ([`Remote::events`]);
    /// `None` for one handled here, or that is not read.
    pub(crate) fn events_elsewhere(&self, aggregate: &str) -> Option<&dyn DynEventRead> {
        self.elsewhere(aggregate)?.events.as_deref()
    }
}

/// Refused where an answer of `remote`, `whose` it is, is waited for no time.
fn limited(whose: &str, remote: &Remote) -> Result<(), Misconfigured> {
    match remote.limit.is_zero() {
        true => Err(Misconfigured::ZeroLimit {
            limit: format!("Remote::limit({whose})"),
        }),
        false => Ok(()),
    }
}

/// What an application is made of, one component or several ([`Registry::with`]).
/// The generated code implements it for a crate's `Components` and for each
/// adapter; a function that takes the registry is one too.
pub trait Register {
    /// Registers this with `registry`.
    fn register(self, registry: &mut Registry) -> Result<(), Misconfigured>;
}

impl<F: FnOnce(&mut Registry) -> Result<(), Misconfigured>> Register for F {
    fn register(self, registry: &mut Registry) -> Result<(), Misconfigured> {
        self(registry)
    }
}

/// A component that may be registered several times, each under a name of its own
/// ([`Registry::with_name`]): a policy, a reactor or a projector.
pub trait RegisterAs {
    /// Registers this with `registry` as `name`.
    fn register_as(self, name: &str, registry: &mut Registry) -> Result<(), Misconfigured>;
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

#[cfg(test)]
#[path = "registry.test.rs"]
mod tests;
