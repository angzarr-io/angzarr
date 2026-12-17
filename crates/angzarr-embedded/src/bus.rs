//! The bus: angzarr core's generic bus ([`angzarr_bus::Hub`]) hosted on
//! the kernel, its handlers reached through the kernel, over the store's
//! own transport ([`angzarr_bus::StoreTransport`]) or any other
//! ([`Bus::over`]). The trait is the interface, the distributed
//! coordinator's as well (angzarr-project's `docs/design/bus-interface.md`);
//! angzarr core's conformance suite holds this bus to it
//! (`bus_contract.test.rs`).
//!
//! What the generic bus does (positions as a mark per stream, every
//! delivery settled after its answer, dedup by the mark, order and
//! references from the store, credit, stop and drain) is angzarr core's. What
//! this module adds is the kernel:
//!
//! - **A projector's item** is upcast (a failed upcast is held), handed as
//!   one event (a fork page is passed over, its sequence counted), and its
//!   failure classed by the kernel: a retryable one retried (served)
//!   to the kernel's cap, then dead-lettered and passed; any other
//!   dead-lettered at once (`Kernel::project_served`). A purged stream's
//!   tombstone is such an event.
//! - **A policy's item is a step through the outbox**
//!   (`Kernel::react_served`): the kernel reacts, routes and stamps the
//!   outputs (their ids `ids::reaction_id`'s), writes them to the
//!   outbox with the policy's position past the event in one write, then
//!   relays them (each a step in its target, then cleared); what they
//!   wrote is the bus's to hand on, as any write's. A crash after the write leaves the entries pending:
//!   they are relayed when the policy is next served, and the policy is
//!   not run again for that event. Its failure is the kernel's
//!   (dead-lettered, the position past it under
//!   its position as its failure setting says,
//!   [`OnHandlerFailure`](super::OnHandlerFailure), or held).
//! - **A process manager's item is its step** (`Kernel::manage_served`),
//!   served as a policy's is: the kernel's step, its events, its
//!   position past the event and its outputs written to the outbox in one
//!   write, then each output sent and its entry cleared. An output left owed is sent when the process manager
//!   is next served.
//! - **Every receiver is the bus's** (decision 14.171): the registry's,
//!   subscribed by [`Bus::registered`], and any [`BusPolicy`] or projector
//!   subscribed beside them under a name of its own. A position is the
//!   next sequence under the receiver's name, so a driven bus and a served
//!   one over the same store share it.
//! - **A triggered catch-up of a handler on the bus**
//!   ([`Kernel::catch_up`](super::Kernel::catch_up),
//!   [`Kernel::behind_streams`](super::Kernel::behind_streams)) is asked
//!   through the bus's [`angzarr_bus::Standing`], which the kernel's
//!   memory knows while the bus lives: the bus's serve hands the stream
//!   through its lane, as an arriving event's catch-up hands it. A serve's
//!   start catches up only what changed since each subscription's restart
//!   cursor, once its host says where it is kept ([`Host::restarting`]);
//!   without, nothing (decision 14.166, as the owner amended it).
//! - **A store lost for good under an item's step** (its read of the
//!   handler's letters, a policy's commit, a letter kept) is answered
//!   [`Answer::Lost`], never held (decision 14.164): the bus ends its
//!   serve on it, the item unsettled, to be handed again after the restart
//!   that mends the store.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_bus::{
    Admitted, Answer, Handler, Hub, Item, Positions, Pumped, RetryPolicy, Scope, StoreRead,
    StoreTransport, Transport,
};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::Message;
use angzarr_ports::{Codec, Opaque, Page, Time};
use angzarr_proto::v1::{ComponentDescriptor, ComponentKind, Cover, EventBook};
use angzarr_router::router::{DynProjectorHandler, PolicyComponent, ProcessManagerHandler};
use coded_diagnostic::Report;
use prost_types::Timestamp;

use super::check::Sampled;
use super::dead_letter::Component;
use super::driver::Driver;
use super::error::KernelError;
use super::failures::DriveTurn;
use super::handle::served::store_failed;
use super::handle::{Kernel, OutboxOwner};
use super::hatch::DescribedPolicy;
use super::misconfigured::Misconfigured;
use super::projector::project_request;
use super::registry::{PolicyEntry, ProcessManagerEntry};
use super::route::Handed;
use super::store::{
    step_mark, Advance, CommitNotify, Outbox, PositionKey, Processed, ReadStore, Store, StoreError,
    StreamRef, Watch,
};

/// A policy or a process manager a bus serves, never the registry: a
/// policy generated ([`BusPolicy::new`]) or written by hand as
/// angzarr-router's `PolicyComponent` ([`BusPolicy::described`]), a process
/// manager generated ([`BusPolicy::managed`]) or as angzarr-router's
/// `ProcessManagerHandler` ([`BusPolicy::process_manager`]), each as its
/// generated descriptor declares it, as
/// [`Registry::policy`](super::Registry::policy),
/// [`Registry::described_policy`](super::Registry::described_policy),
/// [`Registry::process_manager`](super::Registry::process_manager) and
/// [`Registry::described_process_manager`](super::Registry::described_process_manager) take
/// one.
pub struct BusPolicy {
    served: Served,
}

/// What a [`BusPolicy`] serves.
enum Served {
    Policy(PolicyEntry),
    Manager(ProcessManagerEntry),
}

impl BusPolicy {
    /// The generated `policy` as `descriptor` declares it; refused as
    /// [`Registry::policy`](super::Registry::policy) refuses one.
    pub fn new<P: super::Policy>(
        descriptor: ComponentDescriptor,
        policy: P,
    ) -> Result<BusPolicy, Misconfigured> {
        let (described, output_aggregate) = super::policy::described(descriptor, policy)?;
        Ok(BusPolicy::entry(Box::new(described), output_aggregate))
    }

    /// `policy`, written by hand as angzarr-router's `PolicyComponent`, as
    /// `descriptor` declares it: its name, sources, output aggregate and
    /// sends; refused as
    /// [`Registry::described_policy`](super::Registry::described_policy)
    /// refuses one.
    pub fn described(
        descriptor: ComponentDescriptor,
        policy: impl PolicyComponent + 'static,
    ) -> Result<BusPolicy, Misconfigured> {
        let (described, output_aggregate) = DescribedPolicy::new(descriptor, policy)?;
        Ok(BusPolicy::entry(Box::new(described), output_aggregate))
    }

    /// The generated process manager `P` (angzarr-codegen's adapter, or one
    /// written by hand on the typed [`ProcessManager`](super::ProcessManager))
    /// as `descriptor` declares it, each fresh instance built by `factory`;
    /// refused as [`Registry::process_manager`](super::Registry::process_manager)
    /// refuses one.
    pub fn managed<P: super::ProcessManager>(
        descriptor: ComponentDescriptor,
        factory: impl Fn() -> P + Send + Sync + 'static,
    ) -> Result<BusPolicy, Misconfigured> {
        let dispatch = super::managed::described(&descriptor, factory)?;
        BusPolicy::process_manager(descriptor, dispatch)
    }

    /// `handler`, a process manager (decision 14.136), as `descriptor`
    /// declares it: its name, its instances' aggregate, its sources, its
    /// starting types, its sends and its own events; refused as
    /// [`Registry::described_process_manager`](super::Registry::described_process_manager)
    /// refuses the descriptor. Its aggregate is no other component's
    /// (refused when the bus subscribes it).
    pub fn process_manager(
        descriptor: ComponentDescriptor,
        handler: impl ProcessManagerHandler + 'static,
    ) -> Result<BusPolicy, Misconfigured> {
        let entry = ProcessManagerEntry::new(&descriptor, Box::new(handler))?;
        Ok(BusPolicy {
            served: Served::Manager(entry),
        })
    }

    fn entry(
        dispatch: Box<dyn angzarr_router::router::DynPolicyComponent>,
        output_aggregate: String,
    ) -> BusPolicy {
        BusPolicy {
            served: Served::Policy(PolicyEntry {
                dispatch: std::sync::Arc::from(dispatch),
                output_aggregate,
            }),
        }
    }

    /// Its name: its outputs' component, and its position's handler.
    pub fn name(&self) -> &str {
        match &self.served {
            Served::Policy(entry) => entry.name(),
            Served::Manager(entry) => &entry.name,
        }
    }

    /// The aggregates whose events it handles.
    pub fn sources(&self) -> &[String] {
        match &self.served {
            Served::Policy(entry) => entry.sources(),
            Served::Manager(entry) => &entry.sources,
        }
    }

    /// Its kind: a policy or a process manager, as its readiness and its
    /// dead letters name it.
    pub fn kind(&self) -> ComponentKind {
        self.component().kind
    }

    /// Its kind, as its dead letters name it.
    fn component(&self) -> Component<'_> {
        match &self.served {
            Served::Policy(entry) => Component::policy(entry.name()),
            Served::Manager(entry) => entry.component(),
        }
    }
}

/// What a bus is served on: the store, the kernel its handlers' failures
/// and its policies' steps go through, the host's time they are stamped
/// by and it waits on, and the push. See [`Bus::new`].
pub struct Host<'h, S> {
    store: &'h S,
    kernel: &'h Kernel<'h>,
    time: &'h dyn Time,
    every: Duration,
    push: Option<&'h dyn CommitNotify>,
    following: angzarr_bus::Following<'h>,
    retry: Option<RetryPolicy>,
    restart: Option<(
        &'h dyn angzarr_bus::ChangeSource,
        &'h dyn angzarr_bus::CursorKeep,
    )>,
    excused: Excused<'h>,
    paused: Option<RuntimeConditions>,
    identity: Option<angzarr_proto::uuid::Uuid>,
    /// A driven bus's ([`Bus::driven`]): each hand taken in its turn on its
    /// handler and stream ([`KernelDispatch`]).
    driven: bool,
}

/// The projectors a SIMPLE call named and the stream it committed to: its
/// drive hands them nothing of that stream ([`Host::excusing`]).
#[derive(Clone, Copy, Default)]
pub(crate) struct Excused<'h> {
    names: &'h [String],
    stream: Option<&'h Cover>,
}

impl Excused<'_> {
    /// Whether projector `name` is excused `stream`.
    fn excuses(&self, name: &str, stream: &Cover) -> bool {
        let same = |of: &&Cover| of.aggregate == stream.aggregate && of.root == stream.root;
        self.stream.filter(same).is_some() && self.names.iter().any(|named| named == name)
    }
}

impl<'h, S> Host<'h, S> {
    /// Served from `store`, through `kernel` (whose registry's catalog
    /// upcasts, and whose retry and bug settings hold), on `time`, the
    /// host's (a served step stamped at its instant, every wait on its
    /// timer, which counts from when its future is made, as
    /// [`Time::sleep`] says, and every jitter its draw): over the store's own
    /// transport ([`Bus::new`]) polling its change token every `every`; over
    /// another ([`Bus::over`]), `every` unused.
    pub fn new(
        store: &'h S,
        kernel: &'h Kernel<'h>,
        time: &'h dyn Time,
        every: Duration,
        following: angzarr_bus::Following<'h>,
    ) -> Host<'h, S> {
        Host {
            store,
            kernel,
            time,
            every,
            push: None,
            following,
            retry: None,
            restart: None,
            excused: Excused::default(),
            paused: None,
            identity: None,
            driven: false,
        }
    }

    /// Its store's identity is `identity`
    /// ([`EventStore::identity`](angzarr_ports::EventStore::identity), read
    /// by the host): every position a self-positioned projector is asked
    /// for is asked under it (decision 14.172), so one holding positions of
    /// another store's history clears itself first. Until told, it is
    /// asked under none.
    pub fn identified(mut self, identity: Option<angzarr_proto::uuid::Uuid>) -> Host<'h, S> {
        self.identity = identity;
        self
    }

    /// Woken by every commit `notify` pushes as well as by the poll, which
    /// still sees what the push does not (another process's commits).
    pub fn pushed_by(mut self, notify: &'h dyn CommitNotify) -> Host<'h, S> {
        self.push = Some(notify);
        self
    }

    /// Each subscription the store keeps the positions of caught up at its
    /// serve's start on what changed since its restart cursor in `changes`,
    /// the store's change feed, kept in `cursors` (the owner's amendment of
    /// decision 14.166; [`angzarr_bus::Hub::restarting`]): an event committed
    /// and never handed before a crash is handed at the next start, over any
    /// transport. Until told, a start catches nothing up.
    pub fn restarting(
        mut self,
        changes: &'h dyn angzarr_bus::ChangeSource,
        cursors: &'h dyn angzarr_bus::CursorKeep,
    ) -> Host<'h, S> {
        self.restart = Some((changes, cursors));
        self
    }

    /// Hands nothing while `conditions` hold UNWRITABLE (decision 14.164,
    /// `health.md` §4): every hand waits for it to clear, whatever path
    /// it came by (a transport's delivery, a catch-up asked of the bus at
    /// its start or by an operator, a gap filled from the store).
    pub fn paused_by(mut self, conditions: RuntimeConditions) -> Host<'h, S> {
        self.paused = Some(conditions);
        self
    }

    /// Driven after a SIMPLE call that named `projectors` and committed to
    /// `stream`: no retry in sync (decision 14.171), so the drive hands
    /// none of them anything of `stream`. The call handed each its events
    /// once, from its position; what it left unhanded, its failure
    /// included, stays owed (dropped, the position where it was) for the
    /// stream's next event or the next start, and the call waits at most
    /// one deadline.
    pub fn excusing(mut self, projectors: &'h [String], stream: &'h Cover) -> Host<'h, S> {
        self.excused = Excused {
            names: projectors,
            stream: Some(stream),
        };
        self
    }

    /// Held deliveries retried as `retry` says, not as the kernel retries
    /// a step within it ([`Bus::over`]).
    pub fn retrying(mut self, retry: RetryPolicy) -> Host<'h, S> {
        self.retry = Some(retry);
        self
    }
}

/// The store's own transport, polled on the host's timer, pumped: a pull
/// feed woken by the store's commits.
pub type StoreFed<'h, S> = Pumped<StoreTransport<'h, S, dyn Time + 'h>>;

/// How the generic bus reaches the kernel's handlers.
pub struct KernelDispatch<'h, S> {
    store: &'h S,
    kernel: &'h Kernel<'h>,
    time: &'h dyn Time,
    /// The application's codec, else none: what an event the bus hands in
    /// memory is put back into bytes with, for a handler's request.
    codec: &'h dyn Codec,
    excused: Excused<'h>,
    paused: Option<RuntimeConditions>,
    /// Whether its bus is driven ([`Bus::driven`]): then each hand is
    /// taken in its turn on its handler and stream, and the handler's
    /// position moved in it. See [`KernelDispatch::in_turn`].
    turns: bool,
    /// The trackers of the projectors that keep their positions apart from
    /// the store (their own, or in memory), by name: where a driven hand
    /// reads and moves such a projector's position.
    trackers: std::sync::Mutex<std::collections::BTreeMap<String, Arc<dyn Positions>>>,
}

impl<S> KernelDispatch<'_, S> {
    /// Resolves once nothing pauses a hand ([`Host::paused_by`]): at once
    /// when nothing does.
    async fn writable(&self) {
        let Some(conditions) = &self.paused else {
            return;
        };
        loop {
            let seen = conditions.version();
            if !conditions.holds(crate::v1::RuntimeCondition::Unwritable) {
                return;
            }
            conditions.changed(seen).await;
        }
    }
}

/// Subscriptions served from one store on a kernel, each by its own
/// instances: angzarr core's [`angzarr_bus::Bus`], serving projector
/// subscriptions (a `DynProjectorHandler`, boxed) and policy subscriptions
/// ([`BusPolicy`]), delivered by `T` (the store's own transport unless
/// [`Bus::over`] says). See the module.
pub struct Bus<'h, S: Store + Outbox, T = StoreFed<'h, S>> {
    hub: Hub<'h, T, S, KernelDispatch<'h, S>, StoreRead<'h, S>>,
    /// The kernel's memory, which knows this bus's standing (numbered
    /// `served`) while it lives: a triggered catch-up of a handler it
    /// serves is asked through it ([`Kernel::catch_up`](super::Kernel::catch_up)).
    kernel: &'h Kernel<'h>,
    served: u64,
    /// Its store's identity, what a self-positioned projector is asked
    /// under ([`Host::identified`]).
    identity: Option<angzarr_proto::uuid::Uuid>,
}

impl<S: Store + Outbox, T> Drop for Bus<'_, S, T> {
    fn drop(&mut self) {
        self.kernel.memory().unserved(self.served);
    }
}

impl<'h, S: Store + Outbox + ReadStore + Processed + Watch> Bus<'h, S> {
    /// A bus with no subscription, served on `host` over the store's own
    /// transport: woken by `host`'s push, polled on its timer.
    pub fn new(host: Host<'h, S>) -> Bus<'h, S> {
        let mut transport = StoreTransport::new(host.store, host.time, host.every, host.following);
        if let Some(push) = host.push {
            transport = transport.pushed_by(push);
        }
        Bus::over(Pumped::new(transport), host)
    }
}

impl<'h, S: Store + Outbox, T> Bus<'h, S, T> {
    /// Drive the bus on this call until it is quiet (decision 14.171;
    /// [`angzarr_bus::Hub::drive`]): what the store's change feed names
    /// since `since` handed to every subscription it concerns, the
    /// reactions' own writes after it, so every reaction has run when it
    /// returns. A failure is never retried or passed by a failure setting,
    /// a permanent one dead-lettered (see `crate::driver`): its work stays
    /// owed, handed
    /// again at its stream's next event or at the next start. Its host's
    /// restart ([`Host::restarting`]) is the change feed it reads: without
    /// one, it drives nothing. Each settlement is reported to `report`, as
    /// a serve reports it.
    pub fn drive<'d, F>(
        &'d self,
        since: angzarr_bus::Since<'d>,
        report: F,
    ) -> impl Future<Output = Result<angzarr_bus::Served, KernelError>>
           + angzarr_bus::MaybeSend
           + use<'d, 'h, S, T, F>
    where
        S: Processed + angzarr_bus::MaybeSync,
        T: angzarr_bus::MaybeSync,
        F: FnMut(&angzarr_bus::Report<'_>) + angzarr_bus::MaybeSend + 'd,
    {
        self.hub.drive(since, report)
    }

    /// [`Bus::drive`] with a served bus's semantics
    /// ([`angzarr_bus::Hub::drive_served`]): each failure follows the
    /// retry policy, its retries waited on the host's timer in the drive,
    /// and the handler's failure setting. What a served in-process bus
    /// does, run to quiet by the caller: for tests of the async
    /// configuration.
    pub fn drive_served<'d, F>(
        &'d self,
        since: angzarr_bus::Since<'d>,
        report: F,
    ) -> impl Future<Output = Result<angzarr_bus::Served, KernelError>>
           + angzarr_bus::MaybeSend
           + use<'d, 'h, S, T, F>
    where
        S: Processed + angzarr_bus::MaybeSync,
        T: angzarr_bus::MaybeSync,
        F: FnMut(&angzarr_bus::Report<'_>) + angzarr_bus::MaybeSend + 'd,
    {
        self.hub.drive_served(since, report)
    }

    /// A bus with no subscription, served on `host` (its push and its
    /// `every` unused), its deliveries made by `transport`. What
    /// `transport` never delivers (an event its broker was never given) is
    /// handed when a later event of its stream reveals the gap, filled from
    /// the store, or at a catch-up an operator triggers: a stream's last
    /// event waits until then. Its held deliveries are retried as the host says
    /// ([`Host::retrying`]), else as the kernel retries
    /// ([`Kernel::retryable`]): its retries the cap (none: never given up),
    /// its backoff each delay, its time's draw the jitter.
    pub fn over(transport: T, host: Host<'h, S>) -> Bus<'h, S, T> {
        // The application's codec, which the store's reader decodes
        // through, once for every subscription: none, and every event is
        // handed as its bytes.
        let codec: &'h dyn Codec = host.kernel.registry().decoder().unwrap_or(&Opaque);
        let dispatch = KernelDispatch {
            store: host.store,
            kernel: host.kernel,
            time: host.time,
            excused: host.excused,
            paused: host.paused.clone(),
            codec,
            turns: host.driven,
            trackers: std::sync::Mutex::default(),
        };
        // Retrying off is a budget of zero (the owner's ruling,
        // 2026-12-17): the first retryable failure spends it, dead-lettered
        // and then under the handler's failure setting, never held for
        // ever. Only a host's own policy (`Host::retrying`) gives none up.
        let retry = host.kernel.retryable();
        let policy = host.retry.unwrap_or(RetryPolicy {
            cap: Some(retry.max_retries),
            backoff: retry.backoff,
        });
        let reads = StoreRead::new(host.store).decoding(codec);
        let mut hub = Hub::reading(transport, host.store, dispatch, reads, host.time);
        if let Some((changes, cursors)) = host.restart {
            hub = hub.restarting(changes, cursors);
        }
        let served = host.kernel.memory().served(hub.standing());
        Bus {
            hub: hub.retrying(policy),
            kernel: host.kernel,
            served,
            identity: host.identity,
        }
    }

    /// Where each of its subscriptions stands, by name (served by a
    /// running serve, its held streams): the handle a host keeps (taken
    /// before it serves) and reads each subscription's readiness from, its
    /// letters counted by the store
    /// ([`DeadLetterStore::letter_counts`](super::DeadLetterStore::letter_counts)),
    /// and asks a triggered catch-up through. Readiness never changes
    /// health: a subscription behind is served (decision 14.159). See
    /// [`angzarr_bus::Standing`].
    pub fn standing(&self) -> angzarr_bus::Standing {
        self.hub.standing()
    }
}

impl<'h, S: Store + Outbox> Bus<'h, S, Undelivered> {
    /// A bus with no subscription that no task serves: driven by each call
    /// ([`Bus::drive`]; decision 14.171), its change feed the host's
    /// restart ([`Host::restarting`]). Its transport delivers nothing:
    /// a drive reads the feed itself. Drives over one store run at once:
    /// each hand is taken in its turn on its handler and stream, kept in
    /// the kernel's memory, so a handler is handed each event of a stream
    /// once, and a drive never waits for one over other streams.
    pub fn driven(host: Host<'h, S>) -> Bus<'h, S, Undelivered> {
        Bus::over(
            Undelivered,
            Host {
                driven: true,
                ..host
            },
        )
    }
}

/// The transport of a driven bus ([`Bus::driven`]): it delivers nothing,
/// as a drive never runs a transport.
pub struct Undelivered;

impl angzarr_bus::Transport for Undelivered {
    type Error = StoreError;

    async fn run<'a, K: angzarr_bus::Sink>(
        &'a self,
        _: angzarr_bus::Opening<'a>,
        _: &'a K,
        stop: angzarr_bus::Stop,
    ) -> Result<(), StoreError> {
        stop.fired().await;
        Ok(())
    }
}

impl<S, T> angzarr_bus::Bus for Bus<'_, S, T>
where
    S: Store + Outbox + Processed,
    T: Transport<Error = StoreError>,
{
    type Projector = Box<dyn DynProjectorHandler>;
    type Policy = BusPolicy;
    type Refused = Misconfigured;
    type Error = KernelError;

    /// Refused for a name another subscription on the bus has, the
    /// registry's readers' included once [`Bus::registered`] subscribed
    /// them (never two readers of one name)
    /// ([`Misconfigured::ComponentRegistered`]: the name keys its
    /// positions), and for a remote source ([`Misconfigured::RemoteSource`]:
    /// its events are its coordinator's). A policy whose positions
    /// are kept in memory is refused too
    /// ([`Misconfigured::EphemeralPolicy`],
    /// `ANGZARR_REASON_POSITIONS_NOT_ATOMIC`): its position moves with its
    /// outputs in the store's one write. A projector may keep its positions
    /// in memory (`Subscription::ephemeral`): it is handed every stream from
    /// 0 each serve, nothing is stored under its name, and it must be
    /// idempotent. A projector that keeps its own position (decision
    /// 14.172) is its own tracker ([`KeptPositions`](super::KeptPositions)),
    /// whatever tracker its subscription names: nothing is stored under its
    /// name, and its marks are what it answers, asked under the store's
    /// identity ([`Host::identified`]).
    fn subscribe(
        &mut self,
        subscription: angzarr_bus::Subscription<Self::Projector, BusPolicy>,
    ) -> Result<(), Misconfigured> {
        let subscription = super::kept::tracked(subscription, self.identity);
        let tracked = match (subscription.handler(), subscription.tracker()) {
            (Handler::Projector { projector, .. }, Some(tracker)) => {
                Some((projector.name().to_string(), Arc::clone(tracker)))
            }
            _ => None,
        };
        (self.hub).subscribe(subscription)?;
        if let Some((name, tracker)) = tracked {
            self.hub.dispatch().tracking(name, tracker);
        }
        Ok(())
    }

    fn serve(
        &mut self,
        stop: angzarr_bus::Stop,
        report: impl FnMut(&angzarr_bus::Report<'_>) + angzarr_bus::MaybeSend,
    ) -> impl Future<Output = Result<angzarr_bus::Served, KernelError>> + angzarr_bus::MaybeSend
    {
        self.hub.serve(stop, report)
    }
}

impl<S, T> Bus<'_, S, T>
where
    S: Store + Outbox + Processed,
    T: Transport<Error = StoreError>,
{
    /// Subscribe every event receiver of the kernel's registry, answering
    /// the names subscribed (decision
    /// 14.171): each policy and process manager over its sources, one at a
    /// time, and each projector over its sources, the registry's own
    /// handlers under their own names, so a driven bus and a served one
    /// over the same store keep one position per receiver. Registered
    /// once, a receiver is the same whether this bus is served or driven,
    /// over any transport.
    /// A receiver subscribed again by name is refused
    /// ([`Misconfigured::ComponentRegistered`]): a receiver is run in one
    /// place.
    pub fn registered(&mut self) -> Result<Vec<String>, Misconfigured> {
        use angzarr_bus::Bus as _;
        let registry = self.kernel.registry();
        let one = std::num::NonZeroUsize::MIN;
        for entry in registry.all_policies() {
            let policy = BusPolicy {
                served: Served::Policy(entry.clone()),
            };
            self.subscribe(angzarr_bus::Subscription::policy(one, policy))?;
        }
        for entry in registry.all_managers() {
            let manager = BusPolicy {
                served: Served::Manager(entry.clone()),
            };
            self.subscribe(angzarr_bus::Subscription::policy(one, manager))?;
        }
        for entry in registry.projectors() {
            let Some((first, rest)) = entry.sources.split_first() else {
                continue;
            };
            let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
            let scope = Scope::of(first, &rest);
            let projector: Box<dyn DynProjectorHandler> = Box::new(Lent(entry.handler.clone()));
            let credit = angzarr_bus::Credit::new(one);
            self.subscribe(angzarr_bus::Subscription::projector(
                scope, credit, projector,
            ))?;
        }
        Ok(self
            .hub
            .subscriptions()
            .into_iter()
            .map(|(name, _)| name.to_string())
            .collect())
    }
}

impl<S: Store + Outbox> KernelDispatch<'_, S> {
    /// What the bus answers for `item` when its handler `name` is handed
    /// nothing: its stream parked, or the handler halted, by its failure
    /// setting (decision 14.163), dropped, its position kept, for the
    /// catch-up the lift runs to read again; held when the store cannot
    /// say. None when it is handed the item.
    async fn stopped(&self, name: &str, item: &Item<'_>) -> Option<Answer> {
        if !Driver::of(item).follows_setting() {
            // Driven, no setting parks or halts it (see `crate::driver`):
            // its stream's next event runs its owed work.
            return None;
        }
        let stopped = (self.kernel).stopped(self.store, name, item.stream, item.recorded);
        match stopped.await {
            Ok(false) => None,
            Ok(true) => Some(Answer::Dropped),
            Err(error) => Some(store_failed(error)),
        }
    }

    /// Handler `name`'s turn for `item`, on a driven bus ([`Bus::driven`]):
    /// its turn on the handler and the stream (`RuntimeMemory::turn`), so
    /// no other drive hands that handler that stream while it is held, and
    /// drives over other streams never wait for it, and where the handler
    /// is on the stream, read in the turn: the position its step moves
    /// from, which it moves in the turn. An item the handler is past
    /// already (another drive handed it) is answered handled, never handed
    /// again. On a served bus, no turn: its lanes order it.
    async fn turned(
        &self,
        name: &str,
        item: &Item<'_>,
    ) -> Result<(Option<DriveTurn<'_>>, Option<u64>), Answer> {
        if !self.turns {
            return Ok((None, None));
        }
        let turn = self.kernel.memory().turn(name, item.stream).await;
        match self.position(name, item.stream).await {
            Ok(at) if at > item.sequence => Err(Answer::Handled),
            Ok(at) => Ok((Some(turn), Some(at))),
            Err(error) => Err(store_failed(error)),
        }
    }

    /// Projector `name`'s tracker, if it keeps its positions apart from
    /// the store.
    fn tracker(&self, name: &str) -> Option<Arc<dyn Positions>> {
        let trackers = self.trackers.lock();
        let trackers = trackers.unwrap_or_else(std::sync::PoisonError::into_inner);
        trackers.get(name).cloned()
    }

    /// Projector `name` keeps its positions in `tracker`.
    fn tracking(&self, name: String, tracker: Arc<dyn Positions>) {
        let trackers = self.trackers.lock();
        let mut trackers = trackers.unwrap_or_else(std::sync::PoisonError::into_inner);
        trackers.insert(name, tracker);
    }

    /// Where handler `name` is on `stream` now: its tracker's mark, else
    /// its position in the store.
    async fn position(&self, name: &str, stream: &Cover) -> Result<u64, StoreError> {
        match self.tracker(name) {
            Some(tracker) => tracker.mark(name, stream).await,
            None => {
                let stream = StreamRef::try_from(stream)?;
                let key = PositionKey {
                    handler: name,
                    stream,
                };
                self.store.position(key).await
            }
        }
    }

    /// Projector `name`'s position moved past `item` from `at`, in its
    /// turn: landed, or covered by a mark already past it. The bus's own
    /// write after it finds it covered.
    async fn moved(&self, name: &str, item: &Item<'_>, at: u64) -> Result<(), Answer> {
        let next = item.sequence + 1;
        let moved = match self.tracker(name) {
            Some(tracker) => tracker.record(name, item.stream, (at, next)).await,
            None => {
                let advance = Advance {
                    handler: name,
                    stream: item.stream,
                    held: at,
                    next,
                };
                step_mark(self.store, &advance).await.map(drop)
            }
        };
        match moved {
            Ok(()) => Ok(()),
            Err(error) if error.covers_mark(next) => Ok(()),
            Err(error) => Err(store_failed(error)),
        }
    }

    /// Projector `name` handed `item`, unless its stream is parked or the
    /// handler halted: what it answered.
    async fn projected(
        &self,
        projector: &dyn DynProjectorHandler,
        name: &str,
        item: Item<'_>,
    ) -> Answer {
        if let Some(stopped) = self.stopped(name, &item).await {
            return stopped;
        }
        let page = match item.page.encoded(self.codec) {
            Ok(page) => page,
            Err(error) => return Answer::Held(Report::of(&error).into()),
        };
        let (book, at) = {
            let catalog = self.kernel.registry().catalog();
            let next = item.sequence + 1;
            let pages = vec![page];
            match project_request(catalog, item.stream, pages, next).await {
                Err(error) => return Answer::Held(crate::error::fault_of_kernel(&error)),
                Ok(request) => {
                    let book = request.events.unwrap_or_default();
                    // A fork page is never handed, but its sequence counts.
                    if book.pages.is_empty() {
                        return Answer::Handled;
                    }
                    (book, Some((item.stream, item.sequence)))
                }
            }
        };
        let now = Timestamp::from(self.time.now());
        let handed = handed(&book, item.page);
        let served = self
            .kernel
            .project_served(
                self.store,
                (name, projector),
                (&book, handed),
                (at, item.attempt, item.last),
                (now, Driver::of(&item)),
            )
            .await;
        match served {
            Ok(()) => Answer::Handled,
            Err(answer) => answer,
        }
    }

    /// Policy `name` handed `item`, its position moving from `held`: what
    /// it answered.
    async fn reacted(&self, policy: &BusPolicy, name: &str, item: Item<'_>, held: u64) -> Answer {
        // A tombstone is no event a policy is called for: its position
        // moves past it, alone.
        if item.page.is_tombstone() {
            let position = Advance {
                handler: name,
                stream: item.stream,
                held,
                next: item.sequence + 1,
            };
            // Landed or covered, the item is handled.
            return match step_mark(self.store, &position).await {
                Ok(_) => Answer::Handled,
                Err(error) => store_failed(error),
            };
        }
        if let Some(stopped) = self.stopped(name, &item).await {
            return stopped;
        }
        let bytes = match item.page.encoded(self.codec) {
            Ok(bytes) => bytes,
            Err(error) => return Answer::Held(Report::of(&error).into()),
        };
        let page = (&bytes, typed(item.page));
        let sampled = (Sampled::at(self.time), Driver::of(&item));
        let at = (item.stream, held);
        let reacted = match &policy.served {
            Served::Policy(entry) => {
                let step = self
                    .kernel
                    .react_served(self.store, entry, at, page, sampled);
                step.await
            }
            Served::Manager(entry) => {
                let step = self
                    .kernel
                    .manage_served(self.store, entry, at, page, sampled);
                step.await
            }
        };
        let driven = !Driver::of(&item).follows_setting();
        let Err(failure) = reacted else {
            if driven {
                self.kernel.memory().release(name, item.stream);
            }
            return Answer::Handled;
        };
        if driven {
            // Driven, no park mark is written (see `crate::driver`): the
            // stream whose work stays owed is held in the runtime's memory
            // until it is handed (decision 14.165), so the handler's
            // readiness names it.
            self.kernel.memory().hold(name, item.stream);
        }
        if let Some(cause) = failure.lost_cause() {
            return Answer::Lost(cause.clone());
        }
        let failure = crate::error::fault_of(&failure);
        let at = match StreamRef::try_from(item.stream) {
            Ok(stream) => {
                let position = PositionKey {
                    handler: name,
                    stream,
                };
                self.store.position(position).await
            }
            Err(error) => Err(error),
        };
        match at {
            Ok(at) if at > item.sequence => Answer::Passed(failure),
            Err(StoreError::Lost { cause }) => Answer::Lost(cause),
            _ => Answer::Held(failure),
        }
    }
}

impl<S: Store + Outbox> angzarr_bus::Dispatch for KernelDispatch<'_, S> {
    type Projector = Box<dyn DynProjectorHandler>;
    type Policy = BusPolicy;
    type Refused = Misconfigured;
    type Error = KernelError;

    fn admit(
        &self,
        handler: &Handler<Self::Projector, BusPolicy>,
    ) -> Result<Admitted, Misconfigured> {
        let registry = self.kernel.registry();
        let catalog = registry.catalog();
        let admitted = match handler {
            Handler::Projector { scope, projector } => Admitted {
                name: projector.name().to_string(),
                scope: scope.clone(),
            },
            Handler::Policy(policy) => {
                let name = policy.name().to_string();
                if let Served::Manager(entry) = &policy.served {
                    let owned = &entry.aggregate;
                    let registered = registry.reads_as(&name);
                    if !registered && (catalog.is_here(owned) || catalog.is_remote(owned)) {
                        return Err(Misconfigured::AlreadyRegistered {
                            aggregate: owned.clone(),
                        });
                    }
                }
                let Some((first, rest)) = policy.sources().split_first() else {
                    return Err(Misconfigured::NoInputAggregate {
                        component: name,
                        kind: policy.component().kind.as_str_name().to_string(),
                    });
                };
                let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
                Admitted {
                    name,
                    scope: Scope::of(first, &rest),
                }
            }
        };
        let aggregates = admitted.scope.aggregates();
        if let Some(remote) = aggregates.iter().find(|source| catalog.is_remote(source)) {
            return Err(Misconfigured::RemoteSource {
                aggregate: remote.clone(),
                component: admitted.name,
            });
        }
        Ok(admitted)
    }

    fn taken(&self, name: &str) -> Misconfigured {
        Misconfigured::ComponentRegistered {
            component: name.to_string(),
        }
    }

    fn non_atomic_policy(&self, name: &str) -> Misconfigured {
        Misconfigured::EphemeralPolicy {
            component: name.to_string(),
        }
    }

    async fn opened<'a>(
        &'a self,
        handler: &'a Handler<Self::Projector, BusPolicy>,
        _: &'a str,
    ) -> Result<(), KernelError> {
        match handler {
            Handler::Policy(BusPolicy { served }) => {
                let owner = match served {
                    Served::Policy(entry) => OutboxOwner::Policy(entry),
                    Served::Manager(entry) => OutboxOwner::Manager(entry),
                };
                let sampled = Sampled::at(self.time);
                self.kernel.relay_served(self.store, owner, sampled).await
            }
            Handler::Projector { .. } => Ok(()),
        }
    }

    async fn project<'a>(
        &'a self,
        projector: &'a Self::Projector,
        name: &'a str,
        item: Item<'a>,
    ) -> Answer {
        if self.excused.excuses(name, item.stream) {
            return Answer::Dropped;
        }
        self.writable().await;
        let (_turn, at) = match self.turned(name, &item).await {
            Ok(turned) => turned,
            Err(answer) => return answer,
        };
        // Boxed: the step is a large future, awaited deep in a host's own.
        let answer = Box::pin(self.projected(&**projector, name, item)).await;
        match (at, &answer) {
            (Some(at), Answer::Handled | Answer::Passed(_)) => {
                match self.moved(name, &item, at).await {
                    Ok(()) => answer,
                    Err(answer) => answer,
                }
            }
            _ => answer,
        }
    }

    async fn missing<'a>(
        &'a self,
        handler: &'a Handler<Self::Projector, BusPolicy>,
        name: &'a str,
        stream: &'a Cover,
        sequence: u64,
        missing: u64,
    ) -> Result<(), KernelError> {
        let component = match handler {
            Handler::Policy(policy) => policy.component(),
            Handler::Projector { .. } => Component::projector(name),
        };
        let now = Timestamp::from(self.time.now());
        let waits = (stream, sequence, missing);
        let kept = self
            .kernel
            .missing_served(self.store, component, waits, now);
        kept.await.map_err(KernelError::Store)
    }

    async fn react<'a>(&'a self, policy: &'a BusPolicy, name: &'a str, item: Item<'a>) -> Answer {
        self.writable().await;
        let (_turn, at) = match self.turned(name, &item).await {
            Ok(turned) => turned,
            Err(answer) => return answer,
        };
        let held = at.unwrap_or(item.recorded);
        // Boxed: the step is a large future, awaited deep in a host's own.
        Box::pin(self.reacted(policy, name, item, held)).await
    }
}

/// A projector of the registry, as a bus's subscription holds it: the
/// registry's own handler, shared.
struct Lent(std::sync::Arc<dyn DynProjectorHandler>);

impl angzarr_router::router::ProjectorHandler for Lent {
    fn name(&self) -> &str {
        self.0.name()
    }

    async fn dispatch(
        &self,
        request: &angzarr_router::cpb::ProjectRequest,
    ) -> Result<angzarr_router::cpb::ProjectResponse, angzarr_router::error::CodedError> {
        self.0.dispatch(request).await
    }

    /// The registry's projector's own keeper (decision 14.172): a
    /// self-positioned projector is its own tracker on the bus too.
    fn keeper(&self) -> Option<&dyn angzarr_router::router::PositionKeeper> {
        self.0.keeper()
    }
}

/// `page`'s event, if it is in memory: none where it is carried as its
/// bytes, which its handler decodes.
fn typed(page: &Page) -> Option<&Message> {
    page.event().filter(|event| event.as_opaque().is_none())
}

/// What of `book` (`page`, upcast) a projector is handed in memory: each
/// part of the page whose payload is still the type it was carried as.
fn handed(book: &EventBook, page: &Page) -> Handed {
    let mut handed = Handed::default();
    let Some(event) = typed(page) else {
        return handed;
    };
    for part in &book.pages {
        let at = part.sequence.unwrap_or_default();
        let same =
            angzarr_router::page_event(part).is_some_and(|any| any.type_url == event.type_url());
        if same && at.sequence == page.plain_sequence() {
            handed.push(&at, event.clone());
        }
    }
    handed
}

/// Why a named projector was handed nothing of a stream: its stream
/// parked, or it halted, by its failure setting (decision 14.163).
#[derive(Debug)]
pub(crate) struct Stopped {
    handler: String,
    stream: String,
}

impl Stopped {
    pub(crate) fn of(handler: &str, stream: &Cover) -> Stopped {
        Stopped {
            handler: handler.to_string(),
            stream: crate::error::cover_text(stream),
        }
    }
}

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl coded_diagnostic::Diagnostic for Stopped {
    fn code(&self) -> &str {
        coded_diagnostic::code!("handler-stopped")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![
            ("handler", self.handler.as_str().into()),
            ("stream", self.stream.as_str().into()),
        ]
    }
}

#[cfg(test)]
#[path = "bus.test.rs"]
mod tests;
