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
//!   failure classed as an inline projector's is: a retryable one retried
//!   to the kernel's cap, then dead-lettered and passed; any other
//!   dead-lettered at once (`Kernel::project_served`). A purged stream's
//!   tombstone is such an event.
//! - **A policy's item is a step through the outbox**
//!   (`Kernel::react_served`): the kernel reacts, routes and stamps the
//!   outputs (their ids `ids::reaction_id`'s), writes them to the
//!   outbox with the policy's position past the event in one write, then
//!   relays them (each a step in its target, then cleared), and settles
//!   what they wrote (the targets' inline policies and the inline
//!   projectors). A crash after the write leaves the entries pending:
//!   they are relayed when the policy is next served, and the policy is
//!   not run again for that event. Its failure is the kernel's
//!   (dead-lettered, the position past it under
//!   [`OnPolicyBug::MovePast`](super::OnPolicyBug), or held).
//! - **A process manager's item is its step** (`Kernel::manage_served`),
//!   served as a policy's is: the kernel's inline step, its events, its
//!   position past the event and its outputs written to the outbox in one
//!   write, then each output sent and its entry cleared, and what was
//!   written settled. An output left owed is sent when the process manager
//!   is next served.
//! - **A policy or process manager on the bus** ([`BusPolicy`]) is one the
//!   registry does not hold, never both: no chain runs it, and
//!   [`Kernel::resume`](super::Kernel::resume) never touches it. Its
//!   position is an inline one's (the next sequence, under its name), so
//!   one moved between the two keeps its place.
//! - **A bus over another transport sweeps** ([`Bus::over`]): what its
//!   broker was never given (a publish that failed after the commit,
//!   [`Publishes`](crate::Publishes)) is handed at the next sweep of the
//!   store. The store's own transport needs none: its scan is the sweep.

use std::future::Future;
use std::time::Duration;

use angzarr_bus::{
    Admitted, Answer, Handler, Hub, Item, Pumped, RetryPolicy, Scope, StoreRead, StoreTransport,
    Transport,
};
use angzarr_ports::{tombstone, BoxFuture};
use angzarr_proto::v1::{ComponentDescriptor, Cover};
use angzarr_router::router::{DynProjectorHandler, PolicyComponent, ProcessManagerHandler};
use coded_diagnostic::Report;
use prost_types::Timestamp;

use super::dead_letter::Component;
use super::error::{Failure, KernelError};
use super::handle::{Kernel, Wait};
use super::hatch::DescribedPolicy;
use super::misconfigured::Misconfigured;
use super::projector::project_request;
use super::registry::{PolicyEntry, ProcessManagerEntry};
use super::route::Rejected;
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
                dispatch,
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

    /// Its kind, as its dead letters name it.
    fn component(&self) -> Component<'_> {
        match &self.served {
            Served::Policy(entry) => Component::policy(entry.name()),
            Served::Manager(entry) => entry.component(),
        }
    }
}

/// A served policy's step's failure, as a report.
fn step_report(failure: Failure<std::convert::Infallible>) -> Report {
    let failure: Failure<Rejected> = match failure {
        Failure::Rejected(never) => match never {},
        Failure::Downstream {
            path,
            error,
            dead_letters,
        } => Failure::Downstream {
            path,
            error,
            dead_letters,
        },
        Failure::Kernel(error) => Failure::Kernel(error),
        Failure::Projection {
            committed,
            failures,
            dead_letters,
        } => Failure::Projection {
            committed,
            failures,
            dead_letters,
        },
    };
    Report::of(&failure)
}

/// What a bus is served on: the store, the kernel its handlers' failures
/// and its policies' steps go through, the clock they are stamped by, the
/// timer, and the push. See [`Bus::new`].
pub struct Host<'h, S> {
    store: &'h S,
    kernel: &'h Kernel<'h>,
    clock: &'h Clock,
    wait: &'h dyn Wait,
    every: Duration,
    push: Option<&'h dyn CommitNotify>,
    following: angzarr_bus::Following<'h>,
    retry: Option<RetryPolicy>,
}

/// The instant a served policy's step is recorded at, and a served
/// handler's dead letters stamped with, as the application samples it.
pub type Clock = dyn Fn() -> Timestamp + Send + Sync;

impl<'h, S> Host<'h, S> {
    /// Served from `store`, through `kernel` (whose registry's catalog
    /// upcasts, and whose retry and bug settings hold), at `clock`'s instant,
    /// on `wait` (the caller's timer): over the store's own transport
    /// ([`Bus::new`]) polling its change token every `every`, over another
    /// ([`Bus::over`]) sweeping the store every `every`.
    pub fn new(
        store: &'h S,
        kernel: &'h Kernel<'h>,
        clock: &'h Clock,
        wait: &'h dyn Wait,
        every: Duration,
        following: angzarr_bus::Following<'h>,
    ) -> Host<'h, S> {
        Host {
            store,
            kernel,
            clock,
            wait,
            every,
            push: None,
            following,
            retry: None,
        }
    }

    /// Woken by every commit `notify` pushes as well as by the poll, which
    /// still sees what the push does not (another process's commits).
    pub fn pushed_by(mut self, notify: &'h dyn CommitNotify) -> Host<'h, S> {
        self.push = Some(notify);
        self
    }

    /// Held deliveries retried as `retry` says, not as the kernel retries
    /// a step within it ([`Bus::over`]).
    pub fn retrying(mut self, retry: RetryPolicy) -> Host<'h, S> {
        self.retry = Some(retry);
        self
    }
}

/// The kernel's [`Wait`] as the store transport's timer.
impl angzarr_bus::Timer for dyn Wait + '_ {
    fn after(&self, after: Duration) -> BoxFuture<'_, ()> {
        self.wait(after)
    }
}

/// The host's [`Wait`] as the hub's timer: where it retries a read of the
/// store that failed.
struct Waiting<'h>(&'h dyn Wait);

impl angzarr_bus::Timer for Waiting<'_> {
    fn after(&self, after: Duration) -> BoxFuture<'_, ()> {
        self.0.wait(after)
    }
}

/// The store's own transport, polled on the host's timer, pumped: a pull
/// feed woken by the store's commits.
pub type StoreFed<'h, S> = Pumped<StoreTransport<'h, S, dyn Wait + 'h>>;

/// How the generic bus reaches the kernel's handlers.
pub struct KernelDispatch<'h, S> {
    store: &'h S,
    kernel: &'h Kernel<'h>,
    clock: &'h Clock,
}

/// Subscriptions served from one store on a kernel, each by its own
/// instances: angzarr core's [`angzarr_bus::Bus`], serving projector
/// subscriptions (a `DynProjectorHandler`, boxed) and policy subscriptions
/// ([`BusPolicy`]), delivered by `T` (the store's own transport unless
/// [`Bus::over`] says). See the module.
pub struct Bus<'h, S: Store + Outbox, T = StoreFed<'h, S>> {
    hub: Hub<'h, T, S, KernelDispatch<'h, S>, StoreRead<'h, S>>,
}

impl<'h, S: Store + Outbox + ReadStore + Processed + Watch> Bus<'h, S> {
    /// A bus with no subscription, served on `host` over the store's own
    /// transport: woken by `host`'s push, polled on its timer.
    pub fn new(host: Host<'h, S>) -> Bus<'h, S> {
        let mut transport = StoreTransport::new(host.store, host.wait, host.every, host.following);
        if let Some(push) = host.push {
            transport = transport.pushed_by(push);
        }
        Bus::hosted(Pumped::new(transport), host)
    }
}

impl<'h, S: Store + Outbox, T> Bus<'h, S, T> {
    /// A bus with no subscription, served on `host` (its push unused), its
    /// deliveries made by `transport`, each subscription's scope swept
    /// every `host`'s `every` on its timer once caught up
    /// ([`Hub::sweeping`]): what `transport` never delivers (an event its
    /// broker was never given, the last of its stream) is handed within
    /// that period. Its held deliveries are retried as the host says
    /// ([`Host::retrying`]), else as the kernel retries
    /// ([`Kernel::retryable`]): its retries the cap (none: never given up),
    /// its backoff each delay, its timer's draw the jitter.
    pub fn over(transport: T, host: Host<'h, S>) -> Bus<'h, S, T> {
        let every = host.every;
        let Bus { hub } = Bus::hosted(transport, host);
        Bus {
            hub: hub.sweeping(every),
        }
    }

    /// A bus with no subscription, served on `host` (its push and its
    /// `every` unused), its deliveries made by `transport`, unswept: its
    /// held deliveries retried as [`Bus::over`] says.
    fn hosted(transport: T, host: Host<'h, S>) -> Bus<'h, S, T> {
        let dispatch = KernelDispatch {
            store: host.store,
            kernel: host.kernel,
            clock: host.clock,
        };
        let retry = host.kernel.retryable();
        let policy = host.retry.unwrap_or(RetryPolicy {
            cap: (retry.max_retries > 0).then_some(retry.max_retries),
            initial: retry.initial_backoff,
            multiplier: retry.multiplier,
            max: retry.max_backoff,
            jitter: retry.jitter,
        });
        let wait = host.wait;
        let reads = StoreRead::new(host.store);
        let hub = Hub::reading(transport, host.store, dispatch, reads, Waiting(wait));
        Bus {
            hub: hub.retrying(policy, move || wait.draw()),
        }
    }

    /// Which of its subscriptions are caught up from the store, by name:
    /// the handle a host keeps (taken before it serves) and reports its
    /// readiness from (its `grpc.health.v1` SERVING). See
    /// [`angzarr_bus::CaughtUp`].
    pub fn caught_up(&self) -> angzarr_bus::CaughtUp {
        self.hub.caught_up()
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

    /// Refused for a name another subscription on the bus has, or a reader
    /// the kernel's registry runs inline has (a policy, a projector or a
    /// process manager: never both, and never two readers of one name)
    /// ([`Misconfigured::ComponentRegistered`]: the name keys its
    /// positions), and for a remote source ([`Misconfigured::RemoteSource`]:
    /// its events are its coordinator's). A policy whose positions
    /// are kept in memory is refused too
    /// ([`Misconfigured::EphemeralPolicy`],
    /// `ANGZARR_REASON_POSITIONS_NOT_ATOMIC`): its position moves with its
    /// outputs in the store's one write. A projector may keep its positions
    /// in memory (`Subscription::ephemeral`): it is handed every stream from
    /// 0 each serve, nothing is stored under its name, and it must be
    /// idempotent.
    fn subscribe(
        &mut self,
        subscription: angzarr_bus::Subscription<Self::Projector, BusPolicy>,
    ) -> Result<(), Misconfigured> {
        self.hub.subscribe(subscription)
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
        let name = match handler {
            Handler::Projector { projector, .. } => projector.name(),
            Handler::Policy(policy) => policy.name(),
        };
        if registry.reads_as(name) {
            return Err(self.taken(name));
        }
        let admitted = match handler {
            Handler::Projector { scope, projector } => Admitted {
                name: projector.name().to_string(),
                scope: scope.clone(),
            },
            Handler::Policy(policy) => {
                let name = policy.name().to_string();
                if let Served::Manager(entry) = &policy.served {
                    let owned = &entry.aggregate;
                    if catalog.is_here(owned) || catalog.is_remote(owned) {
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
        let now = (self.clock)();
        match handler {
            Handler::Policy(BusPolicy {
                served: Served::Policy(entry),
            }) => self.kernel.relay_pending(self.store, entry, now).await,
            Handler::Policy(BusPolicy {
                served: Served::Manager(entry),
            }) => self.kernel.relay_owed_served(self.store, entry, now).await,
            Handler::Projector { .. } => Ok(()),
        }
    }

    async fn project<'a>(
        &'a self,
        projector: &'a Self::Projector,
        name: &'a str,
        item: Item<'a>,
    ) -> Answer {
        let (book, at) = {
            let catalog = self.kernel.registry().catalog();
            let next = item.sequence + 1;
            let pages = vec![item.page.clone()];
            match project_request(catalog, item.stream, pages, next).await {
                Err(error) => return Answer::Held(Report::of(&error)),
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
        let now = (self.clock)();
        let served = self
            .kernel
            .project_served(
                self.store,
                (name, &**projector),
                &book,
                (at, item.attempt, item.last),
                now,
            )
            .await;
        match served {
            Ok(()) => Answer::Handled,
            Err((failure, true)) => Answer::Passed(failure),
            Err((failure, false)) => Answer::Held(failure),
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
        let now = (self.clock)();
        let waits = (stream, sequence, missing);
        let kept = self
            .kernel
            .missing_served(self.store, component, waits, now);
        kept.await.map_err(KernelError::Store)
    }

    async fn react<'a>(&'a self, policy: &'a BusPolicy, name: &'a str, item: Item<'a>) -> Answer {
        let page = item.page;
        // A tombstone is no event a policy is called for: its position
        // moves past it, alone.
        if tombstone::is(page) {
            let position = Advance {
                handler: name,
                stream: item.stream,
                held: item.recorded,
                next: item.sequence + 1,
            };
            // Landed or covered, the item is handled.
            return match step_mark(self.store, &position).await {
                Ok(_) => Answer::Handled,
                Err(error) => Answer::Held(Report::of(&KernelError::Store(error))),
            };
        }
        let now = (self.clock)();
        let at = (item.stream, item.recorded);
        let reacted = match &policy.served {
            Served::Policy(entry) => {
                let step = self.kernel.react_served(self.store, entry, at, page, now);
                step.await
            }
            Served::Manager(entry) => {
                let step = self.kernel.manage_served(self.store, entry, at, page, now);
                step.await
            }
        };
        let Err(failure) = reacted else {
            return Answer::Handled;
        };
        let failure = step_report(failure);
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
            _ => Answer::Held(failure),
        }
    }
}

#[cfg(test)]
#[path = "bus.test.rs"]
mod tests;
