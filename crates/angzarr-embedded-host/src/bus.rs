//! The [`App`](crate::App)'s own bus: the application's bus-run
//! projectors, policies and process managers delivered their committed
//! events over a transport the host hands it, the bus built, served and
//! stopped by the App ([`AppBuilder::bus_over`](crate::AppBuilder::bus_over),
//! [`AppBuilder::bus_from_store`](crate::AppBuilder::bus_from_store)). The
//! host never builds or drives angzarr's bus itself.
//!
//! What runs on the bus is what a [`BusSubscription`] says: a projector
//! (angzarr-router's `DynProjectorHandler`, boxed) over its scope, or a
//! policy or process manager ([`BusPolicy`]), never one the registry runs
//! inline (refused), its position kept as an inline one's is. The rules are
//! angzarr-embedded's bus's (`angzarr_embedded::Bus`): never both inline and
//! on the bus, positions shared, a policy whose positions are kept in
//! memory refused.
//!
//! **Lifecycle.** [`AppBuilder::start`](crate::AppBuilder::start) resumes
//! the inline work owed first, then builds the bus over the App's one
//! store and kernel, subscribes every subscription (a refusal fails the
//! start with the bus's `Misconfigured`, the App stopped again) and
//! hands its serve to the host's spawner
//! ([`AppBuilder::spawn_on`](crate::AppBuilder::spawn_on)): no thread,
//! runtime or task of its own, and no connection: the transport, and the
//! client under it, are the host's.
//! [`App::caught_up`](crate::App::caught_up) says where each subscription
//! stands against the store (its catch-up pass, its held streams), and
//! [`App::readiness`](crate::App::readiness) each component's readiness,
//! its letters counted: never its health. [`App::shutdown`](crate::App::shutdown)
//! stops the bus first and awaits its drain (positions recorded, the
//! transport closed), then the children, then the stores; dropping the App
//! tells the bus to stop, and the serve drains on its own.
//!
//! A transport's failure is the store's `Unavailable` as the bus sees it,
//! its cause `angzarr-embedded-host-bus-transport`: the transport's code
//! and its own text as data.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{
    self, CaughtUp, Delivery, Feed, Following, Handler, MaybeSend, Opening, PullTransport, Pumped,
    Served, Settle, Stop, StopHandle, Subscription,
};
use angzarr_embedded::angzarr_ports::{Arg, Cause, Changes};
use angzarr_embedded::angzarr_router::router::DynProjectorHandler;
use angzarr_embedded::v1::ComponentKind;
use angzarr_embedded::{
    Bus, BusPolicy, CommitNotify, Host as BusHost, KernelError, Misconfigured, Outbox, Processed,
    ReadStore, RuntimeMemory, Spawn, Store, StoreError, Timestamp, Watch,
};
use coded_diagnostic::Diagnostic;
use tokio::sync::oneshot;

use crate::app::Core;
use crate::spawn::{spawned, Joined};

/// One component the App's bus serves: a projector over its scope, or a
/// policy or process manager over its sources
/// ([`Subscription::projector`], [`Subscription::policy`]).
pub type BusSubscription = Subscription<Box<dyn DynProjectorHandler>, BusPolicy>;

/// What a transport's failure is, as the store's `Unavailable`'s cause.
const TRANSPORT: &str = "angzarr-embedded-host-bus-transport";

/// `error`, a transport's, as the store's error the bus carries: its code
/// and its text, as data.
fn reported(error: impl Diagnostic) -> StoreError {
    StoreError::Unavailable(Cause::new(
        TRANSPORT,
        [
            ("transport_code", Arg::Str(error.code().to_string())),
            ("ext_err_txt", Arg::Str(error.to_string())),
        ],
    ))
}

/// A host's pull transport, its failures the store's error, as
/// angzarr-embedded's bus takes a transport's.
pub(crate) struct Reported<P>(pub(crate) P);

/// [`Reported`]'s feed.
pub(crate) struct ReportedFeed<F>(F);

impl<P> PullTransport for Reported<P>
where
    P: PullTransport,
    P::Error: Diagnostic,
{
    type Token = P::Token;
    type Error = StoreError;
    type Feed<'t>
        = ReportedFeed<P::Feed<'t>>
    where
        Self: 't;

    fn ack_wait(&self) -> Option<Duration> {
        self.0.ack_wait()
    }

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Self::Feed<'t>, StoreError> {
        self.0
            .open(opening)
            .await
            .map(ReportedFeed)
            .map_err(reported)
    }
}

impl<F> Feed for ReportedFeed<F>
where
    F: Feed,
    F::Token: MaybeSend,
    F::Error: Diagnostic,
{
    type Token = F::Token;
    type Error = StoreError;

    async fn next(&self) -> Result<(F::Token, Box<Delivery>), StoreError> {
        self.0.next().await.map_err(reported)
    }

    async fn settle(&self, token: F::Token, settle: Settle) -> Result<(), StoreError> {
        self.0.settle(token, settle).await.map_err(reported)
    }

    async fn close(self) -> Result<(), StoreError> {
        self.0.close().await.map_err(reported)
    }
}

/// What a bus's serve ends with: what it served, or why it stopped.
pub(crate) type Ended = Result<Served, KernelError>;

/// What the bus's subscriptions came to at its start: the caught-up handle
/// of a bus that serves, or the subscription refused.
type Subscribed = Result<CaughtUp, Misconfigured>;

/// A bus's serve, type-erased: given the App's parts, its subscriptions,
/// its stop and where to say how its subscriptions came out, the serve.
pub(crate) type Launch = Box<
    dyn FnOnce(
            Arc<Core>,
            Arc<RuntimeMemory>,
            Vec<BusSubscription>,
            Stop,
            oneshot::Sender<Subscribed>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Ended> + Send>>
        + Send
        + Sync,
>;

/// The instant a served step is recorded at: the wall clock.
fn wall_clock() -> Timestamp {
    crate::app::now()
}

/// Every subscription subscribed on `bus`, then `told` how they came out,
/// then the bus served until `stop`.
async fn serve<B>(
    mut bus: B,
    subscriptions: Vec<BusSubscription>,
    caught_up: CaughtUp,
    stop: Stop,
    told: oneshot::Sender<Subscribed>,
) -> Ended
where
    B: angzarr_bus::Bus<
        Projector = Box<dyn DynProjectorHandler>,
        Policy = BusPolicy,
        Refused = Misconfigured,
        Error = KernelError,
    >,
{
    for subscription in subscriptions {
        if let Err(refused) = bus.subscribe(subscription) {
            drop(told.send(Err(refused)));
            return Ok(Served::default());
        }
    }
    drop(told.send(Ok(caught_up)));
    bus.serve(stop, |_: &angzarr_bus::Report<'_>| {}).await
}

/// The serve of a bus over `transport`, on `store`.
pub(crate) fn over<S, P>(store: Arc<S>, transport: P) -> Launch
where
    S: Store + Outbox + Processed + ReadStore + Send + Sync + 'static,
    P: PullTransport + Send + Sync + 'static,
    P::Error: Diagnostic,
{
    Box::new(move |core, memory, subscriptions, stop, told| {
        Box::pin(async move {
            let kernel = core.kernel(memory);
            let clock = wall_clock;
            let host = BusHost::new(
                &*store,
                &kernel,
                &clock,
                core.wait(),
                Duration::MAX,
                Following::FullScan,
            );
            let bus = Bus::over(Pumped::new(Reported(transport)), host);
            let caught_up = bus.caught_up();
            serve(bus, subscriptions, caught_up, stop, told).await
        })
    })
}

/// The serve of a bus over the store's own transport, told by the
/// store's change feed which streams each commit touched, polled every
/// `every` and woken by its commits.
pub(crate) fn from_store<S>(store: Arc<S>, every: Duration) -> Launch
where
    S: Store
        + Outbox
        + Processed
        + ReadStore
        + Watch
        + CommitNotify
        + Changes
        + Send
        + Sync
        + 'static,
{
    Box::new(move |core, memory, subscriptions, stop, told| {
        Box::pin(async move {
            let kernel = core.kernel(memory);
            let clock = wall_clock;
            let host = BusHost::new(
                &*store,
                &kernel,
                &clock,
                core.wait(),
                every,
                Following::Changes(&*store),
            )
            .pushed_by(&*store);
            let bus = Bus::new(host);
            let caught_up = bus.caught_up();
            serve(bus, subscriptions, caught_up, stop, told).await
        })
    })
}

/// The App's bus, as its builder holds it until start.
pub(crate) struct Planned {
    pub(crate) launch: Launch,
    pub(crate) subscriptions: Vec<BusSubscription>,
}

/// A bus being served: its stop, its serve's end, and where each of its
/// subscriptions stands. Dropped, it tells the serve to stop.
pub(crate) struct Hosted {
    stop: StopHandle,
    task: Option<Joined<Ended>>,
    pub(crate) caught_up: CaughtUp,
    /// Each subscription's kind, by its name: what its readiness reports
    /// it as.
    pub(crate) kinds: BTreeMap<String, ComponentKind>,
}

/// What [`start`] came to: the bus served, or its subscription refused.
pub(crate) enum Started {
    Serving(Hosted),
    Refused(Misconfigured),
}

/// Each of `subscriptions`' kind, by its handler's name: a projector, or
/// the policy's or process manager's own.
fn kinds(subscriptions: &[BusSubscription]) -> BTreeMap<String, ComponentKind> {
    (subscriptions.iter())
        .map(|subscription| match subscription.handler() {
            Handler::Projector { projector, .. } => {
                (projector.name().to_string(), ComponentKind::Projector)
            }
            Handler::Policy(policy) => (policy.name().to_string(), policy.kind()),
        })
        .collect()
}

/// What a serve the host's executor dropped before its end leaves: [`Spawn`]
/// runs every task to its end, so only a host breaking that does it.
const DROPPED: &str = "the host's spawner dropped the bus's serve before its end";

/// `planned` launched on a task handed to `spawn`, the host's spawner,
/// through `core`'s kernel: once every subscription is subscribed (or one
/// refused), what it came to.
pub(crate) async fn start(
    planned: Planned,
    core: Arc<Core>,
    memory: Arc<RuntimeMemory>,
    spawn: &dyn Spawn,
) -> Started {
    let kinds = kinds(&planned.subscriptions);
    let (stop_handle, stop) = angzarr_bus::stop();
    let (told, said) = oneshot::channel();
    let serving = (planned.launch)(core, memory, planned.subscriptions, stop, told);
    let task = spawned(spawn, serving);
    match said.await {
        Ok(Ok(caught_up)) => Started::Serving(Hosted {
            stop: stop_handle,
            task: Some(task),
            caught_up,
            kinds,
        }),
        Ok(Err(refused)) => {
            drop(task.ended().await);
            Started::Refused(refused)
        }
        // The serve ended before it said: it panicked, which is the
        // caller's (resumed here), or the host's executor dropped it.
        Err(_) => match task.ended().await {
            Some(_) => unreachable!("a serve says how its subscriptions came out before it ends"),
            None => panic!("{DROPPED}"),
        },
    }
}

impl Hosted {
    /// Stopped: told to drain, and its serve awaited. What it served, or
    /// why it stopped. A panic in it is the caller's.
    pub(crate) async fn stopped(mut self) -> Ended {
        self.stop.fire();
        let task = self
            .task
            .take()
            .expect("a hosted bus's task is held until it stops");
        task.ended().await.expect(DROPPED)
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        self.stop.fire();
    }
}

#[cfg(test)]
#[path = "bus.test.rs"]
mod tests;
