//! The [`App`](crate::App)'s own bus: the application's bus-run
//! projectors, policies and process managers delivered their committed
//! events over a transport the host hands it, the bus built, served and
//! stopped by the App ([`AppBuilder::bus_over`](crate::AppBuilder::bus_over),
//! [`AppBuilder::bus_from_store`](crate::AppBuilder::bus_from_store)). The
//! host never builds or drives angzarr's bus itself.
//!
//! What runs on the bus is every event receiver of the App's registry:
//! its projectors, policies and process managers, registered once and run
//! unchanged whether the bus is served (here) or driven by each call (an
//! App given no bus, [`crate::driven`]; decision 14.171), their positions
//! the bus's under their own names. The rules are angzarr-embedded's bus's
//! (`angzarr_embedded::Bus::registered`): a policy whose positions are
//! kept in memory refused.
//!
//! **Lifecycle.** [`AppBuilder::start`](crate::AppBuilder::start) resumes
//! the work owed first, then builds the bus over the App's one
//! store and kernel, subscribes every receiver (a refusal fails the
//! start with the bus's `Misconfigured` as `HostError::Register`, the App
//! stopped again) and
//! hands its serve to the host's spawner
//! ([`AppBuilder::spawn_on`](crate::AppBuilder::spawn_on)): no thread,
//! runtime or task of its own, and no connection: the transport, and the
//! client under it, are the host's.
//! [`App::standing`](crate::App::standing) says where each subscription
//! stands (served by a running serve, its held streams), and
//! [`App::readiness`](crate::App::readiness) each component's readiness,
//! its letters counted: never its health. [`App::shutdown`](crate::App::shutdown)
//! stops the bus first and awaits its drain (positions recorded, the
//! transport closed), then the children, then the stores; dropping the App
//! tells the bus to stop, and the serve drains on its own.
//!
//! **Rejoin.** A serve that ends on a failure (a transport that fails, a
//! subscription that cannot be reopened) is served again by the App, never
//! by the host's code or a restart (decision 14.164; angzarr-project's
//! `health.md` §6): on [`REJOIN`]'s backoff or the host's, waited out on
//! the host's timer and reset once a rejoined serve receives a message.
//! Meanwhile its handlers are not served (the bus's standing clears as a
//! serve ends) and the runtime's readiness is untouched. A rejoin, like a
//! start, catches up only what changed since each subscription's restart
//! cursor, kept in the store, over the store's own transport and another
//! alike (the owner's amendment of decision 14.166); any other stream is
//! caught up when an event of it arrives, or by a catch-up an operator
//! triggers ([`App::catch_up`](crate::App::catch_up)). Each failure
//! is logged (`angzarr_embedded::log::serve_failed`), counted
//! (`angzarr.serve_failed`, once for each subscription the serve served)
//! and told to the host's report callback
//! ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)),
//! as [`Report::ServeFailed`], beside what each serve reports of its items
//! ([`Report::Served`]): of those, each item failed and each subscription
//! not started is logged too (`angzarr_embedded::log::BUS`), whatever the
//! callback ([`logged`]). A serve that ends on a store lost for good is
//! reported and never rejoined: that would serve again on the lost
//! connection (`health.md` §5); the runtime's STORE_LOST takes its liveness
//! down, and the restart that mends the store serves the bus again.
//!
//! **Paused while unwritable.** While the runtime holds UNWRITABLE
//! (decision 14.164; angzarr-project's `health.md` §4), every serve takes
//! no new delivery: its feed is not asked for one, and is not closed
//! ([`Paused`]), and every hand by any other path (a catch-up asked at
//! the serve's start or by an operator, a gap filled from the store) waits
//! for it to clear (`angzarr_embedded::Host::paused_by`). What it took
//! before stays unsettled under the hub's in-place retry. Once UNWRITABLE
//! clears, the feed is asked again, and hands what is owed from the
//! subscriptions' positions.
//!
//! **Observed.** The bus is served on the App's store observed
//! (`angzarr_embedded::Observed`), each write made with the wedge bound's
//! watch: its own writes and reads set and clear the runtime's conditions
//! (UNWRITABLE, STORE_UNREADABLE, STORE_LOST, STORE_DAMAGED, STORE_LOCKED,
//! WRITER_WEDGED) as a call's do (decision 14.164; angzarr-project's
//! `health.md` §3 to §5).
//!
//! A transport's failure is the store's `Unavailable` as the bus sees it,
//! its cause `angzarr-embedded-host-bus-transport`: the transport's code
//! and its own text as data.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{
    self, Backoff, Delivery, Feed, Following, Lost as _, MaybeSend, Opening, PullTransport, Pumped,
    Settle, Standing, Stop, StopHandle, StoreTransport,
};
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::{Arg, Cause, Changes, FeedCursors};
use angzarr_embedded::v1::RuntimeCondition;
use angzarr_embedded::{
    Bus, CommitNotify, Host as BusHost, Kernel, KernelError, Misconfigured, Observed, Outbox,
    Processed, Projector, ReadStore, Spawn, Store, StoreError, Time, Watch, WriteWatch,
};
use coded_diagnostic::Diagnostic;
use tokio::sync::oneshot;

use crate::error::HostError;
use crate::spawn::{spawned, Joined};

/// What a transport's failure is, as the store's `Unavailable`'s cause.
const TRANSPORT: &str = "angzarr-embedded-host-bus-transport";

/// `error`, a transport's, as the store's error the bus carries: its code
/// and its text, as data.
fn reported(error: impl Diagnostic) -> StoreError {
    StoreError::transient(Cause::new(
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

/// A transport whose feeds take no new delivery while the runtime holds
/// UNWRITABLE (decision 14.164; angzarr-project's `health.md` §4): nothing
/// it took could be recorded.
pub(crate) struct Paused<P> {
    pub(crate) transport: P,
    pub(crate) conditions: RuntimeConditions,
}

/// [`Paused`]'s feed.
pub(crate) struct PausedFeed<F> {
    feed: F,
    conditions: RuntimeConditions,
}

impl<P: PullTransport> PullTransport for Paused<P> {
    type Token = P::Token;
    type Error = P::Error;
    type Feed<'t>
        = PausedFeed<P::Feed<'t>>
    where
        Self: 't;

    fn ack_wait(&self) -> Option<Duration> {
        self.transport.ack_wait()
    }

    async fn open<'t>(&'t self, opening: Opening<'_>) -> Result<Self::Feed<'t>, P::Error> {
        let feed = self.transport.open(opening).await?;
        Ok(PausedFeed {
            feed,
            conditions: self.conditions.clone(),
        })
    }
}

impl<F: Feed> PausedFeed<F> {
    /// Resolves once the runtime does not hold UNWRITABLE: at once when it
    /// does not.
    async fn writable(&self) {
        loop {
            let seen = self.conditions.version();
            if !self.conditions.holds(RuntimeCondition::Unwritable) {
                return;
            }
            self.conditions.changed(seen).await;
        }
    }
}

impl<F: Feed> Feed for PausedFeed<F>
where
    F::Token: MaybeSend,
{
    type Token = F::Token;
    type Error = F::Error;

    async fn next(&self) -> Result<(F::Token, Box<Delivery>), F::Error> {
        self.writable().await;
        self.feed.next().await
    }

    async fn settle(&self, token: F::Token, settle: Settle) -> Result<(), F::Error> {
        self.feed.settle(token, settle).await
    }

    async fn close(self) -> Result<(), F::Error> {
        self.feed.close().await
    }
}

/// gRPC's connection backoff, what a bus serve that ended on a failure
/// rejoins on until the host gives another
/// ([`AppBuilder::rejoin_on`](crate::AppBuilder::rejoin_on)): 1 s, each
/// wait 1.6 times the one before, at most 120 s, each moved up to a fifth
/// either side at random (decision 14.164; angzarr-project's `health.md`
/// §6; gRPC's `connection-backoff.md`).
pub(crate) const REJOIN: Backoff = Backoff {
    initial: Duration::from_secs(1),
    multiplier: 1.6,
    max: Duration::from_secs(120),
    jitter: 0.2,
};

/// What the App's bus tells the host's report callback
/// ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)).
#[derive(Debug)]
pub enum Report<'a> {
    /// What a serve reports of an item, or of a subscription not started
    /// (angzarr-bus's `Report`).
    Served(&'a angzarr_bus::Report<'a>),
    /// A serve ended on `failure`, before it rejoins: `subscriptions` the
    /// names of those it served.
    ServeFailed {
        subscriptions: &'a [String],
        failure: &'a KernelError,
    },
    /// The application stopped, and its event handlers still owed these
    /// streams something ([`Shutdown::pending`](crate::Shutdown::pending)).
    Unfinished(&'a [angzarr_embedded::Pending]),
}

/// The host's report callback, as the App holds it.
pub(crate) type OnReport = Arc<dyn Fn(&Report<'_>) + Send + Sync>;

/// The report callback of a host that gave none: told nothing.
pub(crate) fn unheard() -> OnReport {
    Arc::new(|_: &Report<'_>| {})
}

/// `host`, the host's report callback, each report it is told of an item
/// that failed, a subscription not started or a sequencing anomaly logged
/// first (`angzarr_embedded::log::item_failed`,
/// `angzarr_embedded::log::unstarted`, `angzarr_embedded::log::anomaly`),
/// so none rests on the callback: a host that gave none is told nothing.
/// A serve's own failure is logged where it is counted ([`Rejoin`]); an
/// anomaly is counted where the bus reports it ([`counted`]).
pub(crate) fn logged(host: OnReport) -> OnReport {
    Arc::new(move |report: &Report<'_>| {
        match report {
            Report::Served(angzarr_bus::Report::Failed(failed)) => {
                angzarr_embedded::log::item_failed(failed);
            }
            Report::Served(angzarr_bus::Report::Unstarted(unstarted)) => {
                angzarr_embedded::log::unstarted(unstarted);
            }
            Report::Served(angzarr_bus::Report::Anomaly(anomaly)) => {
                angzarr_embedded::log::anomaly(anomaly);
            }
            Report::Served(angzarr_bus::Report::Handled { .. })
            | Report::ServeFailed { .. }
            | Report::Unfinished(_) => {}
        }
        host(report);
    })
}

/// `report`, what a serve or a drive reported, counted on `metrics` if it
/// is a sequencing anomaly: with the serve failures
/// (`angzarr.serve_failed`), under its subscription and its code, so an
/// operator's alert on the count fires on it too.
pub(crate) fn counted(report: &angzarr_bus::Report<'_>, metrics: &dyn Metrics) {
    if let angzarr_bus::Report::Anomaly(anomaly) = report {
        metrics.serve_failed(&anomaly.subscription, anomaly.code());
    }
}

/// What an event handler that runs beside its store tells, counted on
/// `metrics` and told to `host`, the host's report callback.
pub(crate) fn telling(host: &OnReport, metrics: &Arc<dyn Metrics>) -> angzarr_embedded::Telling {
    let (host, metrics) = (Arc::clone(host), Arc::clone(metrics));
    Arc::new(move |report: &angzarr_bus::Report<'_>| {
        counted(report, &*metrics);
        host(&Report::Served(report));
    })
}

/// What a bus's serve ends with: drained, or why it stopped.
pub(crate) type Ended = Result<(), KernelError>;

/// What the bus's subscriptions came to at its start: the standing of a
/// bus that serves, or the subscription refused.
type Subscribed = Result<Standing, HostError>;

/// What a bus's serve runs on: its store's kernel, and what the host says
/// of the serve itself.
#[derive(Clone)]
pub(crate) struct Hosting {
    pub(crate) kernel: Kernel,
    /// The runtime's own conditions: what the serve pauses on.
    pub(crate) conditions: RuntimeConditions,
    /// The backoff a serve that ended on a failure rejoins on
    /// ([`AppBuilder::rejoin_on`](crate::AppBuilder::rejoin_on)).
    pub(crate) rejoin: Backoff,
    /// The host's report callback
    /// ([`AppBuilder::on_serve_report`](crate::AppBuilder::on_serve_report)).
    pub(crate) report: OnReport,
}

impl Hosting {
    /// How the serve rejoins after a failure.
    fn rejoin(&self) -> Rejoin<'_> {
        Rejoin {
            backoff: self.rejoin,
            time: self.kernel.time(),
            metrics: self.kernel.measured_by(),
            report: &*self.report,
        }
    }
}

/// A bus's serve, type-erased: given what it runs on, its store's wedge
/// watch,
/// its stop and where to say how its subscriptions came out, the serve.
pub(crate) type Launch = Box<
    dyn FnOnce(
            Hosting,
            Arc<WriteWatch>,
            Stop,
            oneshot::Sender<Subscribed>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Ended> + Send>>
        + Send
        + Sync,
>;

/// `bus`, its registry's receivers subscribed as `names` (`told` so), served
/// until `stop`, rejoined after each failure
/// ([`Rejoin`]) but a store lost for good: a rejoin would serve again on
/// the connection that cannot be trusted, a retry in place (decision
/// 14.164, `health.md` section 5), so the serve ends on it, reported, and
/// the runtime's STORE_LOST (set as the store's call failed) takes its
/// liveness down for the restart that mends it.
async fn serve<B>(
    mut bus: B,
    names: Vec<String>,
    (standing, rejoin): (Standing, Rejoin<'_>),
    stop: Stop,
    told: oneshot::Sender<Subscribed>,
) -> Ended
where
    B: angzarr_bus::Bus<Projector = Projector, Refused = Misconfigured, Error = KernelError>,
{
    drop(told.send(Ok(standing)));
    let mut attempt = 0;
    loop {
        let received = AtomicBool::new(false);
        let served = bus.serve(stop.clone(), |report| {
            heard(report, &received);
            counted(report, rejoin.metrics);
            (rejoin.report)(&Report::Served(report));
        });
        let failure = match served.await {
            Ok(served) => return Ok(served),
            Err(failure) => failure,
        };
        if received.load(Ordering::Relaxed) {
            attempt = 0;
        }
        rejoin.failed(&names, &failure);
        if failure.is_lost() || !rejoin.after(attempt, &stop).await {
            return Err(failure);
        }
        attempt = attempt.saturating_add(1);
    }
}

/// Whether `report` says the serve received a message: an item handled
/// or failed (an unstarted subscription received none).
fn heard(report: &angzarr_bus::Report<'_>, received: &AtomicBool) {
    if matches!(
        report,
        angzarr_bus::Report::Handled { .. } | angzarr_bus::Report::Failed(_)
    ) {
        received.store(true, Ordering::Relaxed);
    }
}

/// How a serve that ended on a failure rejoins (decision 14.164;
/// angzarr-project's `health.md` §6): on `backoff`, waited out on `time`,
/// each failure logged, counted on `metrics` and told to `report`, the
/// host's callback, which is told each serve's reports too.
pub(crate) struct Rejoin<'r> {
    pub(crate) backoff: Backoff,
    pub(crate) time: &'r dyn Time,
    pub(crate) metrics: &'r dyn Metrics,
    pub(crate) report: &'r (dyn Fn(&Report<'_>) + Send + Sync),
}

impl Rejoin<'_> {
    /// `failure`, the serve of `subscriptions`', reported: told to the
    /// host's callback, logged, and counted once for each subscription it
    /// served.
    fn failed(&self, subscriptions: &[String], failure: &KernelError) {
        (self.report)(&Report::ServeFailed {
            subscriptions,
            failure,
        });
        let reason = failure.code().to_string();
        angzarr_embedded::log::serve_failed(&subscriptions.join(","), failure);
        for subscription in subscriptions {
            self.metrics.serve_failed(subscription, &reason);
        }
    }

    /// Waited out the backoff after rejoin `attempt` (0: the first): whether
    /// to rejoin, `false` once `stop` has fired.
    async fn after(&self, attempt: u32, stop: &Stop) -> bool {
        if stop.is_fired() {
            return false;
        }
        let mut waited = self.time.backoff(&self.backoff, attempt);
        let mut fired = std::pin::pin!(stop.fired());
        std::future::poll_fn(|cx| {
            if fired.as_mut().poll(cx).is_ready() {
                return Poll::Ready(false);
            }
            waited.as_mut().poll(cx).map(|()| true)
        })
        .await
    }
}

/// `store` as the bus is served on it: observed, so the bus's own writes
/// and reads set and clear the runtime's conditions as a call's do, and
/// each write made with `watch`, its store's wedge watch (decision 14.164;
/// angzarr-project's `health.md` §3 to §5; [`Observed`]). A write the
/// medium refuses fails its delivery, which the bus holds and retries in
/// place.
fn observed<S>(
    store: Arc<S>,
    conditions: &RuntimeConditions,
    watch: Arc<WriteWatch>,
) -> Observed<Arc<S>> {
    Observed::new(store, conditions.clone()).watched(watch)
}

/// `store`'s identity, what a self-positioned projector is asked under
/// (decision 14.172): none only for a store that keeps none. A read that
/// fails is the store's failure, never no identity: a projector asked
/// under none could not tell this history from another's.
pub(crate) async fn identity<S: Store>(
    store: &S,
) -> Result<Option<angzarr_proto::uuid::Uuid>, StoreError> {
    store.identity().await
}

/// A bus's start `told` it is refused for `refusal` (a receiver the bus
/// refuses, or the store's failure to say its identity), and its serve
/// ended, having served nothing.
fn refused(told: oneshot::Sender<Subscribed>, refusal: HostError) -> Ended {
    drop(told.send(Err(refusal)));
    Ok(())
}

/// A receiver the bus refused: a registration's refusal.
fn register_refused(misconfigured: &Misconfigured) -> HostError {
    HostError::Register {
        cause: coded_diagnostic::Report::of(misconfigured),
    }
}

/// The store's failure to say its identity at the bus's start: a store
/// failure.
fn store_refused(cause: &StoreError) -> HostError {
    HostError::Store {
        cause: coded_diagnostic::Report::of(cause),
    }
}

/// The serve of a bus over `transport`, on `store`, each subscription the
/// store keeps the positions of caught up at its serve's start on what
/// changed since its restart cursor, kept in the store.
pub(crate) fn over<S, P>(store: Arc<S>, transport: P) -> Launch
where
    S: Store + Outbox + Processed + ReadStore + Changes + FeedCursors + Send + Sync + 'static,
    P: PullTransport + Send + Sync + 'static,
    P::Error: Diagnostic,
{
    Box::new(move |hosting: Hosting, watch, stop, told| {
        Box::pin(async move {
            let store = observed(store, &hosting.conditions, watch);
            let identified = match identity(&store).await {
                Ok(identified) => identified,
                Err(cause) => return refused(told, store_refused(&cause)),
            };
            let host = BusHost::new(
                &store,
                &hosting.kernel,
                hosting.kernel.time(),
                Duration::MAX,
                Following::FullScan,
            )
            .restarting(&store, &store)
            .identified(identified)
            .paused_by(hosting.conditions.clone());
            let paused = Paused {
                transport: Reported(transport),
                conditions: hosting.conditions.clone(),
            };
            let mut bus = Bus::over(Pumped::new(paused), host);
            let names = match bus.registered() {
                Ok(names) => names,
                Err(misconfigured) => return refused(told, register_refused(&misconfigured)),
            };
            let standing = bus.standing();
            let rejoin = hosting.rejoin();
            serve(bus, names, (standing, rejoin), stop, told).await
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
        + FeedCursors
        + Send
        + Sync
        + 'static,
{
    Box::new(move |hosting: Hosting, watch, stop, told| {
        Box::pin(async move {
            let store = observed(store, &hosting.conditions, watch);
            let identified = match identity(&store).await {
                Ok(identified) => identified,
                Err(cause) => return refused(told, store_refused(&cause)),
            };
            let host = BusHost::new(
                &store,
                &hosting.kernel,
                hosting.kernel.time(),
                every,
                Following::Changes(&store),
            )
            .restarting(&store, &store)
            .identified(identified)
            .paused_by(hosting.conditions.clone());
            let own = StoreTransport::new(
                &store,
                hosting.kernel.time(),
                every,
                Following::Changes(&store),
            )
            .pushed_by(&store);
            let paused = Paused {
                transport: own,
                conditions: hosting.conditions.clone(),
            };
            let mut bus = Bus::over(Pumped::new(paused), host);
            let names = match bus.registered() {
                Ok(names) => names,
                Err(misconfigured) => return refused(told, register_refused(&misconfigured)),
            };
            let standing = bus.standing();
            let rejoin = hosting.rejoin();
            serve(bus, names, (standing, rejoin), stop, told).await
        })
    })
}

/// The App's bus, as its builder holds it until start.
pub(crate) struct Planned {
    pub(crate) launch: Launch,
}

/// A bus being served: its stop, its serve's end, and where each of its
/// subscriptions stands. Dropped, it tells the serve to stop.
pub(crate) struct Hosted {
    stop: StopHandle,
    task: Option<Joined<Ended>>,
    pub(crate) standing: Standing,
}

/// What [`start`] came to: the bus served, or its subscription refused.
pub(crate) enum Started {
    Serving(Hosted),
    Refused(HostError),
}

/// What a serve the host's executor dropped before its end leaves: [`Spawn`]
/// runs every task to its end, so only a host breaking that does it.
const DROPPED: &str = "the host's spawner dropped the bus's serve before its end";

/// `planned` launched on a task handed to `spawn`, the host's spawner,
/// on `hosting`: once every subscription is subscribed (or one
/// refused), what it came to.
pub(crate) async fn start(
    planned: Planned,
    hosting: Hosting,
    watch: Arc<WriteWatch>,
    spawn: &dyn Spawn,
) -> Started {
    let (stop_handle, stop) = angzarr_bus::stop();
    let (told, said) = oneshot::channel();
    let serving = (planned.launch)(hosting, watch, stop, told);
    let task = spawned(spawn, serving);
    match said.await {
        Ok(Ok(standing)) => Started::Serving(Hosted {
            stop: stop_handle,
            task: Some(task),
            standing,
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
    /// Stopped: told to drain, and its serve awaited: drained, or why it
    /// stopped. A panic in it is the caller's.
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
pub(crate) mod tests;
