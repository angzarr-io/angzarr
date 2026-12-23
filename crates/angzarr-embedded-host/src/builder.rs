//! [`AppBuilder`]: an application being built from its parts, and its start.

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::Exposure;
use angzarr_embedded::angzarr_bus::{Publish, PullTransport};
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::{
    Backoff, DeadLetterLog, EventHandlers, HandlerFailures, Misconfigured, OnHandlerFailure,
    OnRetryable, Publishes, Settings, SnapshotPolicy, Spawn, StateCache, Time, WriteWatches,
};
use angzarr_proto::v1::RuntimeCondition;
use coded_diagnostic::Report;

use crate::app::App;
use crate::error::HostError;
use crate::host::Host;
use crate::open::Opening;
use crate::stores::Stores;

/// An [`App`] being built from its parts: its registry, its [`Stores`],
/// and the kernel's settings, each the kernel's default until set, as
/// [`Kernel`](angzarr_embedded::Kernel)'s are, but its time: [`TokioTime`](crate::TokioTime), the host runtime's.
/// [`AppBuilder::start`] starts it.
pub struct AppBuilder<R: Stores> {
    pub(crate) host: Host,
    /// What its kernels run on, its registry among it.
    pub(crate) settings: Settings,
    pub(crate) stores: R,
    /// Whether business code may block its thread
    /// ([`AppBuilder::business_may_block`]).
    pub(crate) may_block: bool,
    /// The backoff a bus serve that ended on a failure rejoins on
    /// ([`AppBuilder::rejoin_on`]).
    pub(crate) rejoin: Backoff,
    /// The host's report callback ([`AppBuilder::on_serve_report`]).
    pub(crate) serve_report: crate::bus::OnReport,
    pub(crate) exposure: Exposure,
    /// Its bus, if it hosts one ([`AppBuilder::bus_over`],
    /// [`AppBuilder::bus_from_store`]), with the key of the store it
    /// serves: whose runtime memory its kernel shares (decision 14.165).
    pub(crate) bus: Option<(R::Key, crate::bus::Planned)>,
    /// The host's spawner ([`AppBuilder::spawn_on`]): none until given, and
    /// an application given none is refused at start.
    pub(crate) spawn: Option<Arc<dyn Spawn>>,
    /// The runtime's own conditions (decision 14.164): STARTING until the
    /// start has resumed and served ([`AppBuilder::runtime_conditions`]).
    pub(crate) conditions: RuntimeConditions,
    /// The wedge bound's multiple of the store's lock wait
    /// ([`AppBuilder::wedged_write_factor`]).
    pub(crate) wedged_write_factor: u32,
    /// The keys whose stores the start opens and resumes
    /// ([`AppBuilder::resume_at_start`]): `None`, those its [`Stores`]
    /// names ([`Stores::at_start`]).
    pub(crate) at_start: Option<Vec<R::Key>>,
}

impl<R: Stores> AppBuilder<R> {
    /// The remote components' host: none until given ([`Host::none`]).
    pub fn host(mut self, host: Host) -> AppBuilder<R> {
        self.host = host;
        self
    }

    /// Where each dead letter's line goes, beside the store, which keeps
    /// the letters when it can: nowhere until given.
    pub fn dead_letter_log(mut self, log: Arc<dyn DeadLetterLog>) -> AppBuilder<R> {
        self.settings = self.settings.log_with(log);
        self
    }

    /// The host's time ([`Time`]): what the kernel waits out a backoff
    /// and times a SIMPLE call on ([`Settings::time_with`]), what its bus
    /// waits on and stamps a served step with, and what its wedge watch
    /// ticks on. Until given, [`TokioTime`](crate::TokioTime), on the timer of the host's
    /// tokio runtime, with no thread of its own. Its draw is the host's
    /// randomness for every backoff of the App's: the kernel's retries,
    /// its bus's held deliveries, its rejoin and its test writes
    /// ([`TokioTime::drawing`](crate::TokioTime::drawing) gives the host's own).
    pub fn time_with(mut self, time: Arc<dyn Time>) -> AppBuilder<R> {
        self.settings = self.settings.time_with(time);
        self
    }

    /// The backoff its bus's serve rejoins on when it ends on a failure
    /// (decision 14.164; angzarr-project's `health.md` §6): each wait the
    /// curve's delay for the attempt ([`Backoff::delay`]), its jitter drawn
    /// from [`AppBuilder::time_with`]'s time and waited out on it, and back
    /// to the first once a rejoined serve receives a message. A serve
    /// rejoins until stopped. And the backoff a store whose medium refused a
    /// write is tested on until it takes them again (decision 14.200;
    /// `health.md` §4), back to the first once work lands. Until given,
    /// gRPC's connection backoff (`crate::bus::REJOIN`).
    pub fn rejoin_on(mut self, backoff: Backoff) -> AppBuilder<R> {
        self.rejoin = backoff;
        self
    }

    /// The wedge bound, as a multiple of a store's lock wait (decision
    /// 14.164; angzarr-project's `health.md` §4), each store's own: a write
    /// of this application holding a store's write lock for `factor` of its
    /// lock waits sets WRITER_WEDGED, naming the store, taking liveness
    /// down, and its writes answering
    /// contention for as long, none of them holding the lock, set
    /// STORE_LOCKED, draining it ([`crate::wedged`]). 3 until
    /// given; a host's config refuses one below 2 when it is loaded
    /// (`store.wedged_write_factor`), and one given here is taken as at
    /// least 2.
    pub fn wedged_write_factor(mut self, factor: u32) -> AppBuilder<R> {
        self.wedged_write_factor = factor.max(angzarr_embedded::LEAST_WEDGED_WRITE_FACTOR);
        self
    }

    /// The host's report callback: told each event a handler failed, what a
    /// stop left ([`crate::bus::Report::Unfinished`]), what its bus's serve
    /// reports of each item, and each failure a serve ends on before it rejoins
    /// (decision 14.164; angzarr-project's `health.md` §6), so none is
    /// discarded ([`crate::bus::Report`]). Called on the handler's or the serve's task, as
    /// each happens: it must not block. Until given, told nothing. Whether
    /// given or not, each failure a serve ends on is logged
    /// (`angzarr_embedded::log::serve_failed`) and counted
    /// (`angzarr.serve_failed`), and each item failed and each subscription
    /// not started is logged (`angzarr_embedded::log::BUS`; not counted).
    pub fn on_serve_report(
        mut self,
        report: impl Fn(&crate::bus::Report<'_>) + Send + Sync + 'static,
    ) -> AppBuilder<R> {
        self.serve_report = crate::bus::logged(Arc::new(report));
        self
    }

    /// What the kernel measures through ([`Settings::metrics`]): the global
    /// OpenTelemetry meter provider's until given.
    pub fn metrics(mut self, metrics: Arc<dyn Metrics>) -> AppBuilder<R> {
        self.settings = self.settings.metrics(metrics);
        self
    }

    /// Where each step's committed events are published, right after its
    /// write lands ([`Settings::publish_to`]: a publish that fails retried
    /// as the kernel retries, then reported): a bus's transport, say.
    /// Nowhere until given.
    pub fn publish_to(mut self, publish: Arc<dyn Publishes + Send + Sync>) -> AppBuilder<R> {
        self.settings = self.settings.publish_to(publish);
        self
    }

    /// How long a SIMPLE call waits for the projectors it names
    /// ([`Settings::sync_within`]; `None`, as long as they take): the
    /// kernel's default until given.
    pub fn sync_within(mut self, deadline: Option<Duration>) -> AppBuilder<R> {
        self.settings = self.settings.sync_within(deadline);
        self
    }

    /// The longest window a stale command is judged against
    /// ([`Settings::window_cap`]): the kernel's default until given.
    pub fn window_cap(mut self, cap: u64) -> AppBuilder<R> {
        self.settings = self.settings.window_cap(cap);
        self
    }

    /// Whether the application's business code (an aggregate's decide, a
    /// policy) may block its thread: true until told otherwise. While it
    /// may, each poll of a call on a multi-threaded runtime hands the
    /// worker's other tasks on first (`tokio::task::block_in_place`), so a
    /// block stalls no other stream's command; an application whose
    /// business code never blocks says `false`, and its calls are polled
    /// as any future is, with no thread handed work.
    pub fn business_may_block(mut self, may_block: bool) -> AppBuilder<R> {
        self.may_block = may_block;
        self
    }

    /// What an event handler's own failure does once dead-lettered, for
    /// every handler not given its own setting
    /// ([`Settings::on_handler_failure`]; decision 14.163).
    pub fn on_handler_failure(mut self, mode: OnHandlerFailure) -> AppBuilder<R> {
        self.settings = self.settings.on_handler_failure(mode);
        self
    }

    /// How many streams one event handler may park before a failure halts
    /// it, for every handler not given its own setting
    /// ([`Settings::park_bound`]).
    pub fn park_bound(mut self, bound: NonZeroU32) -> AppBuilder<R> {
        self.settings = self.settings.park_bound(bound);
        self
    }

    /// Each handler `failures` names follows its own failure setting
    /// there, in place of the application's ([`Settings::handler_failures`];
    /// decision 14.163). None by default.
    pub fn handler_failures(mut self, failures: HandlerFailures) -> AppBuilder<R> {
        self.settings = self.settings.handler_failures(failures);
        self
    }

    /// How a step's retryable failure is retried ([`Settings::on_retryable`]).
    pub fn on_retryable(mut self, retry: OnRetryable) -> AppBuilder<R> {
        self.settings = self.settings.on_retryable(retry);
        self
    }

    /// Keeps the latest state of each aggregate and process manager stream
    /// its kernels step in memory, in snapshot form, within `budget` bytes
    /// across every store, least recently used first out (decision 14.166;
    /// [`StateCache`]): filled on demand, never warmed at a start. None
    /// until given.
    pub fn state_cache(mut self, budget: usize) -> AppBuilder<R> {
        self.settings = self.settings.state_cache(StateCache::new(budget));
        self
    }

    /// Which of the snapshots each aggregate's state offers are stored, per
    /// aggregate ([`Settings::snapshot_policy`]): one at every write until given.
    pub fn snapshot_policy(mut self, snapshots: SnapshotPolicy) -> AppBuilder<R> {
        self.settings = self.settings.snapshot_policy(snapshots);
        self
    }

    /// Who may reach each aggregate from outside, by `component` name, for
    /// every edge in front of the application to ask ([`App::exposure`]):
    /// nobody, until given.
    pub fn exposed(mut self, exposure: Exposure) -> AppBuilder<R> {
        self.exposure = exposure;
        self
    }

    /// The keys whose stores [`AppBuilder::start`] opens and resumes, in
    /// their order: by default those its [`Stores`] names
    /// ([`Stores::at_start`]: an `Arc` of one store, its `()`). None
    /// (`[]`) for a host that resumes nothing at start, a one-shot command
    /// line, say: its start then opens and reads no store, and what a crash
    /// left owed waits for [`App::resume_in`] or a later start.
    pub fn resume_at_start(mut self, keys: impl IntoIterator<Item = R::Key>) -> AppBuilder<R> {
        self.at_start = Some(keys.into_iter().collect());
        self
    }

    /// The application, started. Refused ([`HostError::Register`], its
    /// cause [`Misconfigured::NoSpawner`]) when it was given no spawner ([`AppBuilder::spawn_on`]), before
    /// anything of it runs: its host's children stopped and its stores
    /// closed again first ([`App::shutdown`]). Then each store it resumes
    /// at start ([`AppBuilder::resume_at_start`], by default those
    /// [`Stores::at_start`] names) is opened: one that refuses its open
    /// (migrations pending, a backup it cannot create, damage, a file it
    /// may not open: any [`StoreError`](angzarr_embedded::StoreError)) fails the start with
    /// [`HostError::Store`], carrying the refusal, never
    /// retried, the host's children stopped and its stores closed again
    /// first (decision 14.164, C-1194). Then the outbox entries a crash
    /// left unsent in each of those stores are sent
    /// ([`Kernel::resume`](angzarr_embedded::Kernel::resume)) sampled from the host's time
    /// ([`App::sample`]), listing no stream and
    /// reading no history (decision 14.166). A send that fails does not stop the start: the
    /// entry stays owed, and the failure is the application's to read
    /// ([`App::resumed`]).
    ///
    /// Its event handlers run on tasks of their own beside each store from
    /// its opening, fed by its commits, each stream in order; no call waits
    /// for one but those that name it ([`App::handle_sync`],
    /// [`App::caught_up`]). They go on by themselves with the streams they
    /// were left waiting on. Any other event not handled (committed by a
    /// process that crashed before it was) is handled when its stream's next
    /// event arrives, or at a catch-up an operator triggers
    /// ([`App::catch_up`]).
    ///
    /// Given a transport instead ([`AppBuilder::bus_over`],
    /// [`AppBuilder::bus_from_store`]), a bus over it feeds them: it is
    /// built, the registry's receivers subscribed and its serve handed to the
    /// host's spawner ([`crate::bus`]). A receiver that cannot be fed (one
    /// with no aggregate to handle, or of another application's) fails
    /// the start with the bus's [`Misconfigured`] ([`HostError::Register`]): no
    /// application runs with half its components, the host's children
    /// stopped and its stores closed again first ([`App::shutdown`]).
    ///
    /// Then, on a bus over a transport, each handler its park marks hold within its park bound (not
    /// halted: a halt is read from the marks, decision 14.176) is caught up
    /// on every stream it is behind on, as the release that lifts a halt
    /// catches it up, for a crash between the two ([`App::lifted`];
    /// C-1207). A handler no letter holds is read nothing. A store lost for good meanwhile
    /// (decision 14.164; `health.md` §5) ends the bus's serve, which is
    /// never rejoined, so a lift through it is answered
    /// [`CatchUpError::StoreLost`](angzarr_embedded::CatchUpError::StoreLost) at once, never waited on: the start
    /// returns, the answer in [`App::lifted`], and STORE_LOST, set as the
    /// store's call failed, takes its liveness down for the restart that
    /// mends it.
    ///
    /// Its runtime conditions ([`AppBuilder::runtime_conditions`]) hold
    /// STARTING until all of that is done, and are cleared of it only
    /// then: an application refused at start never reports ready.
    pub async fn start(self) -> Result<App<R>, HostError> {
        let at_start = match self.at_start {
            Some(keys) => keys,
            None => self.stores.at_start(),
        };
        let Some(spawn) = self.spawn else {
            self.conditions.set(RuntimeCondition::Stopping, None);
            self.host.shutdown().await;
            let _closed = self.stores.close_opened().await;
            return Err(HostError::Register {
                cause: Report::of(&Misconfigured::NoSpawner),
            });
        };
        let mut app = App {
            host: self.host,
            bus: None,
            may_block: self.may_block,
            serve_report: Arc::clone(&self.serve_report),
            opening: Opening {
                settings: Arc::new(self.settings),
                watches: WriteWatches::new(self.conditions.clone()),
                conditions: self.conditions,
                wedged_write_factor: self.wedged_write_factor,
                backoff: self.rejoin,
                spawn,
                report: self.serve_report,
                in_process: self.bus.is_none(),
                may_block: self.may_block,
            },
            stores: self.stores,
            exposure: self.exposure,
            resumed: Vec::new(),
            lifted: Vec::new(),
            opened: Mutex::new(Vec::new()),
        };
        if let Err(refused) = EventHandlers::admitted(app.registry()) {
            app.shutdown(Duration::ZERO).await;
            return Err(HostError::Register {
                cause: Report::of(&refused),
            });
        }
        if let Err(cause) = app.opened_at_start(&at_start).await {
            app.shutdown(Duration::ZERO).await;
            return Err(HostError::Store {
                cause: Report::of(&cause),
            });
        }
        let sampled = app.sample();
        let mut failed = Vec::new();
        for key in &at_start {
            if let Err(failure) = app.resume_in(key, &sampled).await {
                failed.push((key.clone(), failure));
            }
        }
        app.resumed = failed;
        if let Some((key, planned)) = self.bus {
            let open = match app.open_in(&key).await {
                Ok(open) => open,
                Err(cause) => {
                    app.shutdown(Duration::ZERO).await;
                    return Err(HostError::Store {
                        cause: Report::of(&cause),
                    });
                }
            };
            let hosting = crate::bus::Hosting {
                kernel: open.kernel.clone(),
                conditions: app.runtime_conditions(),
                rejoin: self.rejoin,
                report: Arc::clone(&app.serve_report),
            };
            let (watch, spawn) = (Arc::clone(&open.watch), &*app.opening.spawn);
            match crate::bus::start(planned, hosting, watch, spawn).await {
                crate::bus::Started::Serving(hosted) => {
                    open.standing.get_or_init(|| hosted.standing.clone());
                    app.bus = Some(hosted);
                }
                crate::bus::Started::Refused(refused) => {
                    drop(open);
                    app.shutdown(Duration::ZERO).await;
                    return Err(refused);
                }
            }
        }
        if app.bus.is_some() {
            app.lift_at_start(&at_start, &sampled).await;
        }
        app.opening.conditions.clear(RuntimeCondition::Starting);
        Ok(app)
    }
}

/// The application's own bus served, over its one store: the host hands
/// the transport, and the App builds the bus and serves
/// it from [`AppBuilder::start`] to [`App::shutdown`] ([`crate::bus`]).
impl<S> AppBuilder<Arc<S>>
where
    S: angzarr_embedded::Store
        + angzarr_embedded::CommitNotify
        + angzarr_embedded::Outbox
        + angzarr_embedded::Processed
        + angzarr_embedded::ListStreams
        + angzarr_embedded::ReadStore
        + angzarr_embedded::angzarr_ports::Changes
        + angzarr_embedded::angzarr_ports::FeedCursors
        + Send
        + Sync
        + 'static,
{
    /// Delivered by `transport`, which also publishes: each step's
    /// committed events are published to it right after its write lands
    /// ([`AppBuilder::publish_to`]), and each subscription's feed pulled
    /// from it (angzarr-bus-nats' `NatsTransport`, over the host's NATS
    /// client). Each subscription the store keeps the positions of is
    /// caught up at its serve's start on what changed since its restart
    /// cursor, kept in the store (`angzarr_ports::FeedCursors`; the owner's
    /// amendment of decision 14.166): an event committed and not published
    /// before a crash is handed at the next start, though its stream gets
    /// no other event. A subscription's first serve saves the feed's
    /// position and catches nothing up: what was committed before it is
    /// read from the store when a later event of its stream arrives (the
    /// stream filled from the handler's position first), or at a catch-up
    /// an operator triggers ([`App::catch_up`]).
    /// Its failures reach the bus as the store's `Unavailable`
    /// ([`crate::bus`]).
    ///
    /// Every receiver of the registry runs on the bus, where given none it
    /// runs beside the store, fed by its commits: one call is the switch.
    /// NATS JetStream delivery, the client the host's own:
    ///
    /// ```ignore
    /// let nats = NatsTransport::new(client, Settings::default()); // angzarr-bus-nats
    /// nats.ensure_stream().await?;
    /// let app = App::builder(Arc::new(store), registry)
    ///     .spawn_on(Arc::new(TokioSpawn::current())) // the host's executor
    ///     .bus_over(nats)
    ///     .start()
    ///     .await?; // the bus served on a task the host's spawner runs, or refused; app.readiness(name) each component's readiness
    /// app.shutdown(within).await; // the bus drained first
    /// ```
    pub fn bus_over<P>(mut self, transport: P) -> AppBuilder<Arc<S>>
    where
        P: PullTransport + Publish + Clone + Send + Sync + 'static,
        <P as PullTransport>::Error: coded_diagnostic::Diagnostic,
        <P as Publish>::Error: angzarr_embedded::PublishFailure,
    {
        self.settings = self.settings.publish_to(Arc::new(transport.clone()));
        let planned = crate::bus::Planned {
            launch: crate::bus::over(Arc::clone(&self.stores), transport),
        };
        self.bus = Some(((), planned));
        self
    }

    /// Delivered by the store itself (`angzarr_bus::StoreTransport`): told
    /// by the store's change feed which streams each commit touched
    /// (`angzarr_bus::Following::Changes`, so a commit costs the bus the
    /// streams it touched, not every stream in scope), woken by its
    /// commits, and polled every `every` for what another process commits.
    /// Each subscription the store keeps the positions of is caught up at
    /// its serve's start on what changed since its restart cursor, kept in
    /// the store (`angzarr_ports::FeedCursors`): an event committed and
    /// never handed before a crash is handed at the next start.
    pub fn bus_from_store(mut self, every: Duration) -> AppBuilder<Arc<S>>
    where
        S: angzarr_embedded::Watch
            + angzarr_embedded::angzarr_ports::CommitNotify
            + angzarr_embedded::angzarr_ports::Changes
            + angzarr_embedded::angzarr_ports::FeedCursors,
    {
        let planned = crate::bus::Planned {
            launch: crate::bus::from_store(Arc::clone(&self.stores), every),
        };
        self.bus = Some(((), planned));
        self
    }
}

impl<R: Stores> AppBuilder<R> {
    /// The host's spawner, which runs every task the application hands off
    /// (its bus's serve): required, as angzarr starts no runtime, thread or
    /// task of its own, and [`AppBuilder::start`] refuses an application
    /// given none ([`Misconfigured::NoSpawner`]). Its tasks use tokio's
    /// timer and sockets, so it runs them within a tokio runtime, as
    /// [`crate::TokioSpawn`] does.
    pub fn spawn_on(mut self, spawn: Arc<dyn Spawn>) -> AppBuilder<R> {
        self.spawn = Some(spawn);
        self
    }

    /// The runtime's own conditions (decision 14.164), shared: what the
    /// host hands its server's health before it binds
    /// (angzarr-coordinator-grpc's `Server::runtime`), so the runtime's
    /// names are registered, readiness NOT_SERVING (STARTING) and liveness
    /// SERVING, while [`AppBuilder::start`] resumes and serves. The started
    /// [`App`] sets and clears the same conditions
    /// ([`App::runtime_conditions`]).
    pub fn runtime_conditions(&self) -> RuntimeConditions {
        self.conditions.clone()
    }
}
