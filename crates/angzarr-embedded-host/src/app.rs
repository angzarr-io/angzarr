//! The application: an [`App`] built from its parts ([`App::builder`]: a
//! registry, where its streams are kept ([`Stores`]), and the kernel's
//! settings and ports), from its config with the host's own store
//! ([`App::from_config`]), or [`run`](crate::run()) from its config, what the CLI's
//! generated `main.rs` calls.
//!
//! ```ignore
//! #[tokio::main]
//! async fn main() -> Result<(), angzarr_embedded_host::HostError> {
//!     // The host's choice of socket directory: the runtime directory, else /tmp.
//!     let xdg = std::env::var_os("XDG_RUNTIME_DIR").map(std::path::PathBuf::from);
//!     let sockets = angzarr_embedded_host::runtime_socket_dir(xdg).unwrap_or_else(|| "/tmp".into());
//!     // The host's filesystem: every file angzarr touches is on it.
//!     let cwd = std::env::current_dir().expect("a working directory");
//!     let fs = std::sync::Arc::new(file_system::Os::new(os::host(), &cwd).expect("absolute"));
//!     // The host's executor: every task angzarr starts is handed to it.
//!     let spawn = std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current());
//!     let app = angzarr_embedded_host::run("angzarr.yaml", sockets, fs, spawn, register).await?;
//!     // app.handle(book, &sampled).await from any task, concurrently;
//!     // app.events(&cover).await, app.kernel(), ...
//!     app.shutdown().await; // the App, then the store run opened; or drop it
//!     Ok(())
//! }
//!
//! // A host that owns its executor, store, bus and output: the config's
//! // checks and settings, everything else its own.
//! let host = Host::launcher(config.clone(), sockets, fs) // its socket directory, its filesystem
//!     .spawn_on(spawn.clone())                  // its executor
//!     .output(Arc::new(MyLog))                  // its children's output
//!     .start()
//!     .await?;
//! let store = Arc::new(SqliteStore::over(connections)); // the host's, and its to close
//! let app = App::from_config(&config, &languages, host, register)
//!     .await?                                   // listed, exposable
//!     .stores(Arc::clone(&store))
//!     .spawn_on(spawn)                          // required: its executor
//!     .publish_to(bus)
//!     .metrics(meter)
//!     .time_with(timer)
//!     .start()
//!     .await?;                                  // the store resumed; a bus refused fails it
//! app.handle(book, &sampled).await;
//! let stopped = app.shutdown().await;           // bus, children: never the host's store
//! store.close().await?;                         // the host closes what it opened
//! ```
//!
//! The [`App`] is `Send + Sync` and its methods are async, on the caller's
//! runtime: commands run concurrently, and nothing orders streams against
//! each other (ordering is per stream only). Two commands to one stream
//! race optimistically: both decide, the store takes one write, and the
//! loser is decided again on the new head, unless it set an expected
//! sequence, which makes the loss its business failure. [`run`](crate::run())'s store is
//! the SQLite store its config names, whose writes take turns on its one
//! writer and whose reads do not wait on them.
//!
//! Dead letters are durable (owner ruling Q5, 2026-10-31): a store that
//! keeps them (an angzarr-ports `DeadLetterStore`, as SQLite's is) holds
//! every letter a step with no caller left wrote, in that step's write;
//! every call answers the letters it wrote; and a log the application
//! supplies ([`AppBuilder::dead_letter_log`]) also gets each as its line.
//! The host writes to no terminal: what it would say goes back to its
//! caller ([`App::resumed`]), and its children's output goes
//! where the application routes it ([`crate::ChildOutput`]).
//!
//! The App has no runtime and no thread of its own, and is given the host's
//! spawner, which it cannot start without ([`AppBuilder::spawn_on`]): its
//! bus, when it hosts one ([`AppBuilder::bus_over`],
//! [`AppBuilder::bus_from_store`]), is served on a task handed to it, and
//! its host's children are supervised on tasks handed to the spawner that
//! host was started with ([`crate::Launcher::spawn_on`]); its calls are
//! awaited on the caller's runtime, which is tokio's, with its timer.
//! [`App::shutdown`] drains the bus, stops the children, then closes the
//! stores its [`Stores`] opened itself, each awaited, and never a store the
//! host handed it: the host closes that after the shutdown. Dropping the
//! App tells the bus and the children to stop and drops its handles of
//! the stores.

use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_coordinator::angzarr_coordinator_base::UpcastPages;
use angzarr_coordinator::Exposure;
use angzarr_embedded::angzarr_bus::Standing;
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::v1::{CommandBook, Cover, EventPage, ReferenceBook};
use angzarr_embedded::{Answer, HandledSync, Misconfigured};
use angzarr_embedded::{
    Backoff, DeadLetterLog, EventStore, Failure, FailureSetting, Handled, HandlerFailures, Kernel,
    KernelError, OnRetryable, Publishes, Recorded, Registry, RuntimeMemory, Sampled,
    SnapshotPolicy, Spawn, StateCache, StoreError, StreamRef, Time, WriteWatches,
};
use angzarr_embedded::{CatchUpError, Lifted};
use angzarr_proto::v1::{RuntimeCondition, RuntimeReadiness};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{BehindStream, StreamCatchUp};
use angzarr_store_sqlite::SqliteStore;

pub use crate::builder::AppBuilder;
use crate::host::{ChildExit, Host};
use crate::open::{Held, Watched};
use crate::stores::Stores;
use crate::time::TokioTime;

/// `work` awaited, each poll of it, when business code `may_block`, on a
/// multi-threaded runtime's worker made with the worker's other tasks
/// handed on (`tokio::task::block_in_place`). The kernel runs business
/// code (an aggregate's decide, a policy) synchronously as it is polled,
/// and business code may block; a task the worker held next (in its slot
/// that no other worker takes) would wait out the block, so commands for
/// other streams, which share nothing, would not run at once. On a
/// current-thread runtime, which has no other worker to hand on to, or
/// when business code never blocks, it is polled as is.
async fn off_worker<F: Future>(may_block: bool, work: F) -> F::Output {
    let threaded = may_block
        && tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(|cx| match threaded {
        true => tokio::task::block_in_place(|| work.as_mut().poll(cx)),
        false => work.as_mut().poll(cx),
    })
    .await
}

/// The kernel's ports and settings an [`App`] passes it, each the kernel's
/// own until set ([`AppBuilder`]), but its time: [`TokioTime`].
#[derive(Clone)]
pub(crate) struct Seams {
    pub(crate) log: Option<Arc<dyn DeadLetterLog>>,
    pub(crate) time: Arc<dyn Time>,
    pub(crate) metrics: Option<Arc<dyn Metrics>>,
    pub(crate) publish: Option<Arc<dyn Publishes + Send + Sync>>,
    pub(crate) sync_deadline: Option<Option<Duration>>,
    pub(crate) window_cap: Option<u64>,
    pub(crate) may_block: bool,
    /// The backoff a bus serve that ended on a failure rejoins on
    /// ([`AppBuilder::rejoin_on`]).
    pub(crate) rejoin: Backoff,
    /// The host's report callback ([`AppBuilder::on_serve_report`]).
    pub(crate) serve_report: crate::bus::OnReport,
}

impl Default for Seams {
    fn default() -> Seams {
        Seams {
            log: None,
            time: Arc::new(TokioTime::new()),
            metrics: None,
            publish: None,
            sync_deadline: None,
            window_cap: None,
            may_block: true,
            rejoin: crate::bus::REJOIN,
            serve_report: crate::bus::logged(crate::bus::unheard()),
        }
    }
}

/// A running application: its registry, its stores, its kernel's settings
/// and its remote components. `Send + Sync`: shared (an `Arc`) by every
/// task that sends it commands, and by the host's listener. `App` alone
/// is [`run`](crate::run())'s: one SQLite store, the host's.
pub struct App<R: Stores = Arc<SqliteStore>> {
    // Dropped in this order: the children stopped first, the bus told to
    // stop.
    pub(crate) host: Host,
    /// Its bus, while it serves one.
    pub(crate) bus: Option<crate::bus::Hosted>,
    /// Whether each call drives its bus: no bus served (decision 14.171,
    /// [`crate::driven`]).
    pub(crate) driven: bool,
    /// What its kernel is built of, shared with its bus's serve.
    pub(crate) core: Arc<Core>,
    pub(crate) stores: R,
    /// Who may reach each aggregate from outside.
    pub(crate) exposure: Exposure,
    /// The resumes at start that failed, by store.
    pub(crate) resumed: Vec<(R::Key, Failure<Infallible>)>,
    /// The handlers its start caught up, their halts lifted, by store.
    pub(crate) lifted: Vec<(R::Key, Lifted)>,
    /// What it holds in memory of each store's handlers' failures, by
    /// the store's key ([`App::kernel_in`]).
    pub(crate) memories: Mutex<Vec<(R::Key, Arc<RuntimeMemory>)>>,
    /// The runtime's own conditions ([`App::runtime_conditions`]).
    pub(crate) conditions: RuntimeConditions,
    /// Each store's wedge watch, by its key, from when the App first opens
    /// it ([`App::watched_store`]), ticking while its store has a write
    /// lock to wedge.
    pub(crate) watched: Mutex<Vec<Watched<R::Key>>>,
    /// The wedge bound's multiple of each store's lock wait.
    pub(crate) factor: u32,
    /// The host's spawner: what each store's watches and its resend run on
    /// (none only in an application refused at start).
    pub(crate) spawn: Option<Arc<dyn Spawn>>,
}

impl<R: Stores> App<R> {
    /// An application from its parts: `registry` and `stores`, the kernel's
    /// settings its defaults (its time [`TokioTime`]), no remote components, no
    /// dead-letter log (the store keeps the letters), until the builder is
    /// told otherwise; and no spawner, which it must be given
    /// ([`AppBuilder::spawn_on`]).
    pub fn builder(stores: R, registry: Registry) -> AppBuilder<R> {
        AppBuilder {
            host: Host::none(),
            registry,
            stores,
            seams: Seams::default(),
            failure: FailureSetting::default(),
            failures: HandlerFailures::new(),
            retry: OnRetryable::default(),
            snapshots: SnapshotPolicy::default(),
            cache: None,
            exposure: Exposure::default(),
            bus: None,
            spawn: None,
            conditions: RuntimeConditions::starting(),
            wedged_write_factor: angzarr_embedded::DEFAULT_WEDGED_WRITE_FACTOR,
            at_start: None,
        }
    }

    /// The kernel over this application's registry, for the store of
    /// `key`, with its settings, every port it was given ([`AppBuilder`])
    /// and the runtime's memory of that store's handlers' failures
    /// (decision 14.165).
    pub fn kernel_in(&self, key: &R::Key) -> Kernel<'_> {
        self.core.kernel(self.held_of(key))
    }

    /// The state cache its kernels keep the streams' latest states in, when
    /// the host gave it one ([`AppBuilder::state_cache`]): how much it
    /// holds, against its budget.
    pub fn state_cache(&self) -> Option<&StateCache> {
        self.core.cache.as_ref()
    }

    /// Where its bus's subscriptions stand, by name (served by a running
    /// serve, their held streams; see `angzarr_bus::Standing`): `None` when
    /// it serves no bus. A component's whole readiness, its letters
    /// counted, is [`App::readiness`]; neither changes health.
    pub fn standing(&self) -> Option<Standing> {
        self.bus.as_ref().map(|bus| bus.standing.clone())
    }
}

/// What an [`App`]'s kernel is built of: its registry, its ports and its
/// settings. Shared by the App and its bus's serve.
pub(crate) struct Core {
    pub(crate) registry: Registry,
    pub(crate) seams: Seams,
    pub(crate) failure: FailureSetting,
    pub(crate) failures: HandlerFailures,
    pub(crate) retry: OnRetryable,
    pub(crate) snapshots: SnapshotPolicy,
    /// The streams' latest states, when the host keeps them
    /// ([`AppBuilder::state_cache`]): one budget, each store its own view.
    pub(crate) cache: Option<StateCache>,
    /// The runtime's own conditions ([`App::runtime_conditions`]): what its
    /// bus's serve pauses on.
    pub(crate) conditions: RuntimeConditions,
    /// The runtime's watches of its stores' writes, one per store
    /// ([`App::watched_store`], [`crate::wedged`]).
    pub(crate) watches: Arc<WriteWatches>,
}

impl Core {
    /// The kernel over the registry, with its settings and every port,
    /// holding what it keeps of one store's handlers' failures and states
    /// as `held` says.
    pub(crate) fn kernel(&self, held: Held) -> Kernel<'_> {
        let seams = &self.seams;
        let mut kernel = Kernel::new(&self.registry)
            .on_handler_failure(self.failure.mode)
            .park_bound(self.failure.park_bound)
            .handler_failures(&self.failures)
            .remember_in(held.memory)
            .on_retryable(self.retry)
            .snapshot_policy(&self.snapshots)
            .time_with(&*seams.time);
        if let Some(log) = &seams.log {
            kernel = kernel.log_with(&**log);
        }
        if let Some(metrics) = &seams.metrics {
            kernel = kernel.metrics(&**metrics);
        }
        if let Some(publish) = &seams.publish {
            kernel = kernel.publish_to(&**publish);
        }
        if let Some(deadline) = seams.sync_deadline {
            kernel = kernel.sync_within(deadline);
        }
        if let Some(cap) = seams.window_cap {
            kernel = kernel.window_cap(cap);
        }
        if let Some(cache) = &self.cache {
            kernel = kernel.state_cache(cache.for_store(&held.store));
        }
        kernel
    }

    /// The host's report callback ([`AppBuilder::on_serve_report`]).
    pub(crate) fn report(&self) -> &(dyn Fn(&crate::bus::Report<'_>) + Send + Sync) {
        &*self.seams.serve_report
    }

    /// The runtime's own conditions, shared.
    pub(crate) fn conditions(&self) -> RuntimeConditions {
        self.conditions.clone()
    }

    /// The kernel's retry backoff (the config's `retry`): what the host's
    /// resend of owed outputs waits on ([`crate::owed`]).
    pub(crate) fn retry_backoff(&self) -> angzarr_embedded::Backoff {
        self.retry.backoff
    }

    /// The host's time, which the kernel's retries take.
    pub(crate) fn time(&self) -> &dyn Time {
        &*self.seams.time
    }

    /// How its bus's serve rejoins after a failure, measuring through
    /// `kernel`'s metrics.
    pub(crate) fn rejoin<'k>(&'k self, kernel: &Kernel<'k>) -> crate::bus::Rejoin<'k> {
        crate::bus::Rejoin {
            backoff: self.seams.rejoin,
            time: self.time(),
            metrics: kernel.measured_by(),
            report: self.report(),
        }
    }
}

impl<R: Stores> App<R> {
    /// A sample of the host's time ([`AppBuilder::time_with`]) for one
    /// input and its chain: its now, and a UUIDv7 of it from its draws
    /// ([`Sampled::at`]). What the App samples for itself (a resume at
    /// start), and what a caller samples a call with when it holds no
    /// sample of its own.
    pub fn sample(&self) -> Sampled {
        Sampled::at(self.core.time())
    }

    /// Every store of `keys` (those the start resumes), opened, in their
    /// order: the first refusal, whatever its class (decision 14.164;
    /// `health.md` §5: refused at open, the start fails). A refusal here is
    /// never retried, so it never sets UNWRITABLE: a file the store may not
    /// open is the operator's to fix, as migrations pending are.
    pub(crate) async fn opened_at_start(&self, keys: &[R::Key]) -> Result<(), StoreError> {
        for key in keys {
            self.opened(key).await?;
        }
        Ok(())
    }

    /// The start's drive of an App with no bus served
    /// ([`crate::driven`]): the restart read of each store it opens at
    /// start, its bus refusing a receiver failing the start. A failure of
    /// the drive itself is reported, as a call's is.
    pub(crate) async fn drive_at_start(&self, at_start: &[R::Key]) -> Result<(), Misconfigured> {
        for key in at_start {
            if let Some(angzarr_embedded::Undriven::Refused(refused)) =
                self.drive_from(key, None, None).await
            {
                return Err(refused);
            }
        }
        Ok(())
    }

    /// The change feed's cursor of the store of `key` a call's drive starts
    /// after, read before its commit, when no bus is served: `None` else,
    /// or when the store cannot say (the work then runs at its stream's
    /// next event).
    async fn drive_cursor(
        &self,
        key: &R::Key,
    ) -> Option<angzarr_embedded::angzarr_ports::ChangeCursor> {
        if !self.driven {
            return None;
        }
        let read = match self.observed_store(key).await {
            Ok(store) => angzarr_embedded::angzarr_ports::Changes::changes_cursor(&store).await,
            Err(failure) => Err(failure),
        };
        read.map_err(|failure| self.drive_failed(key, &KernelError::Store(failure)))
            .ok()
    }

    /// The bus of the store of `key` driven from `since` (the restart
    /// read, when `None`) until it is quiet, when no bus is served: why it
    /// did not run, if it did not. A failure is reported, never the
    /// caller's ([`crate::driven`]).
    async fn drive_from(
        &self,
        key: &R::Key,
        since: Option<&angzarr_embedded::angzarr_ports::ChangeCursor>,
        excused: Option<(&[String], &Cover)>,
    ) -> Option<angzarr_embedded::Undriven> {
        if !self.driven {
            return None;
        }
        let store = match self.observed_store(key).await {
            Ok(store) => store,
            Err(failure) => {
                self.drive_failed(key, &KernelError::Store(failure));
                return None;
            }
        };
        let driven = crate::driven::drive(&self.core, &store, self.held_of(key), since, excused);
        let undriven = driven.await.err()?;
        if let angzarr_embedded::Undriven::Failed(failure) = &undriven {
            self.drive_failed(key, failure);
        }
        Some(undriven)
    }

    /// A drive's own failure over the store of `key`, logged, counted
    /// (`angzarr.serve_failed`, through the kernel's metrics) and told to
    /// the host's report callback as a serve's is.
    fn drive_failed(&self, key: &R::Key, failure: &KernelError) {
        let subscriptions = [String::from("sync-inline")];
        angzarr_embedded::log::serve_failed(&subscriptions[0], failure);
        let kernel = self.core.kernel(self.held_of(key));
        let reason = coded_diagnostic::Diagnostic::code(failure).to_string();
        kernel
            .measured_by()
            .serve_failed(&subscriptions[0], &reason);
        (self.core.report())(&crate::bus::Report::ServeFailed {
            subscriptions: &subscriptions,
            failure,
        });
    }

    /// A call's drive after its kernel answered, from `cursor`, read
    /// before its commit ([`App::drive_cursor`]).
    async fn drive_after(
        &self,
        key: &R::Key,
        cursor: Option<angzarr_embedded::angzarr_ports::ChangeCursor>,
        excused: Option<(&[String], &Cover)>,
    ) {
        if let Some(cursor) = cursor {
            let _undriven = self.drive_from(key, Some(&cursor), excused).await;
        }
    }

    /// The runtime's own conditions (decision 14.164; `health.md` §3),
    /// shared, as [`AppBuilder::runtime_conditions`] handed them: STOPPING
    /// from [`App::shutdown`]; UNWRITABLE, STORE_UNREADABLE, STORE_LOST,
    /// STORE_DAMAGED and STORE_LOCKED as its calls' store outcomes say
    /// ([`Observed`]); WRITER_WEDGED by each store's wedge watch, naming the store. A
    /// component's conditions are never here ([`App::readiness`]).
    pub fn runtime_conditions(&self) -> RuntimeConditions {
        self.conditions.clone()
    }

    /// The runtime's own readiness now: [`App::runtime_conditions`]'
    /// conditions and their failures.
    pub fn runtime_readiness(&self) -> RuntimeReadiness {
        self.conditions.readiness()
    }

    /// Sends the outbox entries a crash left unsent in the store of `key`
    /// ([`Kernel::resume`]), at `sampled`: what the application runs for a
    /// store it opens after start. It lists no stream and reads no history
    /// (decision 14.166). What the sends recorded, and the dead letters
    /// they wrote.
    pub async fn resume_in(
        &self,
        key: &R::Key,
        sampled: &Sampled,
    ) -> Result<Recorded, Failure<Infallible>> {
        let store = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let kernel = self.kernel_in(key);
        off_worker(self.core.seams.may_block, kernel.resume(&store, sampled)).await
    }

    /// Each handler of each store of `keys` (those the start resumed:
    /// [`AppBuilder::resume_at_start`], by default [`Stores::at_start`]) that its
    /// letters hold within its park bound, caught up on every stream it
    /// is behind on ([`Kernel::lift_at_restart`]), kept for
    /// [`App::lifted`]: a release that lifted a halt and crashed before its
    /// catch-up left what was dropped under the halt unread. A handler no
    /// letter holds is read nothing; one its marks halt stays halted. Each
    /// lift is bounded: one through a bus whose
    /// serve ended on a store lost for good is answered at once.
    pub(crate) async fn lift_at_start(&mut self, keys: &[R::Key], sampled: &Sampled) {
        let mut lifted = Vec::new();
        for key in keys {
            for handler in self.lift_in(key, sampled).await {
                lifted.push((key.clone(), handler));
            }
        }
        self.lifted = lifted;
    }

    /// [`Kernel::lift_at_restart`] over the store of `key`, at `sampled`;
    /// a store that cannot be opened lifts nothing.
    async fn lift_in(&self, key: &R::Key, sampled: &Sampled) -> Vec<Lifted> {
        let Ok(store) = self.observed_store(key).await else {
            return Vec::new();
        };
        let kernel = self.kernel_in(key);
        off_worker(
            self.core.seams.may_block,
            kernel.lift_at_restart(&store, sampled),
        )
        .await
    }

    /// The handlers the start caught up, their halts lifted at the
    /// restart, by the key of their store ([`AppBuilder::start`]).
    pub fn lifted(&self) -> &[(R::Key, Lifted)] {
        &self.lifted
    }

    /// ListBehindStreams, in process (decision 14.167): each stream of
    /// event handler `component`'s sources (the registry's handler, or a
    /// subscription its bus serves) in the store of `key` (only
    /// `aggregate`'s, when named) whose head is past its position
    /// ([`Kernel::behind_streams`]). Only when asked: no start, serve or
    /// readiness runs it.
    pub async fn behind_streams(
        &self,
        key: &R::Key,
        component: &str,
        aggregate: Option<&str>,
    ) -> Result<Vec<BehindStream>, CatchUpError> {
        let store = self.observed_store(key).await;
        let store = store.map_err(|cause| CatchUpError::StoreUnavailable { cause })?;
        let kernel = self.kernel_in(key);
        let behind = kernel.behind_streams(&store, component, aggregate);
        off_worker(self.core.seams.may_block, behind).await
    }

    /// CatchUp, in process (decision 14.167): event handler `component`
    /// handed `scope`'s streams in the store of `key` from its positions,
    /// at `sampled` ([`Kernel::catch_up`]); a subscription its bus serves
    /// is handed them through the bus, by the serve that runs it (one
    /// asked while the bus rejoins waits for the rejoined serve). Only
    /// when asked.
    pub async fn catch_up(
        &self,
        key: &R::Key,
        component: &str,
        scope: Scope,
        sampled: &Sampled,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError> {
        let store = self.observed_store(key).await;
        let store = store.map_err(|cause| CatchUpError::StoreUnavailable { cause })?;
        let kernel = self.kernel_in(key);
        let caught = kernel.catch_up(&store, component, scope, sampled);
        off_worker(self.core.seams.may_block, caught).await
    }

    /// CatchUp from the start, in process (`CatchUpRequest.from_start`;
    /// decision 14.172, for owner review): a projector that keeps its own
    /// position, in the store of `key`, told to clear `scope` and caught up
    /// from sequence 0 ([`Kernel::catch_up_from_start`]); refused for any
    /// other handler. Only when asked: the host's rebuild of such a
    /// projector.
    pub async fn catch_up_from_start(
        &self,
        key: &R::Key,
        component: &str,
        scope: Scope,
        sampled: &Sampled,
    ) -> Result<Vec<StreamCatchUp>, CatchUpError> {
        let store = self.observed_store(key).await;
        let store = store.map_err(|cause| CatchUpError::StoreUnavailable { cause })?;
        let kernel = self.kernel_in(key);
        let caught = kernel.catch_up_from_start(&store, component, scope, sampled);
        off_worker(self.core.seams.may_block, caught).await
    }

    /// The resumes at start that failed, by the key of their store
    /// ([`AppBuilder::start`]).
    pub fn resumed(&self) -> &[(R::Key, Failure<Infallible>)] {
        &self.resumed
    }

    /// Where the application's streams are kept.
    pub fn stores(&self) -> &R {
        &self.stores
    }

    pub fn registry(&self) -> &Registry {
        &self.core.registry
    }

    /// Who may reach each aggregate from outside ([`AppBuilder::exposed`]):
    /// what an edge in front of the application asks before it calls
    /// ([`Exposure::admits`]), answering its caller as for an aggregate
    /// that is not there when it is refused. The App's own calls are the
    /// host's, and ask nothing.
    pub fn exposure(&self) -> &Exposure {
        &self.exposure
    }

    /// The host of the remote components.
    pub fn host(&self) -> &Host {
        &self.host
    }

    /// Handles one command book in the store of `key`, for any aggregate,
    /// and every policy step it sets off ([`Kernel::handle_any`]), then the
    /// registry's projectors over what it recorded: answered accepted or
    /// refused. Calls run concurrently; two on one stream race
    /// optimistically, as the kernel's do.
    pub async fn handle_in(
        &self,
        key: &R::Key,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>> {
        let store = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.handle_any(&store, book, sampled),
        )
        .await;
        self.drive_after(key, cursor, None).await;
        answered
    }

    /// Records one fact in the store of `key`, for any aggregate, and every
    /// policy step it sets off ([`Kernel::record_any`]), as
    /// [`App::handle_in`] handles a command.
    pub async fn record_in(
        &self,
        key: &R::Key,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>> {
        let store = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.record_any(&store, book, sampled),
        )
        .await;
        self.drive_after(key, cursor, None).await;
        answered
    }

    /// [`App::handle_in`], answered once each projector `projectors` names
    /// has projected the events ([`Kernel::handle_sync`]): SIMPLE, angzarr's
    /// `HandleSync`. A refused command waits for nothing.
    pub async fn handle_sync_in(
        &self,
        key: &R::Key,
        book: CommandBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<Answer<HandledSync>, Failure<Infallible>> {
        let store = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let stream = book.cover.clone().unwrap_or_default();
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.handle_sync(&store, book, projectors, sampled),
        )
        .await;
        self.drive_after(key, cursor, Some((projectors, &stream)))
            .await;
        answered
    }

    /// [`App::record_in`], answered once each projector `projectors` names
    /// has projected the events ([`Kernel::record_sync`]).
    pub async fn record_sync_in(
        &self,
        key: &R::Key,
        book: ReferenceBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<HandledSync, Failure<Infallible>> {
        let store = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let stream = book.cover.clone().unwrap_or_default();
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.record_sync(&store, book, projectors, sampled),
        )
        .await;
        self.drive_after(key, cursor, Some((projectors, &stream)))
            .await;
        answered
    }

    /// **Enabled by the `purge` feature, visible in every build.** Without
    /// the feature, purge is not enabled: the call answers
    /// [`Failure::Kernel`] holding [`StoreError::PurgeNotEnabled`] at once,
    /// opening no store, and removes nothing. Build with the `purge` feature
    /// to purge; what follows is a purge where it is enabled.
    ///
    /// Purges the stream `cover` names in the store of `key` of the events
    /// after its last tombstone, guarded by the head `expected` the caller
    /// read ([`Kernel::purge`]); its readers are handed the tombstone by
    /// the bus, driven after the purge when the App serves none, as after
    /// any call. The purge an embedder makes, never [`Purge::purge`] on
    /// [`App::stores`]' store, which a driven App does not drive after.
    /// Answers how many events were removed.
    pub async fn purge_in(
        &self,
        key: &R::Key,
        cover: &Cover,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>>
    where
        R::Store: angzarr_embedded::Purge,
    {
        self.purge_in_as_built(key, cover, expected, sampled).await
    }

    /// [`App::purge_in`] where purge is enabled: the kernel's purge in the
    /// store of `key`, then, with no bus served, the call's drive, which
    /// hands the tombstone to the stream's readers.
    #[cfg(feature = "purge")]
    async fn purge_in_as_built(
        &self,
        key: &R::Key,
        cover: &Cover,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>>
    where
        R::Store: angzarr_embedded::Purge,
    {
        let stream =
            StreamRef::try_from(cover).map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
        let store = (self.opened(key).await).map_err(|e| Failure::Kernel(KernelError::Store(e)))?;
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let purged = off_worker(
            self.core.seams.may_block,
            kernel.purge(&store, stream, expected, sampled),
        )
        .await;
        self.drive_after(key, cursor, None).await;
        purged
    }

    /// [`App::purge_in`] where purge is not enabled: refused at once, no
    /// store opened.
    #[cfg(not(feature = "purge"))]
    async fn purge_in_as_built(
        &self,
        _key: &R::Key,
        _cover: &Cover,
        _expected: u64,
        _sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>>
    where
        R::Store: angzarr_embedded::Purge,
    {
        Err(Failure::Kernel(KernelError::Store(
            StoreError::PurgeNotEnabled,
        )))
    }

    /// `EndEdition` in the store of `key` (decision 14.129): one
    /// `EditionEnded` on every stream forked in edition `name` not yet
    /// ended, all or retry (the owner's ruling Q5), as
    /// [`Kernel::end_edition`] ends them; how many it ended now. A failure
    /// left after the kernel's retries is answered, and the caller calls
    /// again: a stream already ended is never ended twice.
    pub async fn end_edition_in(
        &self,
        key: &R::Key,
        name: &str,
        sampled: &Sampled,
    ) -> Result<u64, KernelError>
    where
        R::Store: std::ops::Deref<Target: angzarr_embedded::angzarr_ports::Editions + Sized>,
    {
        let store = self.opened(key).await?;
        let kernel = self.kernel_in(key);
        off_worker(
            self.core.seams.may_block,
            kernel.end_edition(&*store, name, sampled),
        )
        .await
    }

    /// Every event of the stream `cover` names in the store of `key`, in
    /// sequence order, upcast through its aggregate's rules as the kernel's every
    /// other reader's are (decision 14.39): the store holds the shapes it was
    /// written in, and no reader is handed one. A rule that fails is
    /// [`KernelError::Upcast`], the stream named.
    pub async fn events_in(
        &self,
        key: &R::Key,
        cover: &Cover,
    ) -> Result<Vec<EventPage>, KernelError> {
        self.events_in_from(key, cover, 0).await
    }

    /// As [`App::events_in`], from sequence `from` on (inclusive; a plain
    /// sequence, so a split's parts come whole): the store's read starts at
    /// `from`, and only the pages it answers are upcast, so a reader resuming
    /// from its watermark pays for what it is handed, never for the
    /// stream's history before it.
    pub async fn events_in_from(
        &self,
        key: &R::Key,
        cover: &Cover,
        from: u64,
    ) -> Result<Vec<EventPage>, KernelError> {
        let stream = StreamRef::try_from(cover)?;
        let store = self.opened(key).await?;
        let pages = store.read(stream, from, None).await?.pages;
        self.core
            .registry
            .catalog()
            .upcast_pages(&cover.aggregate, pages)
            .await
            .map_err(|error| KernelError::Upcast {
                stream: Box::new(cover.clone()),
                error,
            })
    }

    /// Stops the application in order: its bus first, if it serves one
    /// (told to stop, and its drain awaited: what is in flight settled,
    /// positions recorded, its transport closed), then the remote
    /// components' children ([`Host::shutdown`], each awaited), then the
    /// stores its [`Stores`] opened itself, closed and awaited
    /// ([`Stores::close_opened`]), so a caller that goes on (to close its own
    /// store, stop its broker) finds all done. A store the host handed it
    /// (an `Arc` of one store) is never closed here: the host closes it
    /// after this returns. How the bus's serve ended, how each child
    /// ended, and whether the stores closed.
    pub async fn shutdown(self) -> Shutdown {
        self.conditions.set(RuntimeCondition::Stopping, None);
        let App {
            host,
            stores,
            bus,
            watched,
            ..
        } = self;
        let bus = match bus {
            Some(bus) => Some(bus.stopped().await),
            None => None,
        };
        let watched = watched.into_inner().unwrap_or_else(PoisonError::into_inner);
        for store in watched {
            for watching in store.ticking.into_iter().chain(store.recovering) {
                watching.stopped().await;
            }
        }
        let children = host.shutdown().await;
        let stores = stores.close_opened().await;
        Shutdown {
            bus,
            children,
            stores,
        }
    }
}

/// How an application stopped ([`App::shutdown`]): how its bus's serve
/// ended (`None` when it served none), how each child ended, by `component`
/// name in the config's order, and whether its stores closed.
#[derive(Debug)]
pub struct Shutdown {
    pub bus: Option<Result<(), KernelError>>,
    pub children: Vec<(String, ChildExit)>,
    pub stores: Result<(), StoreError>,
}

/// An application of one store: every call is the store's, by key `()`.
/// The application's upcasters, each aggregate's one upcaster as its
/// registry holds it (in process, or a sidecar), for a reader of its store
/// outside the kernel (angzarr-reads): it is handed the shapes the kernel's
/// own readers are ([`Catalog::upcast_pages`](angzarr_embedded::Catalog::upcast_pages)),
/// never a stored older one. An upcaster that cannot be reached is
/// `ANGZARR_REASON_UPCASTER_UNAVAILABLE`, to retry; any other failure the
/// upcaster's bug, INTERNAL under its own code.
impl<R: Stores> UpcastPages for App<R> {
    fn upcast_pages<'a>(
        &'a self,
        aggregate: &'a str,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventPage>, CodedError>> {
        let catalog = self.core.registry.catalog();
        Box::pin(async move {
            catalog
                .upcast_pages(aggregate, pages)
                .await
                .map_err(|error| error.coded(aggregate))
        })
    }
}

impl<R: Stores<Key = ()>> App<R> {
    /// [`App::kernel_in`] the one store.
    pub fn kernel(&self) -> Kernel<'_> {
        self.kernel_in(&())
    }

    /// [`App::handle_in`] the one store.
    pub async fn handle(
        &self,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>> {
        self.handle_in(&(), book, sampled).await
    }

    /// [`App::record_in`] the one store.
    pub async fn record(
        &self,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>> {
        self.record_in(&(), book, sampled).await
    }

    /// [`App::handle_sync_in`] the one store.
    pub async fn handle_sync(
        &self,
        book: CommandBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<Answer<HandledSync>, Failure<Infallible>> {
        self.handle_sync_in(&(), book, projectors, sampled).await
    }

    /// [`App::record_sync_in`] the one store.
    pub async fn record_sync(
        &self,
        book: ReferenceBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<HandledSync, Failure<Infallible>> {
        self.record_sync_in(&(), book, projectors, sampled).await
    }

    /// [`App::purge_in`] the one store: without the `purge` feature,
    /// refused ([`StoreError::PurgeNotEnabled`]), nothing removed.
    pub async fn purge(
        &self,
        cover: &Cover,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>>
    where
        R::Store: angzarr_embedded::Purge,
    {
        self.purge_in(&(), cover, expected, sampled).await
    }

    /// [`App::end_edition_in`] the one store.
    pub async fn end_edition(&self, name: &str, sampled: &Sampled) -> Result<u64, KernelError>
    where
        R::Store: std::ops::Deref<Target: angzarr_embedded::angzarr_ports::Editions + Sized>,
    {
        self.end_edition_in(&(), name, sampled).await
    }

    /// [`App::events_in`] the one store.
    pub async fn events(&self, cover: &Cover) -> Result<Vec<EventPage>, KernelError> {
        self.events_in(&(), cover).await
    }

    /// [`App::events_in_from`] the one store.
    pub async fn events_from(
        &self,
        cover: &Cover,
        from: u64,
    ) -> Result<Vec<EventPage>, KernelError> {
        self.events_in_from(&(), cover, from).await
    }
}

impl<S> App<Arc<S>>
where
    S: angzarr_embedded::Store
        + angzarr_embedded::Processed
        + angzarr_embedded::ListStreams
        + angzarr_embedded::Outbox
        + angzarr_embedded::angzarr_ports::Changes
        + angzarr_embedded::angzarr_ports::FeedCursors
        + Send
        + Sync
        + 'static,
{
    /// The application's one store, the host's.
    pub fn store(&self) -> &S {
        &self.stores
    }
}

#[cfg(test)]
#[path = "app.test.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "runtime_health.test.rs"]
pub(crate) mod runtime_health_tests;
