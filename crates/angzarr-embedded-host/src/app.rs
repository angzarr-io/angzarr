//! The application: an [`App`] built from its parts ([`App::builder`]: a
//! registry, where its streams are kept ([`Stores`]), and the kernel's
//! settings and ports), from its config with the host's own store
//! ([`App::from_config`]), or [`run`] from its config, what the CLI's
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
//! sequence, which makes the loss its business failure. [`run`]'s store is
//! the SQLite store its config names, whose writes take turns on its one
//! writer and whose reads do not wait on them.
//!
//! Dead letters are durable (owner ruling Q5, 2026-10-31): a store that
//! keeps them (an angzarr-ports `DeadLetterStore`, as SQLite's is) holds
//! every letter a step with no caller left wrote, in that step's write;
//! every call answers the letters it wrote; and a log the application
//! supplies ([`AppBuilder::dead_letter_log`]) also gets each as its line.
//! The host writes to no terminal: what it would say goes back to its
//! caller ([`App::resumed`], [`Unserved`]), and its children's output goes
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

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::Future;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use angzarr_embedded::angzarr_bus::{Publish, PullTransport, Standing};
use angzarr_embedded::angzarr_ports::metrics::Metrics;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::{held_at_failure, Holds, LetterCount};
use angzarr_embedded::v1::{
    CommandBook, ComponentReadiness, Cover, EventBook, EventPage, ReferenceBook,
};
use angzarr_embedded::{Answer, Answered, Catalog, HandledSync, Misconfigured};
use angzarr_embedded::{
    Backoff, CommitNotify, DeadLetterLog, DeadLetterStore, EventStore, Failure, FailureSetting,
    Handled, HandlerFailures, Kernel, KernelError, Malformed, OnHandlerFailure, OnRetryable,
    Publishes, Recorded, Registry, RuntimeMemory, Sampled, SnapshotPolicy, Spawn, StateCache,
    StoreError, StreamRef, Time, WriteWatch, WriteWatches,
};
use angzarr_embedded::{CatchUpError, Lifted};
use angzarr_embedded::{Observed, Retained, Retention};
use angzarr_proto::v1::{ComponentKind, RuntimeCondition, RuntimeReadiness};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::{BehindStream, StreamCatchUp};
use angzarr_store_sqlite::{SqliteConnections, SqliteStore};
use coded_diagnostic::Report;
use file_system::Fs;

use crate::config::{
    handler_failures, on_retryable, snapshot_policy, Expose, HostConfig, Languages,
};
use crate::error::HostError;
use crate::exposure::{Arrival, NotExposed, Unserved};
use crate::host::{ChildExit, Host};
use crate::stores::Stores;
use crate::time::TokioTime;

/// Runs the application the config at `config` describes: reads it
/// (`angzarr.yaml`, strictly: [`crate::config::parse`]), starts its remote
/// components ([`Host::start`], their sockets in the directory the config
/// names, else in `socket_dir`, the one the application's host chooses:
/// this crate reads no environment and knows no default for it), each file
/// it touches on `fs`, the host's filesystem, which it has no default for
/// either: the config, the store's backup before a migration, its
/// children's socket files; and SQLite opens the store, and a child serves,
/// where `fs` places them ([`Fs::real_path`]). It registers them by kind
/// and calls `register` to register the in-process ones (a registration it refuses
/// is [`HostError::Register`]), holding what it registers
/// to the in-process `component` entries, by name and kind (one listed and
/// not registered, [`HostError::NotRegistered`]; one registered and not
/// listed, [`HostError::NotListed`]), opens
/// its store (SQLite, `store`; a relative `store.path`, as the default
/// `angzarr.db` is, resolves against `fs`'s working directory, so a
/// daemon whose working directory is `/` sets it absolute or brings its own
/// store through [`App::from_config`]) on the caller's runtime, and starts
/// the [`App`] on it ([`AppBuilder::start`]: resuming the policy work the
/// store still owes) before it returns. Every task it starts (the
/// config's read, its children's supervisors and their output's copies)
/// is handed to `spawn`, the host's spawner ([`crate::TokioSpawn`] on a
/// `#[tokio::main]`'s runtime): the host's executor, never one of its own.
/// The SQLite store's connections are sqlx's, each with its own worker
/// thread. The [`App`] is how the application sends commands and reads its
/// streams; dropping it tells the children to stop. Its kernel's settings are the config's: `policy`,
/// `retry` and `store.snapshots`. A component exposed (`expose`) that is registered
/// as a process manager is refused ([`HostError::NotExposable`]): only an
/// aggregate is served through the host's listener. On any refusal the
/// children started are stopped again. Its components' languages are the
/// built-in ones ([`Languages::builtin`]); [`run_with_languages`] loads
/// more, and [`run_with`] runs a config already in hand.
pub async fn run(
    config: impl AsRef<Path>,
    socket_dir: impl Into<PathBuf>,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> Result<RunApp, HostError> {
    run_with_languages(
        config,
        socket_dir,
        Languages::builtin(),
        fs,
        spawn,
        register,
    )
    .await
}

/// [`run`], its components' `language` one of `languages`: the built-in
/// ones and those the application loads before it starts
/// (`Languages::builtin().with(Language::child("go"))`). A component in a
/// language not among them is refused before anything starts
/// ([`HostError::UnknownLanguage`], its key path and the languages
/// loaded).
pub async fn run_with_languages(
    config: impl AsRef<Path>,
    socket_dir: impl Into<PathBuf>,
    languages: Languages,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> Result<RunApp, HostError> {
    let path = config.as_ref().to_path_buf();
    let reading = Arc::clone(&fs);
    let config = blocking(&*spawn, move || crate::config::read(&*reading, &path)).await??;
    run_with(config, socket_dir, languages, fs, spawn, register).await
}

/// [`run_with_languages`] on `config`, a config already in hand rather
/// than a file: built in code, or read by the caller
/// ([`crate::config::parse`]). Its children's sockets go in the directory
/// `config` names (`supervision.socket_dir`), else in `socket_dir`
/// ([`Host::launcher`]). Its host and the App are given `spawn`, the
/// host's spawner, its host's other settings its defaults, and its store
/// is opened after the config's checks pass ([`App::from_config`]): a host
/// that brings its own store or children's output calls those itself.
/// `run` is the host of the store it opens, so the [`RunApp`]'s shutdown
/// closes it after the App's, and a refused start closes it before the
/// refusal returns.
pub async fn run_with(
    config: HostConfig,
    socket_dir: impl Into<PathBuf>,
    languages: Languages,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> Result<RunApp, HostError> {
    let host = Host::launcher(config.clone(), socket_dir, Arc::clone(&fs))
        .languages(languages.clone())
        .spawn_on(spawn.clone())
        .start()
        .await?;
    let configured = App::from_config(&config, &languages, host, register).await?;
    let opened = match config.store.in_memory {
        true => angzarr_store_sqlite::connect::in_memory(&Default::default()).await,
        false => open_store(&config.store.path, fs).await,
    }
    .map(SqliteStore::over);
    let store = match opened {
        Ok(store) => store,
        Err(e) => {
            let error = HostError::Store {
                cause: Report::of(&KernelError::Store(e)),
            };
            configured.shutdown().await;
            return Err(error);
        }
    };
    // Named in its readiness by the file it is (decision 14.164): the
    // store's own name.
    let store = Arc::new(store);
    let builder = configured.stores(Arc::clone(&store)).spawn_on(spawn);
    match builder.start().await {
        Ok(app) => Ok(RunApp { app, store }),
        Err(e) => {
            let _ = store.close().await;
            Err(e)
        }
    }
}

/// The [`App`] [`run`] started, with the SQLite store it opened for it:
/// `run` is that store's host, so [`RunApp::shutdown`] closes it once the
/// App has shut down, its write-ahead log checkpointed. It is the App
/// otherwise (it dereferences to it). Dropped instead, the store's
/// connections close as their last handle goes, unawaited.
pub struct RunApp {
    app: App,
    store: Arc<SqliteStore>,
}

impl RunApp {
    /// [`App::shutdown`], then the store `run` opened closed and awaited
    /// (`SqliteStore::close`): the shutdown's `stores` is that close's
    /// outcome.
    pub async fn shutdown(self) -> Shutdown {
        let RunApp { app, store } = self;
        let mut shutdown = app.shutdown().await;
        let closed = store.close().await;
        shutdown.stores = shutdown.stores.and(closed);
        shutdown
    }
}

impl std::ops::Deref for RunApp {
    type Target = App;

    fn deref(&self) -> &App {
        &self.app
    }
}

/// An application's parts its config gives, held to it ([`App::from_config`]):
/// its started host, its registry, which components are exposed, and its
/// kernel's settings. [`Configured::stores`] makes the [`AppBuilder`] of it.
pub struct Configured {
    host: Host,
    registry: Registry,
    exposed: BTreeMap<String, Expose>,
    failure: FailureSetting,
    failures: HandlerFailures,
    retry: OnRetryable,
    snapshots: SnapshotPolicy,
    wedged_write_factor: u32,
}

impl Configured {
    /// The application of these parts, its streams kept in `stores`,
    /// every other setting the builder's default until set, and the host's
    /// spawner still to be given ([`AppBuilder::spawn_on`]).
    pub fn stores<R: Stores>(self, stores: R) -> AppBuilder<R> {
        App::builder(stores, self.registry)
            .host(self.host)
            .exposed(self.exposed)
            .on_handler_failure(self.failure.mode)
            .park_bound(self.failure.park_bound)
            .handler_failures(self.failures)
            .on_retryable(self.retry)
            .snapshot_policy(self.snapshots)
            .wedged_write_factor(self.wedged_write_factor)
    }

    /// Its host's children stopped ([`Host::shutdown`]), for a caller
    /// that cannot go on to start the application (its store would not
    /// open).
    pub async fn shutdown(self) -> Vec<(String, ChildExit)> {
        self.host.shutdown().await
    }
}

/// The settings `run` opens its store at `path` with: the store's
/// defaults, its backup before a migration named by the host's time
/// (tokio's, [`TokioTime`]) and made on `fs`, the host's filesystem, beside
/// the store there. Its directory is named, not `Backup::Beside`, which is
/// beside the file SQLite opens: where `fs` places it, a path of the disk's
/// and not one of `fs`'s.
fn store_settings(path: &Path, fs: Arc<dyn Fs>) -> angzarr_store_sqlite::connect::Settings {
    use angzarr_store_sqlite::connect::{Backer, Backup, Settings};
    Settings {
        backups: Backup::Into(path.parent().unwrap_or(path).to_path_buf()),
        backer: Some(Backer {
            time: Arc::new(TokioTime::new()),
            fs,
        }),
        ..Settings::default()
    }
}

/// The connections to the SQLite store at `path` on `fs`, the host's
/// filesystem, which SQLite opens where `fs` places it.
async fn open_store(path: &Path, fs: Arc<dyn Fs>) -> Result<SqliteConnections, StoreError> {
    let real = angzarr_store_sqlite::connect::placed(&*fs, path)?;
    angzarr_store_sqlite::connect::to_write(&real, &store_settings(path, fs)).await
}

/// The `kind` a process manager is refused exposure under: not a
/// Whether the component `name` is registered here as a process manager:
/// an aggregate whose component name it is (decision 14.50), or a remote
/// aggregate the host registered under its `component` entry name.
fn process_manager(catalog: &Catalog, name: &str) -> bool {
    let is = |aggregate: &str| catalog.kind(aggregate) == ComponentKind::ProcessManager;
    is(name)
        || catalog.aggregates().any(|aggregate| {
            catalog.component_name(aggregate).as_deref() == Some(name) && is(aggregate)
        })
}

/// What a registry holds by name: its aggregates (by component name,
/// decision 14.50), policies and projectors.
#[derive(Default)]
struct Registered {
    aggregates: BTreeSet<String>,
    policies: BTreeSet<String>,
    projectors: BTreeSet<String>,
}

impl Registered {
    /// What `catalog` lists now.
    fn of(catalog: &Catalog) -> Registered {
        let names = |names: &mut dyn Iterator<Item = &str>| names.map(str::to_string).collect();
        Registered {
            aggregates: catalog
                .aggregates()
                .filter_map(|aggregate| catalog.component_name(aggregate))
                .collect(),
            policies: names(&mut catalog.policy_names()),
            projectors: names(&mut catalog.projector_names()),
        }
    }

    /// What `self` holds that `before` did not.
    fn since(self, before: &Registered) -> Registered {
        let new = |now: BTreeSet<String>, then: &BTreeSet<String>| {
            now.into_iter()
                .filter(|name| !then.contains(name))
                .collect()
        };
        Registered {
            aggregates: new(self.aggregates, &before.aggregates),
            policies: new(self.policies, &before.policies),
            projectors: new(self.projectors, &before.projectors),
        }
    }
}

/// The config's in-process components held to what `register`
/// registered in process, `local` (the registry's aggregates, policies and
/// projectors the host did not register), each by name and kind, an
/// aggregate by its component name (an aggregate's own name, a process
/// manager's `pmg-` and its aggregate: decision 14.50): a listed
/// one registered of no such kind and name is [`HostError::NotRegistered`]
/// (an upcaster's `upcasts` no aggregate registered at all,
/// [`HostError::UpcastsUnregistered`]), in the config's order; then one
/// registered that no in-process `component` entry of its kind lists is
/// [`HostError::NotListed`], aggregates first, then policies, then
/// projectors, a process manager by its kind.
fn listed(
    config: &HostConfig,
    languages: &Languages,
    local: &Registered,
    catalog: &Catalog,
) -> Result<(), HostError> {
    use crate::config::{ComponentKindConfig as Kind, Placement};
    let in_process: Vec<_> = config
        .components
        .iter()
        .filter(|c| {
            languages
                .get(&c.language)
                .is_some_and(|language| matches!(language.placement(c), Ok(Placement::InProcess)))
        })
        .collect();
    for component in &in_process {
        let registered = match component.kind {
            Kind::Aggregate => local.aggregates.contains(&component.name),
            Kind::Policy => local.policies.contains(&component.name),
            Kind::Projector => local.projectors.contains(&component.name),
            Kind::Upcaster => upcasts_registered(component, catalog)?,
        };
        if !registered {
            return Err(HostError::NotRegistered {
                aggregate: component.name.clone(),
                kind: crate::error::component_kind(component.kind).to_string(),
            });
        }
    }
    let unlisted = |names: &BTreeSet<String>, kind: Kind| {
        names
            .iter()
            .find(|name| {
                !in_process
                    .iter()
                    .any(|c| c.kind == kind && &c.name == *name)
            })
            .map(|name| HostError::NotListed {
                aggregate: name.clone(),
                kind: match process_manager(catalog, name) {
                    true => ComponentKind::ProcessManager.as_str_name(),
                    false => crate::error::component_kind(kind),
                }
                .to_string(),
            })
    };
    match unlisted(&local.aggregates, Kind::Aggregate)
        .or_else(|| unlisted(&local.policies, Kind::Policy))
        .or_else(|| unlisted(&local.projectors, Kind::Projector))
    {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Whether the in-process upcaster `component` is registered: always, its
/// aggregate the one its `upcasts` names; refused when no aggregate here
/// is that one ([`HostError::UpcastsUnregistered`]), and, naming none, it
/// is no upcaster registered.
fn upcasts_registered(
    component: &crate::config::ComponentConfig,
    catalog: &Catalog,
) -> Result<bool, HostError> {
    let Some(aggregate) = component.upcasts.as_deref() else {
        return Ok(false);
    };
    match catalog.aggregates().any(|d| d == aggregate) {
        true => Ok(true),
        false => Err(HostError::UpcastsUnregistered {
            component: component.name.clone(),
            aggregate: aggregate.to_string(),
        }),
    }
}

/// `work`, which blocks (reading the config's file), run on a task handed
/// to `spawn`, the host's spawner, whose executor it blocks while it runs.
/// A panic in it is the caller's; dropped by the host's executor before it
/// ends, it is [`HostError::RuntimeGone`].
async fn blocking<T: Send + 'static>(
    spawn: &dyn Spawn,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, HostError> {
    let ended = crate::spawn::spawned(spawn, async move { work() }).ended();
    ended.await.ok_or(HostError::RuntimeGone)
}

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

/// `error`, once `host`'s children are stopped.
async fn stopped(host: Host, error: HostError) -> HostError {
    host.shutdown().await;
    error
}

/// An [`App`] being built from its parts: its registry, its [`Stores`],
/// and the kernel's settings, each the kernel's default until set, as
/// [`Kernel`]'s are, but its time: [`TokioTime`], the host runtime's.
/// [`AppBuilder::start`] starts it.
pub struct AppBuilder<R: Stores> {
    host: Host,
    registry: Registry,
    stores: R,
    seams: Seams,
    /// The application's failure setting, and each handler's own.
    failure: FailureSetting,
    failures: HandlerFailures,
    retry: OnRetryable,
    snapshots: SnapshotPolicy,
    cache: Option<StateCache>,
    exposed: BTreeMap<String, Expose>,
    /// Its bus, if it hosts one ([`AppBuilder::bus_over`],
    /// [`AppBuilder::bus_from_store`]), with the key of the store it
    /// serves: whose runtime memory its kernel shares (decision 14.165).
    bus: Option<(R::Key, crate::bus::Planned)>,
    /// The host's spawner ([`AppBuilder::spawn_on`]): none until given, and
    /// an application given none is refused at start.
    spawn: Option<Arc<dyn Spawn>>,
    /// The runtime's own conditions (decision 14.164): STARTING until the
    /// start has resumed and served ([`AppBuilder::runtime_conditions`]).
    conditions: RuntimeConditions,
    /// The wedge bound's multiple of the store's lock wait
    /// ([`AppBuilder::wedged_write_factor`]).
    wedged_write_factor: u32,
    /// The keys whose stores the start opens and resumes
    /// ([`AppBuilder::resume_at_start`]): `None`, those its [`Stores`]
    /// names ([`Stores::at_start`]).
    at_start: Option<Vec<R::Key>>,
}

/// The kernel's ports and settings an [`App`] passes it, each the kernel's
/// own until set ([`AppBuilder`]), but its time: [`TokioTime`].
#[derive(Clone)]
struct Seams {
    log: Option<Arc<dyn DeadLetterLog>>,
    time: Arc<dyn Time>,
    metrics: Option<Arc<dyn Metrics>>,
    publish: Option<Arc<dyn Publishes + Send + Sync>>,
    sync_deadline: Option<Option<Duration>>,
    window_cap: Option<u64>,
    may_block: bool,
    /// The backoff a bus serve that ended on a failure rejoins on
    /// ([`AppBuilder::rejoin_on`]).
    rejoin: Backoff,
    /// The host's report callback ([`AppBuilder::on_serve_report`]).
    serve_report: crate::bus::OnReport,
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

impl<R: Stores> AppBuilder<R> {
    /// The remote components' host: none until given ([`Host::none`]).
    pub fn host(mut self, host: Host) -> AppBuilder<R> {
        self.host = host;
        self
    }

    /// Where each dead letter's line goes, beside the store, which keeps
    /// the letters when it can: nowhere until given.
    pub fn dead_letter_log(mut self, log: Arc<dyn DeadLetterLog>) -> AppBuilder<R> {
        self.seams.log = Some(log);
        self
    }

    /// The host's time ([`Time`]): what the kernel waits out a backoff
    /// and times a SIMPLE call on ([`Kernel::time_with`]), what its bus
    /// waits on and stamps a served step with, and what its wedge watch
    /// ticks on. Until given, [`TokioTime`], on the timer of the host's
    /// tokio runtime, with no thread of its own. Its draw is the host's
    /// randomness for every backoff of the App's: the kernel's retries,
    /// its bus's held deliveries, its rejoin and its kept writes
    /// ([`TokioTime::drawing`] gives the host's own).
    pub fn time_with(mut self, time: Arc<dyn Time>) -> AppBuilder<R> {
        self.seams.time = time;
        self
    }

    /// The backoff its bus's serve rejoins on when it ends on a failure
    /// (decision 14.164; angzarr-project's `health.md` §6): each wait the
    /// curve's delay for the attempt ([`Backoff::delay`]), its jitter drawn
    /// from [`AppBuilder::time_with`]'s time and waited out on it, and back
    /// to the first once a rejoined serve receives a message. A serve
    /// rejoins until stopped. Until given, gRPC's connection backoff
    /// (`crate::bus::REJOIN`).
    pub fn rejoin_on(mut self, backoff: Backoff) -> AppBuilder<R> {
        self.seams.rejoin = backoff;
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

    /// The host's report callback: told what its bus's serve reports of
    /// each item, and each failure a serve ends on before it rejoins
    /// (decision 14.164; angzarr-project's `health.md` §6), so none is
    /// discarded ([`crate::bus::Report`]). Called on the serve's task, as
    /// each happens: it must not block. Until given, told nothing. Whether
    /// given or not, each failure a serve ends on is logged
    /// (`angzarr_embedded::log::serve_failed`) and counted
    /// (`angzarr.serve_failed`), and each item failed and each subscription
    /// not started is logged (`angzarr_embedded::log::BUS`; not counted).
    pub fn on_serve_report(
        mut self,
        report: impl Fn(&crate::bus::Report<'_>) + Send + Sync + 'static,
    ) -> AppBuilder<R> {
        self.seams.serve_report = crate::bus::logged(Arc::new(report));
        self
    }

    /// What the kernel measures through ([`Kernel::metrics`]): the global
    /// OpenTelemetry meter provider's until given.
    pub fn metrics(mut self, metrics: Arc<dyn Metrics>) -> AppBuilder<R> {
        self.seams.metrics = Some(metrics);
        self
    }

    /// Where each step's committed events are published, right after its
    /// write lands ([`Kernel::publish_to`]: a publish that fails retried
    /// as the kernel retries, then reported): a bus's transport, say.
    /// Nowhere until given.
    pub fn publish_to(mut self, publish: Arc<dyn Publishes + Send + Sync>) -> AppBuilder<R> {
        self.seams.publish = Some(publish);
        self
    }

    /// How long a SIMPLE call waits for the projectors it names
    /// ([`Kernel::sync_within`]; `None`, as long as they take): the
    /// kernel's default until given.
    pub fn sync_within(mut self, deadline: Option<Duration>) -> AppBuilder<R> {
        self.seams.sync_deadline = Some(deadline);
        self
    }

    /// The longest window a stale command is judged against
    /// ([`Kernel::window_cap`]): the kernel's default until given.
    pub fn window_cap(mut self, cap: u64) -> AppBuilder<R> {
        self.seams.window_cap = Some(cap);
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
        self.seams.may_block = may_block;
        self
    }

    /// What an event handler's own failure does once dead-lettered, for
    /// every handler not given its own setting
    /// ([`Kernel::on_handler_failure`]; decision 14.163).
    pub fn on_handler_failure(mut self, mode: OnHandlerFailure) -> AppBuilder<R> {
        self.failure.mode = mode;
        self
    }

    /// How many streams one event handler may park before a failure halts
    /// it, for every handler not given its own setting
    /// ([`Kernel::park_bound`]).
    pub fn park_bound(mut self, bound: NonZeroU32) -> AppBuilder<R> {
        self.failure.park_bound = bound;
        self
    }

    /// Each handler `failures` names follows its own failure setting
    /// there, in place of the application's ([`Kernel::handler_failures`];
    /// decision 14.163). None by default.
    pub fn handler_failures(mut self, failures: HandlerFailures) -> AppBuilder<R> {
        self.failures = failures;
        self
    }

    /// How a step's retryable failure is retried ([`Kernel::on_retryable`]).
    pub fn on_retryable(mut self, retry: OnRetryable) -> AppBuilder<R> {
        self.retry = retry;
        self
    }

    /// Keeps the latest state of each aggregate and process manager stream
    /// its kernels step in memory, in snapshot form, within `budget` bytes
    /// across every store, least recently used first out (decision 14.166;
    /// [`StateCache`]): filled on demand, never warmed at a start. None
    /// until given.
    pub fn state_cache(mut self, budget: usize) -> AppBuilder<R> {
        self.cache = Some(StateCache::new(budget));
        self
    }

    /// Which of the snapshots each aggregate's state offers are stored, per
    /// aggregate ([`Kernel::snapshot_policy`]): one at every write until given.
    pub fn snapshot_policy(mut self, snapshots: SnapshotPolicy) -> AppBuilder<R> {
        self.snapshots = snapshots;
        self
    }

    /// The aggregates served to the host's listener, by `component` name,
    /// each as exposed ([`App::serve_in`]); one not here is exposed
    /// `"none"`.
    pub fn exposed(mut self, exposed: BTreeMap<String, Expose>) -> AppBuilder<R> {
        self.exposed = exposed;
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
    /// may not open: any [`StoreError`]) fails the start with
    /// [`HostError::Store`], carrying the refusal, never
    /// retried, the host's children stopped and its stores closed again
    /// first (decision 14.164, C-1194). Then the outbox entries a crash
    /// left unsent in each of those stores are sent
    /// ([`Kernel::resume`]) sampled from the host's time
    /// ([`App::sample`]), listing no stream and
    /// reading no history (decision 14.166). What
    /// else a crash left owed is run when an event of its stream next
    /// arrives, or at a catch-up an operator triggers
    /// ([`App::catch_up`]). A send that fails does not stop the start: the
    /// entry stays owed, and the failure is the application's to read
    /// ([`App::resumed`]).
    ///
    /// Then its bus is started. Served ([`AppBuilder::bus_over`],
    /// [`AppBuilder::bus_from_store`]), it is built, the registry's
    /// receivers subscribed and its serve handed to the host's spawner
    /// ([`crate::bus`]); given no bus, the App runs them sync inline and
    /// the start drives the restart read ([`crate::driven`]). A receiver
    /// the bus refuses (a policy whose positions are kept in memory) fails
    /// the start with the bus's [`Misconfigured`] ([`HostError::Register`]): no
    /// application runs with half its components, the host's children
    /// stopped and its stores closed again first ([`App::shutdown`]).
    ///
    /// Then each handler its park marks hold within its park bound (not
    /// halted: a halt is read from the marks, decision 14.176) is caught up
    /// on every stream it is behind on, as the release that lifts a halt
    /// catches it up, for a crash between the two ([`App::lifted`];
    /// C-1207). A handler no letter holds is read nothing. A store lost for good meanwhile
    /// (decision 14.164; `health.md` §5) ends the bus's serve, which is
    /// never rejoined, so a lift through it is answered
    /// [`CatchUpError::StoreLost`] at once, never waited on: the start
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
        let core = Arc::new(Core {
            registry: self.registry,
            seams: self.seams,
            failure: self.failure,
            failures: self.failures,
            retry: self.retry,
            snapshots: self.snapshots,
            cache: self.cache,
            conditions: self.conditions.clone(),
            watches: WriteWatches::new(self.conditions.clone()),
        });
        let mut app = App {
            host: self.host,
            bus: None,
            driven: self.bus.is_none(),
            core,
            stores: self.stores,
            exposed: self.exposed,
            resumed: Vec::new(),
            lifted: Vec::new(),
            memories: Mutex::new(Vec::new()),
            conditions: self.conditions,
            watched: Mutex::new(Vec::new()),
            factor: self.wedged_write_factor,
            retentions: Mutex::new(Vec::new()),
            spawn: self.spawn.clone(),
        };
        let Some(spawn) = self.spawn else {
            app.shutdown().await;
            return Err(HostError::Register {
                cause: Report::of(&Misconfigured::NoSpawner),
            });
        };
        if let Err(cause) = app.opened_at_start(&at_start).await {
            app.shutdown().await;
            return Err(HostError::Store {
                cause: Report::of(&cause),
            });
        }
        let sampled = Sampled::at(app.core.time());
        let mut failed = Vec::new();
        for key in &at_start {
            if let Err(failure) = app.resume_in(key, &sampled).await {
                failed.push((key.clone(), failure));
            }
        }
        app.resumed = failed;
        if let Err(refused) = app.drive_at_start(&at_start).await {
            app.shutdown().await;
            return Err(HostError::Register {
                cause: Report::of(&refused),
            });
        }
        if let Some((key, planned)) = self.bus {
            let held = app.held_of(&key);
            let watch = match app.watched_store(&key).await {
                Ok((_, watch)) => watch,
                Err(cause) => {
                    app.shutdown().await;
                    return Err(HostError::Store {
                        cause: Report::of(&cause),
                    });
                }
            };
            match crate::bus::start(planned, app.core.clone(), held, watch, &*spawn).await {
                crate::bus::Started::Serving(hosted) => app.bus = Some(hosted),
                crate::bus::Started::Refused(refused) => {
                    app.shutdown().await;
                    return Err(refused);
                }
            }
        }
        app.lift_at_start(&at_start, &sampled).await;
        app.conditions.clear(RuntimeCondition::Starting);
        Ok(app)
    }
}

/// The application's own bus served, over its one store: the host hands
/// the transport, and the App builds the bus and serves
/// it from [`AppBuilder::start`] to [`App::shutdown`] ([`crate::bus`]).
impl<S> AppBuilder<Arc<S>>
where
    S: angzarr_embedded::Store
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
    /// Every receiver of the registry runs on the bus, as given no bus it
    /// runs sync inline ([`crate::driven`]): one call is the switch.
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
    /// app.shutdown().await; // the bus drained first
    /// ```
    pub fn bus_over<P>(mut self, transport: P) -> AppBuilder<Arc<S>>
    where
        P: PullTransport + Publish + Clone + Send + Sync + 'static,
        <P as PullTransport>::Error: coded_diagnostic::Diagnostic,
        <P as Publish>::Error: angzarr_embedded::PublishFailure,
    {
        self.seams.publish = Some(Arc::new(transport.clone()));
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

/// A running application: its registry, its stores, its kernel's settings
/// and its remote components. `Send + Sync`: shared (an `Arc`) by every
/// task that sends it commands, and by the host's listener. `App` alone
/// is [`run`]'s: one SQLite store, the host's.
pub struct App<R: Stores = Arc<SqliteStore>> {
    // Dropped in this order: the children stopped first, the bus told to
    // stop.
    host: Host,
    /// Its bus, while it serves one.
    bus: Option<crate::bus::Hosted>,
    /// Whether each call drives its bus: no bus served (decision 14.171,
    /// [`crate::driven`]).
    driven: bool,
    /// What its kernel is built of, shared with its bus's serve.
    core: Arc<Core>,
    stores: R,
    /// Each `component` entry exposed to the host's listener, by name: one
    /// not here is exposed `"none"`.
    exposed: BTreeMap<String, Expose>,
    /// The resumes at start that failed, by store.
    resumed: Vec<(R::Key, Failure<Infallible>)>,
    /// The handlers its start caught up, their halts lifted, by store.
    lifted: Vec<(R::Key, Lifted)>,
    /// What it holds in memory of each store's handlers' failures, by
    /// the store's key ([`App::kernel_in`]).
    memories: Mutex<Vec<(R::Key, Arc<RuntimeMemory>)>>,
    /// The runtime's own conditions ([`App::runtime_conditions`]).
    conditions: RuntimeConditions,
    /// Each store's wedge watch, by its key, from when the App first opens
    /// it ([`App::watched_store`]), ticking while its store has a write
    /// lock to wedge.
    watched: Mutex<Vec<Watched<R::Key>>>,
    /// The wedge bound's multiple of each store's lock wait.
    factor: u32,
    /// The writes each store's medium refused, kept for their retry
    /// ([`Retention`]), by the store's key.
    retentions: Mutex<Vec<(R::Key, Arc<Retention>)>>,
    /// The host's spawner: what a kept write's retry runs on (none only
    /// in an application refused at start).
    spawn: Option<Arc<dyn Spawn>>,
}

impl App {
    /// The parts of the application `config` describes, held to it, from
    /// `host`, started of `config` in `languages` ([`Host::launcher`]),
    /// and `register`, which registers the in-process components (a
    /// registration it refuses is [`HostError::Register`]): the host's
    /// remote components registered by kind, then the in-process ones,
    /// held to the in-process `component` entries by name and kind (one
    /// listed and not registered, [`HostError::NotRegistered`]; one
    /// registered and not listed, [`HostError::NotListed`]); a component
    /// exposed (`expose`) that is registered as a process manager refused
    /// ([`HostError::NotExposable`]: only an aggregate is served through
    /// the host's listener); the kernel's settings the config's
    /// (`handlers` and each component's own failure setting, `retry` and
    /// `store.snapshots`). On a refusal the host's children are
    /// stopped. The store is the caller's: [`Configured::stores`].
    pub async fn from_config(
        config: &HostConfig,
        languages: &Languages,
        host: Host,
        register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
    ) -> Result<Configured, HostError> {
        let (failure, failures) = handler_failures(config);
        match registered(config, languages, &host, register) {
            Ok((registry, exposed)) => Ok(Configured {
                host,
                registry,
                exposed,
                failure,
                failures,
                retry: on_retryable(&config.retry),
                snapshots: snapshot_policy(&config.store.snapshots),
                wedged_write_factor: config.store.wedged_write_factor,
            }),
            Err(error) => Err(stopped(host, error).await),
        }
    }
}

/// The registry of `config`'s application: `host`'s remote components and
/// those `register` registers, held to the config; and its components
/// exposed, by name.
fn registered(
    config: &HostConfig,
    languages: &Languages,
    host: &Host,
    register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>,
) -> Result<(Registry, BTreeMap<String, Expose>), HostError> {
    let mut registry = Registry::new();
    let refused = |e: Misconfigured| HostError::Register {
        cause: Report::of(&e),
    };
    host.register(&mut registry).map_err(refused)?;
    let hosted = Registered::of(registry.catalog());
    register(&mut registry).map_err(refused)?;
    let local = Registered::of(registry.catalog()).since(&hosted);
    listed(config, languages, &local, registry.catalog())?;
    let exposed: BTreeMap<String, Expose> = config
        .components
        .iter()
        .filter(|c| c.expose != Expose::None)
        .map(|c| (c.name.clone(), c.expose))
        .collect();
    if let Some(name) = exposed
        .keys()
        .find(|name| process_manager(registry.catalog(), name))
    {
        return Err(HostError::NotExposable {
            aggregate: name.clone(),
            kind: ComponentKind::ProcessManager.as_str_name().to_string(),
        });
    }
    Ok((registry, exposed))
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
            exposed: BTreeMap::new(),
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

    /// What the application holds in memory of the store of `key`: its
    /// handlers' failures ([`App::memory_of`]) and its name, its view of
    /// the state cache.
    pub(crate) fn held_of(&self, key: &R::Key) -> Held {
        Held {
            memory: self.memory_of(key),
            store: self.stores.named(key),
        }
    }

    /// What the application holds in memory of the failures of the store
    /// of `key`'s handlers ([`RuntimeMemory`]): one per store, from its
    /// first call on, gone with the application: a restart starts with
    /// none.
    fn memory_of(&self, key: &R::Key) -> Arc<RuntimeMemory> {
        let mut memories = (self.memories.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some((_, memory)) = memories.iter().find(|(k, _)| k == key) {
            return Arc::clone(memory);
        }
        let memory = Arc::new(RuntimeMemory::new());
        memories.push((key.clone(), Arc::clone(&memory)));
        memory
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
    registry: Registry,
    seams: Seams,
    failure: FailureSetting,
    failures: HandlerFailures,
    retry: OnRetryable,
    snapshots: SnapshotPolicy,
    /// The streams' latest states, when the host keeps them
    /// ([`AppBuilder::state_cache`]): one budget, each store its own view.
    cache: Option<StateCache>,
    /// The runtime's own conditions ([`App::runtime_conditions`]): what its
    /// bus's serve pauses on.
    conditions: RuntimeConditions,
    /// The runtime's watches of its stores' writes, one per store
    /// ([`App::watched_store`], [`crate::wedged`]).
    watches: Arc<WriteWatches>,
}

/// One store's wedge watch: the hook every write to it is made with, and
/// its ticking, while the store has a write lock of this process's.
struct Watched<K> {
    key: K,
    watch: Arc<WriteWatch>,
    ticking: Option<crate::wedged::Watching>,
}

/// What the runtime holds in memory of one store: what it keeps of its
/// handlers' failures (decision 14.165), and the store's name, whose view
/// of the state cache its kernels keep states in.
#[derive(Clone)]
pub(crate) struct Held {
    pub(crate) memory: Arc<RuntimeMemory>,
    pub(crate) store: String,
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

    /// The store of `key`, as [`Stores::store`] opens it, watched from
    /// then on ([`App::watched_store`]).
    async fn opened(&self, key: &R::Key) -> Result<R::Store, StoreError> {
        Ok(self.watched_store(key).await?.0)
    }

    /// The store of `key`, as [`Stores::store`] opens it, and its wedge
    /// watch (decision 14.164; the owner's ruling of 2026-12-16): every
    /// store has its own, named by [`Stores::named`], begun the first time
    /// the App opens it, at start or lazily on a call, and ticking every
    /// `wedged_write_factor` of its lock waits on the host's timer, on a
    /// task of the host's spawner, until [`App::shutdown`]. A store with no
    /// write lock of this process's
    /// ([`EventStore::lock_wait`](angzarr_embedded::EventStore::lock_wait)
    /// `None`) is watched but never ticks: nothing of it can wedge. Its
    /// runtime's resend of owed outputs is wired then too
    /// ([`App::resend_wired`]).
    async fn watched_store(&self, key: &R::Key) -> Result<(R::Store, Arc<WriteWatch>), StoreError> {
        let store = self.stores.store(key).await?;
        let (watch, first) = self.watch_of(key, &store);
        if first {
            self.resend_wired(key, &watch).await?;
        }
        Ok((store, watch))
    }

    /// The runtime of the store of `key`, watched by `watch`, resending
    /// what its policies and process managers owe on the host's clock
    /// ([`crate::owed`]), through its own handle on the store, observed.
    /// Nothing without a spawner (an App refused at start).
    async fn resend_wired(&self, key: &R::Key, watch: &Arc<WriteWatch>) -> Result<(), StoreError> {
        let Some(spawn) = &self.spawn else {
            return Ok(());
        };
        let store = self.stores.store(key).await?;
        let observed = Observed::new(store, self.conditions.clone()).watched(Arc::clone(watch));
        crate::owed::resend_on(&self.core, &self.held_of(key), observed, spawn);
        Ok(())
    }

    /// The wedge watch of the store of `key` ([`App::watched_store`]), and
    /// whether it was begun now, on `store`.
    fn watch_of(&self, key: &R::Key, store: &R::Store) -> (Arc<WriteWatch>, bool) {
        let mut watched = (self.watched.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = watched.iter().find(|w| &w.key == key) {
            return (Arc::clone(&found.watch), false);
        }
        let watch = self.core.watches.watch_of(self.stores.named(key));
        let ticking = store
            .lock_wait()
            .zip(self.spawn.as_ref())
            .map(|(lock_wait, spawn)| {
                let bound = angzarr_embedded::wedge_bound(lock_wait, self.factor);
                let time = Arc::clone(&self.core.seams.time);
                crate::wedged::start(Arc::clone(&watch), time, bound, &**spawn)
            });
        watched.push(Watched {
            key: key.clone(),
            watch: Arc::clone(&watch),
            ticking,
        });
        (watch, true)
    }

    /// Every store of `keys` (those the start resumes), opened, in their
    /// order: the first refusal, whatever its class (decision 14.164;
    /// `health.md` §5: refused at open, the start fails). A refusal here is
    /// never retried, so it never sets UNWRITABLE: a file the store may not
    /// open is the operator's to fix, as migrations pending are.
    async fn opened_at_start(&self, keys: &[R::Key]) -> Result<(), StoreError> {
        for key in keys {
            self.opened(key).await?;
        }
        Ok(())
    }

    /// The store of `key`, observed: every write and read the kernel makes
    /// on it sets and clears the runtime's conditions ([`Observed`]).
    async fn observed_of(&self, key: &R::Key) -> Result<Observed<R::Store>, KernelError> {
        self.observed_store(key).await.map_err(KernelError::Store)
    }

    /// [`App::observed_of`], its store's failure as the store answered it.
    async fn observed_store(&self, key: &R::Key) -> Result<Observed<R::Store>, StoreError> {
        let (store, watch) = self.watched_store(key).await?;
        Ok(Observed::new(store, self.conditions.clone()).watched(watch))
    }

    /// The writes the medium of the store of `key` refused, kept for
    /// their retry: one [`Retention`] per store, from its first call on.
    fn retention_of(&self, key: &R::Key) -> Arc<Retention> {
        let mut kept = (self.retentions.lock()).unwrap_or_else(PoisonError::into_inner);
        if let Some((_, retention)) = kept.iter().find(|(k, _)| k == key) {
            return Arc::clone(retention);
        }
        let retention = Arc::new(Retention::new());
        kept.push((key.clone(), Arc::clone(&retention)));
        retention
    }

    /// The writes `retention` keeps for the store of `key` retried, when it
    /// keeps one and none is being retried: on a task handed to the host's
    /// spawner, through the store observed (so a retry that commits clears
    /// UNWRITABLE), on the host's time and gRPC's connection backoff
    /// (`crate::bus::REJOIN`), until it lands. Decision 14.164; `health.md`
    /// §4.
    /// The start's drive of an App with no bus served
    /// ([`crate::driven`]): the restart read of each store it opens at
    /// start, its bus refusing a receiver failing the start. A failure of
    /// the drive itself is reported, as a call's is.
    async fn drive_at_start(&self, at_start: &[R::Key]) -> Result<(), Misconfigured> {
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

    async fn retry_kept(&self, key: &R::Key, retention: &Arc<Retention>) {
        let Some(spawn) = &self.spawn else {
            return;
        };
        if !retention.start_retry() {
            return;
        }
        let retention = Arc::clone(retention);
        let Ok(store) = self.observed_of(key).await else {
            retention.retry_abandoned();
            return;
        };
        let time = Arc::clone(&self.core.seams.time);
        spawn.spawn(Box::pin(async move {
            retention
                .retry(&store, &*time, crate::bus::REJOIN, None)
                .await;
        }));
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
    async fn lift_at_start(&mut self, keys: &[R::Key], sampled: &Sampled) {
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

    /// Each `component` entry exposed to the host's listener, by name, as
    /// configured ([`AppBuilder::exposed`]); one not here is exposed
    /// `"none"`.
    pub fn exposure(&self) -> &BTreeMap<String, Expose> {
        &self.exposed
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
        let retention = self.retention_of(key);
        let observed = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let store = Retained::new(observed, &retention);
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.handle_any(&store, book, sampled),
        )
        .await;
        self.retry_kept(key, &retention).await;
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
        let retention = self.retention_of(key);
        let observed = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let store = Retained::new(observed, &retention);
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.record_any(&store, book, sampled),
        )
        .await;
        self.retry_kept(key, &retention).await;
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
        let retention = self.retention_of(key);
        let observed = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let store = Retained::new(observed, &retention);
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let stream = book.cover.clone().unwrap_or_default();
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.handle_sync(&store, book, projectors, sampled),
        )
        .await;
        self.retry_kept(key, &retention).await;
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
        let retention = self.retention_of(key);
        let observed = self.observed_of(key).await.map_err(Failure::Kernel)?;
        let store = Retained::new(observed, &retention);
        let kernel = self.kernel_in(key);
        let cursor = self.drive_cursor(key).await;
        let stream = book.cover.clone().unwrap_or_default();
        let answered = off_worker(
            self.core.seams.may_block,
            kernel.record_sync(&store, book, projectors, sampled),
        )
        .await;
        self.retry_kept(key, &retention).await;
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

    /// The exposure seam ([`crate::exposure`]): one request to the host's
    /// listener, which arrived from `arrived`, for the store of `key`.
    /// Handled as [`App::handle_in`] handles a book when its aggregate's
    /// `component` entry is exposed to the arrival, and answered as
    /// `CommandHandlerCoordinatorService.Handle` answers, in core's messages
    /// ([`Answered`]; its listener builds the distributed transport's
    /// `CommandResponse` from it): the addressed stream's events and the
    /// delivery outcome. An aggregate not exposed to
    /// the arrival is refused as an unknown aggregate is
    /// (`Malformed::UnknownAggregate`), the real reason beside it for the
    /// listener's own log ([`Unserved::Hidden`]).
    pub async fn serve_in(
        &self,
        key: &R::Key,
        book: CommandBook,
        arrived: Arrival,
        sampled: &Sampled,
    ) -> Result<Answered, Unserved> {
        let cover = book.cover.clone();
        if let Some(cover) = &cover {
            let expose = self
                .exposed
                .get(&cover.aggregate)
                .copied()
                .unwrap_or_default();
            if !arrived.admitted_by(expose) {
                return Err(Unserved::Hidden {
                    answer: Failure::Kernel(KernelError::Malformed(Malformed::UnknownAggregate {
                        aggregate: cover.aggregate.clone(),
                    })),
                    hidden: NotExposed {
                        aggregate: cover.aggregate.clone(),
                        arrival: arrived,
                        expose,
                    },
                });
            }
        }
        let answer = self
            .handle_in(key, book, sampled)
            .await
            .map_err(Unserved::Failed)?;
        let handled = match answer {
            Answer::Accepted(handled) => handled,
            Answer::Refused(rejected) => {
                return Ok(Answered::Refused(rejected.refusal_object().clone()));
            }
        };
        let events = handled
            .books()
            .into_iter()
            .find(|book| book.cover == cover)
            .unwrap_or(EventBook {
                cover,
                ..EventBook::default()
            });
        Ok(Answered::Accepted {
            events: Some(events),
            delivery: handled.delivery(),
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
        for ticking in watched.into_iter().filter_map(|w| w.ticking) {
            ticking.stopped().await;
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

    /// [`App::serve_in`] the one store.
    pub async fn serve(
        &self,
        book: CommandBook,
        arrived: Arrival,
        sampled: &Sampled,
    ) -> Result<Answered, Unserved> {
        self.serve_in(&(), book, arrived, sampled).await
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

/// Readiness (decision 14.159): each component's second status, beside the
/// host's `grpc.health.v1`, which it never changes: a component is SERVING
/// whatever its readiness, behind included.
impl<R: Stores> App<R>
where
    R::Store: DeadLetterStore,
{
    /// Component `component`'s readiness now, its letters counted in the
    /// store of `key` (`DeadLetterStore::letter_counts`): a bus
    /// subscription's held streams as its bus says
    /// (`Standing::readiness`); no condition says a component is behind
    /// (decision 14.166), and for one the kernel runs inline a stream it
    /// holds at a failure,
    /// its position kept at a trigger it dead-lettered
    /// (`angzarr_ports::held_at_failure`), is DEGRADED and among its held
    /// streams (decision 14.161), as is a stream it holds in the runtime's
    /// memory at a retryable failure it did not retry, which no letter
    /// records ([`Kernel::held_in_memory`]; decision 14.165); either way it
    /// is HALTED while the streams its park marks hold call for its failure
    /// setting's halt ([`Kernel::halted`]; decisions 14.163 and 14.176);
    /// an aggregate's is empty. A served handler's held
    /// streams and its letters are read as one state: a hold is never
    /// answered beside park marks read before it. A projector keeping its
    /// own position first has the letters a crash left unsettled settled
    /// from its position (`Kernel::settle_replays`; decision 14.172), so a
    /// replay it applied keeps it DEGRADED no longer. `None` for a name no
    /// component of the App has.
    pub async fn readiness_in(
        &self,
        key: &R::Key,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        let Some(kind) = self.registry().kind_of(component) else {
            return Ok(None);
        };
        // A receiver of a served bus stands as the bus says; an aggregate,
        // and a receiver of a driven one, as the store and memory say.
        let receiver = kind != angzarr_embedded::v1::ComponentKind::Aggregate;
        let on_bus = (self.bus.as_ref())
            .filter(|_| receiver)
            .map(|bus| (&bus.standing, kind));
        let store = self.opened(key).await?;
        // A replay a self-positioned projector applied before a crash lost
        // its record is settled from its position before its letters are
        // read (decision 14.172; `Kernel::settle_replays`). A failure to
        // settle is the kernel's to log: the letters are read as they are.
        let (kernel, sampled) = (self.kernel_in(key), self.sample());
        let _unsettled = kernel.settle_replays(&store, component, &sampled).await;
        let Some((standing, kind)) = on_bus else {
            let (letters, mut held, halted) = self.halts_in(key, &store, component).await?;
            for stream in self.kernel_in(key).held_in_memory(component) {
                if !held.contains(&stream) {
                    held.push(stream);
                }
            }
            let holds = Holds {
                streams: held,
                halted,
            };
            return Ok(Some(letters.readiness(component, kind, holds)));
        };
        loop {
            // The bus holds a stream only once the park mark its failure
            // wrote has landed: a hold read before the store has its mark
            // in the store's answer. A hold or release landing between
            // the two reads is read again, never answered beside marks
            // read before it (a held stream not yet halted).
            let before = standing.held(component);
            let (letters, _, halted) = self.halts_in(key, &store, component).await?;
            let ready = standing.readiness(component, kind, letters, halted);
            if ready.held_streams == before {
                return Ok(Some(ready));
            }
        }
    }

    /// Component `component`'s letters counted in `store`, the store of
    /// `key`, the streams its letters hold (a parked stream among them),
    /// and so whether its failure setting halts it (decision 14.163).
    async fn halts_in(
        &self,
        key: &R::Key,
        store: &R::Store,
        component: &str,
    ) -> Result<(LetterCount, Vec<Cover>, bool), StoreError> {
        let letters = store.letter_counts().await?.of(component);
        let aggregates = self.registry().catalog().aggregates();
        let held = held_at_failure(store, component, aggregates).await?;
        let halted = self.kernel_in(key).halted(component, held.len());
        Ok((letters, held, halted))
    }

    /// Component `component`'s readiness once it differs from `last`: at
    /// once if it does now, else woken by the next change that may move it
    /// (a bus subscription's standing, a commit of the store of `key`: a
    /// letter kept or removed, or a change of what the runtime's memory of
    /// that store holds: a stream held or released, a halt; decision
    /// 14.165), never by polling. `None` for a name no
    /// component of the App has. What a host streams readiness from.
    pub async fn readiness_change_in(
        &self,
        key: &R::Key,
        component: &str,
        last: &ComponentReadiness,
    ) -> Result<Option<ComponentReadiness>, StoreError>
    where
        R::Store: CommitNotify,
    {
        let store = self.opened(key).await?;
        loop {
            // Armed before the read: a change after it ends the wait.
            let committed = store.next_commit();
            let remembered = self.memory_of(key).changed();
            let standing = self.bus.as_ref().map(|bus| bus.standing.changed());
            let now = self.readiness_in(key, component).await?;
            if now.as_ref() != Some(last) {
                return Ok(now);
            }
            let mut committed = std::pin::pin!(committed);
            let mut remembered = std::pin::pin!(remembered);
            let mut standing = standing.map(Box::pin);
            std::future::poll_fn(|cx| {
                let moved = standing
                    .as_mut()
                    .is_some_and(|wait| wait.as_mut().poll(cx).is_ready())
                    || remembered.as_mut().poll(cx).is_ready();
                match moved || committed.as_mut().poll(cx).is_ready() {
                    true => std::task::Poll::Ready(()),
                    false => std::task::Poll::Pending,
                }
            })
            .await;
        }
    }
}

impl<R: Stores<Key = ()>> App<R>
where
    R::Store: DeadLetterStore,
{
    /// [`App::readiness_in`] its one store.
    pub async fn readiness(
        &self,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        self.readiness_in(&(), component).await
    }

    /// [`App::readiness_change_in`] its one store.
    pub async fn readiness_change(
        &self,
        component: &str,
        last: &ComponentReadiness,
    ) -> Result<Option<ComponentReadiness>, StoreError>
    where
        R::Store: CommitNotify,
    {
        self.readiness_change_in(&(), component, last).await
    }
}

#[cfg(test)]
#[path = "app.test.rs"]
mod tests;

#[cfg(test)]
#[path = "runtime_health.test.rs"]
pub(crate) mod runtime_health_tests;
