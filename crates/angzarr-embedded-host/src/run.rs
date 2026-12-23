//! [`run`]: an application from its config, what the CLI's generated
//! `main.rs` calls: the config read, its components launched and held to
//! it ([`App::from_config`]), and its SQLite store opened.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use angzarr_embedded::{
    Catalog, FailureSetting, HandlerFailures, KernelError, Misconfigured, OnRetryable, Registry,
    SnapshotPolicy, Spawn, StoreError,
};
use angzarr_proto::v1::ComponentKind;
use angzarr_store_sqlite::{SqliteConnections, SqliteStore};
use coded_diagnostic::Report;
use file_system::Fs;

use crate::app::{App, AppBuilder, Shutdown};
use crate::config::{
    handler_failures, on_retryable, snapshot_policy, Expose, HostConfig, Languages,
};
use crate::error::HostError;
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

/// `error`, once `host`'s children are stopped.
async fn stopped(host: Host, error: HostError) -> HostError {
    host.shutdown().await;
    error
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

#[cfg(test)]
#[path = "run.test.rs"]
mod tests;
