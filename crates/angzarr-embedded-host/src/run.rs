//! [`run`]: an application from its config, what the CLI's generated
//! `main.rs` calls: the config read, its components launched and held to
//! it ([`App::from_config`]), and its SQLite store opened.

use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use angzarr_coordinator::Exposure;
use angzarr_embedded::{
    Catalog, KernelError, Misconfigured, OnRetryable, Register, Registry, SnapshotPolicy, Spawn,
    StoreError, Time, TimeLimit,
};
use angzarr_store_sqlite::{SqliteConnections, SqliteStore};
use coded_diagnostic::Report;
use file_system::Fs;

use crate::app::{App, AppBuilder, Shutdown};
use crate::config::{exposure, on_retryable, snapshot_policy, HostConfig, InProgram, Languages};
use crate::error::HostError;
use crate::host::{ChildExit, Host};
use crate::stores::Stores;

/// Runs the application the config at `config` describes: reads it
/// (`angzarr.yaml`, strictly: [`crate::config::parse`]), starts its remote
/// components ([`Host::start`], their sockets in the directory the config
/// names, else in `socket_dir`, the one the application's host chooses: this
/// crate reads no environment and knows no default for it), each file it
/// touches on `fs`, the host's filesystem, which it has no default for either:
/// the config, the store's backup before a migration, its children's socket
/// files; and SQLite opens the store, and a child serves, where `fs` places
/// them ([`Fs::real_path`]). It registers them by kind, then `components`, the
/// in-process ones, (a registration it refuses is
/// [`HostError::Register`]), holding what it registers to the in-process
/// `component` entries, by name and kind (one listed and not registered,
/// [`HostError::NotRegistered`]; one registered and not listed,
/// [`HostError::NotListed`]), opens its store (SQLite, `store`; a relative
/// `store.path`, as the default `angzarr.db` is, is in the config's folder,
/// whatever the working directory is) on the
/// caller's runtime, and starts the [`App`] on it ([`AppBuilder::start`]:
/// resuming the policy work the store still owes) before it returns. Every task
/// it starts (the config's read, its children's supervisors and their output's
/// copies) is handed to `spawn`, the host's spawner ([`crate::TokioSpawn`] on a
/// `#[tokio::main]`'s runtime): the host's executor, never one of its own.
/// Everything waits on `time`, the host's, and is recorded at its instant
/// ([`crate::TokioTime`] for the system's clock): its children's supervision,
/// the name of the store's backup, the [`App`]. The
/// SQLite store's connections are sqlx's, each with its own worker thread. The
/// [`App`] is how the application sends commands and reads its streams;
/// dropping it tells the children to stop. Its kernel's settings are the
/// config's: `policy`, `retry` and `store.snapshots`. On any refusal the
/// children started are stopped again. Its components' languages are the
/// built-in ones ([`Languages::builtin`]); [`run_with_languages`] loads more,
/// and [`run_with`] runs a config already in hand.
pub async fn run(
    config: impl AsRef<Path>,
    socket_dir: impl Into<PathBuf>,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    time: impl Time + 'static,
    components: impl Register,
) -> Result<RunApp, HostError> {
    run_with_languages(
        config,
        socket_dir,
        Languages::builtin(),
        fs,
        spawn,
        time,
        components,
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
    time: impl Time + 'static,
    components: impl Register,
) -> Result<RunApp, HostError> {
    let path = config.as_ref().to_path_buf();
    let reading = Arc::clone(&fs);
    let config = blocking(&*spawn, move || crate::config::read(&*reading, &path)).await??;
    run_with(config, socket_dir, languages, fs, spawn, time, components).await
}

/// [`run_with_languages`] on `config`, a config already in hand rather
/// than a file: built in code, or read by the caller
/// ([`crate::config::read`]), its relative paths `fs`'s working directory's
/// unless it was read from a file. Its children's sockets go in the directory
/// `config` names (`supervision.socket_dir`), else in `socket_dir`
/// ([`Host::launcher`]). Its host and the App are given `spawn`, the
/// host's spawner, and `time`, the host's time, its host's other settings
/// its defaults, and its store is opened after the config's checks pass
/// ([`App::from_config`]): a host that brings its own store or children's
/// output calls those itself.
/// `run` is the host of the store it opens, so the [`RunApp`]'s shutdown
/// closes it after the App's, and a refused start closes it before the
/// refusal returns.
pub async fn run_with(
    config: HostConfig,
    socket_dir: impl Into<PathBuf>,
    languages: Languages,
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    time: impl Time + 'static,
    components: impl Register,
) -> Result<RunApp, HostError> {
    let time: Arc<dyn Time> = Arc::new(time);
    let host = Host::launcher(
        config.clone(),
        socket_dir,
        Arc::clone(&fs),
        Arc::clone(&time),
    )
    .languages(languages.clone())
    .spawn_on(spawn.clone())
    .start()
    .await?;
    let configured = App::from_config(&config, &languages, host, components).await?;
    let opened = match config.store.in_memory {
        true => angzarr_store_sqlite::connect::in_memory(&Default::default()).await,
        false => open_store(&config.store.path, fs, Arc::clone(&time)).await,
    }
    .map(SqliteStore::over);
    let store = match opened {
        Ok(store) => store,
        Err(e) => {
            let name = match config.store.in_memory {
                true => "memory".to_string(),
                false => config.store.path.display().to_string(),
            };
            let error = HostError::Store {
                store: name,
                cause: Report::of(&KernelError::Store(e)),
            };
            configured.shutdown().await;
            return Err(error);
        }
    };
    // Named in its readiness by the file it is (decision 14.164): the
    // store's own name.
    let store = Arc::new(store);
    let builder = configured.stores(Arc::clone(&store), time).spawn_on(spawn);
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
    pub async fn shutdown(&self, within: impl Into<TimeLimit>) -> Shutdown {
        let mut shutdown = self.app.shutdown(within).await;
        let closed = self.store.close().await;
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
/// its started host, its registry, who may reach each aggregate, and its
/// kernel's settings. [`Configured::stores`] makes the [`AppBuilder`] of it.
pub struct Configured {
    host: Host,
    registry: Registry,
    exposure: Exposure,
    retry: OnRetryable,
    suspend_after: NonZeroU32,
    snapshots: SnapshotPolicy,
    wedged_write_factor: u32,
}

impl Configured {
    /// The application of these parts, its streams kept in `stores`, on
    /// `time`, the host's ([`App::builder`]), every other setting the
    /// builder's default until set, and the host's spawner still to be given ([`AppBuilder::spawn_on`]).
    pub fn stores<R: Stores>(self, stores: R, time: impl Time + 'static) -> AppBuilder<R> {
        App::builder(stores, self.registry, time)
            .host(self.host)
            .exposed(self.exposure)
            .on_retryable(self.retry)
            .suspend_after(self.suspend_after.get())
            .snapshot_policy(self.snapshots)
            .wedged_write_factor(self.wedged_write_factor)
    }

    /// Its aggregates, by name: those that a setting of one may be of
    /// ([`InProgram::aggregates`]).
    pub fn aggregates(&self) -> Vec<String> {
        self.registry
            .catalog()
            .aggregates()
            .map(str::to_string)
            .collect()
    }

    /// Its snapshots stored as `snapshots` says, in place of what its config did: for a
    /// caller that read the config again, with its aggregates known.
    pub fn snapshots(mut self, snapshots: &crate::config::SnapshotsConfig) -> Configured {
        self.snapshots = snapshot_policy(snapshots);
        self
    }

    /// Its host's children stopped ([`Host::shutdown`]), for a caller
    /// that cannot go on to start the application (its store would not
    /// open).
    pub async fn shutdown(self) -> Vec<(String, ChildExit)> {
        self.host.shutdown().await
    }
}

/// The settings `run` opens its store at `path` with: the store's
/// defaults, its backup before a migration named by `time`, the host's, and
/// made on `fs`, the host's filesystem, beside
/// the store there. Its directory is named, not `Backup::Beside`, which is
/// beside the file SQLite opens: where `fs` places it, a path of the disk's
/// and not one of `fs`'s.
fn store_settings(
    path: &Path,
    fs: Arc<dyn Fs>,
    time: Arc<dyn Time>,
) -> angzarr_store_sqlite::connect::Settings {
    use angzarr_store_sqlite::connect::{Backer, Backup, Settings};
    Settings {
        backups: Backup::Into(path.parent().unwrap_or(path).to_path_buf()),
        backer: Some(Backer { time, fs }),
        ..Settings::default()
    }
}

/// The connections to the SQLite store at `path` on `fs`, the host's
/// filesystem, which SQLite opens where `fs` places it, on the host's `time`.
async fn open_store(
    path: &Path,
    fs: Arc<dyn Fs>,
    time: Arc<dyn Time>,
) -> Result<SqliteConnections, StoreError> {
    let real = angzarr_store_sqlite::connect::placed(&*fs, path)?;
    angzarr_store_sqlite::connect::to_write(&real, &store_settings(path, fs, time)).await
}

/// What a registry holds by name: its aggregates' components, policies and
/// projectors.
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

/// The components that `catalog` lists, as a config would.
pub fn in_program(catalog: &Catalog) -> InProgram {
    use crate::config::ComponentKindConfig as Kind;
    let registered = Registered::of(catalog);
    let of = |names: BTreeSet<String>, kind: Kind| names.into_iter().map(move |name| (name, kind));
    InProgram {
        components: of(registered.aggregates, Kind::Aggregate)
            .chain(of(registered.policies, Kind::Policy))
            .chain(of(registered.projectors, Kind::Projector))
            .collect(),
        aggregates: Some(catalog.aggregates().map(str::to_string).collect()),
    }
}

/// The config's in-process components held to what was
/// registered in process, `local` (the registry's aggregates, policies and
/// projectors the host did not register), each by its component's name
/// (decision 14.87) and kind: a listed
/// one registered of no such kind and name is [`HostError::NotRegistered`]
/// (an upcaster's `upcasts` no aggregate registered at all,
/// [`HostError::UpcastsUnregistered`]), in the config's order; then one
/// registered that no in-process `component` entry of its kind lists is
/// [`HostError::NotListed`], aggregates first, then policies, then
/// projectors.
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
                kind: crate::error::component_kind(kind).to_string(),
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
    let mut work = crate::spawn::spawned(spawn, async move { work() });
    work.ended().await.ok_or(HostError::RuntimeGone)
}

/// `error`, once `host`'s children are stopped.
async fn stopped(host: Host, error: HostError) -> HostError {
    host.shutdown().await;
    error
}

impl App {
    /// The parts of the application `config` describes, held to it, from
    /// `host`, started of `config` in `languages` ([`Host::launcher`]),
    /// and `components`, the in-process ones (a
    /// registration it refuses is [`HostError::Register`]): the host's
    /// remote components registered by kind, then the in-process ones,
    /// held to the in-process `component` entries by name and kind (one
    /// listed and not registered, [`HostError::NotRegistered`]; one
    /// registered and not listed, [`HostError::NotListed`]); the kernel's settings the config's
    /// (`retry` and `store.snapshots`). On a refusal the host's children are
    /// stopped. The store is the caller's: [`Configured::stores`].
    pub async fn from_config(
        config: &HostConfig,
        languages: &Languages,
        host: Host,
        components: impl Register,
    ) -> Result<Configured, HostError> {
        match registered(config, languages, &host, components) {
            Ok(registry) => Ok(Configured {
                host,
                exposure: exposure(config, registry.catalog()),
                registry,
                retry: on_retryable(&config.retry),
                suspend_after: config.retry.suspend_after,
                snapshots: snapshot_policy(&config.store.snapshots),
                wedged_write_factor: config.store.wedged_write_factor,
            }),
            Err(error) => Err(stopped(host, error).await),
        }
    }
}

/// The registry of `config`'s application: `host`'s remote components and
/// `components`, held to the config.
fn registered(
    config: &HostConfig,
    languages: &Languages,
    host: &Host,
    components: impl Register,
) -> Result<Registry, HostError> {
    let mut registry = Registry::new();
    let refused = |e: Misconfigured| HostError::Register {
        cause: Report::of(&e),
    };
    host.register(&mut registry).map_err(refused)?;
    let hosted = Registered::of(registry.catalog());
    registry.with(components).map_err(refused)?;
    let local = Registered::of(registry.catalog()).since(&hosted);
    listed(config, languages, &local, registry.catalog())?;
    Ok(registry)
}

#[cfg(test)]
#[path = "run.test.rs"]
mod tests;
