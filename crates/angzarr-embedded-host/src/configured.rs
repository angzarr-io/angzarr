//! [`Configured`]: an application's parts from its config, its components held to
//! it, for whoever has the store that it is started on.

use std::num::{NonZeroU16, NonZeroU32};

use angzarr_coordinator::Exposure;
use angzarr_embedded::{
    Catalog, Misconfigured, OnRetryable, Register, Registry, SnapshotPolicy, Time,
};
use angzarr_proto::time::Timestamp;
use angzarr_proto::v1::ComponentKind;
use coded_diagnostic::Report;

use crate::app::{App, AppBuilder};
use crate::config::{
    exposure, on_retryable, snapshot_policy, ComponentConfig, Expose, HostConfig, InProgram,
    SnapshotsConfig,
};
use crate::error::HostError;
use crate::host::{ChildExit, Host};
use crate::stores::Stores;

/// An application's parts its config gives, held to it ([`Configured::of`]):
/// its started host, its registry, who may reach each aggregate, and its
/// kernel's settings. [`Configured::stores`] makes the [`AppBuilder`] of it.
pub struct Configured {
    host: Host,
    registry: Registry,
    exposure: Exposure,
    retry: OnRetryable,
    suspend_after: NonZeroU32,
    dead_letter_after_crashes: u32,
    /// Of the entries that say it.
    streams_at_once: Vec<(String, NonZeroU16)>,
    /// Of the entries that say it.
    handle_from: Vec<(String, Timestamp)>,
    snapshots: SnapshotPolicy,
    wedged_write_factor: u32,
    /// What the config says is in the program: it is there when the application starts.
    in_program: Vec<String>,
}

impl Configured {
    /// The parts of the application `config` describes, held to it, from
    /// `host`, started of `config` ([`Host::launcher`]),
    /// and `components`, the in-process ones (a
    /// registration it refuses is [`HostError::Register`]): the in-process
    /// ones registered, then the host's remote ones by kind, then the upcasters
    /// that were launched. One in process that `config` does not list is
    /// [`HostError::NotListed`], but for a reactor, and an `expose` on what is no aggregate
    /// [`HostError::NotExposable`]; an entry of what is not there is told
    /// as the application starts ([`HostError::NotRegistered`]), for a package may bring it
    /// until then ([`Configured::registry`]); [`contained`] tells what can be known before
    /// `host` is started. The kernel's settings are the config's
    /// (`retry`, `store.snapshots`, and each entry's `streams_at_once` and `handle_from`). On a refusal the host's children are
    /// stopped. The store is the caller's: [`Configured::stores`].
    pub async fn of(
        config: &HostConfig,
        host: Host,
        components: impl Register,
    ) -> Result<Configured, HostError> {
        match registered(config, &host, components) {
            Ok(registry) => Ok(Configured {
                host,
                exposure: exposure(config, registry.catalog()),
                registry,
                retry: on_retryable(&config.retry),
                suspend_after: config.retry.suspend_after,
                dead_letter_after_crashes: config.retry.dead_letter_after_crashes,
                streams_at_once: (config.components.iter())
                    .filter_map(|(name, entry)| Some((name.clone(), entry.streams_at_once?)))
                    .collect(),
                handle_from: (config.components.iter())
                    .filter_map(|(name, entry)| Some((name.clone(), entry.handle_from?)))
                    .collect(),
                snapshots: snapshot_policy(&config.store.snapshots),
                wedged_write_factor: config.store.wedged_write_factor,
                in_program: (config.components.iter())
                    .filter(|(_, entry)| entry.launch.is_none())
                    .map(|(name, _)| name.clone())
                    .collect(),
            }),
            Err(error) => Err(stopped(host, error).await),
        }
    }

    /// The application of these parts, its streams kept in `stores`, on
    /// `time`, the host's ([`App::builder`]), every other setting the
    /// builder's default until set, and the host's spawner still to be given ([`AppBuilder::spawn_on`]).
    pub fn stores<R: Stores>(self, stores: R, time: impl Time + 'static) -> AppBuilder<R> {
        let app = App::builder(stores, self.registry, time)
            .host(self.host)
            .exposed(self.exposure)
            .on_retryable(self.retry)
            .suspend_after(self.suspend_after.get())
            .dead_letter_after_crashes(self.dead_letter_after_crashes)
            .snapshot_policy(self.snapshots)
            .wedged_write_factor(self.wedged_write_factor)
            .in_program(self.in_program);
        let given = self.streams_at_once.into_iter();
        let app = given.fold(app, |app, (component, streams)| {
            app.component_streams_at_once(component, streams.get())
        });
        let given = self.handle_from.into_iter();
        given.fold(app, |app, (component, start)| {
            app.component_handles_from(component, start)
        })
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
    pub fn snapshots(mut self, snapshots: &SnapshotsConfig) -> Configured {
        self.snapshots = snapshot_policy(snapshots);
        self
    }

    /// What it registers, for a package that is added once its store is there. What is added
    /// need not be listed, and may be; nobody outside reaches it, whatever its entry says.
    /// A policy that names what is missing is told at the start.
    pub fn registry(&mut self) -> &mut Registry {
        &mut self.registry
    }

    /// Its host's children stopped ([`Host::shutdown`]), for a caller
    /// that cannot go on to start the application (its store would not
    /// open).
    pub async fn shutdown(self) -> Vec<(String, ChildExit)> {
        self.host.shutdown().await
    }
}

/// The components that `catalog` lists, as a config would: its aggregates' first, then its
/// policies, its projectors and its reactors. A reactor may go unlisted, and
/// is among them all the same.
pub fn in_program(catalog: &Catalog) -> InProgram {
    let aggregates: Vec<String> = catalog.aggregates().map(str::to_string).collect();
    let owners = (aggregates.iter()).filter_map(|aggregate| catalog.component_name(aggregate));
    let readers = (catalog.policy_names())
        .chain(catalog.projector_names())
        .chain(catalog.reactor_names());
    InProgram {
        components: owners.chain(readers.map(str::to_string)).collect(),
        aggregates: Some(aggregates),
    }
}

/// Holds `registry`, what an application's program has registered itself, to `config`, before
/// a child is started or a store opened ([`HostError::NotListed`],
/// [`HostError::NotExposable`], and [`HostError::LaunchedToo`] for what the program has and
/// an entry launches). An entry without a `launch` that names nothing in it is
/// refused ([`HostError::NotRegistered`]), unless packages are still to come, `with_packages`:
/// it may be one's then, but not with an `expose`, which would open nothing
/// ([`HostError::ExposedByPackage`]).
pub fn contained(
    config: &HostConfig,
    registry: &Registry,
    with_packages: bool,
) -> Result<(), HostError> {
    not_twice(config, registry)?;
    held(config, registry)?;
    let mut elsewhere = (config.components.iter())
        .filter(|(name, entry)| entry.launch.is_none() && registry.kind_of(name).is_none());
    let wrong = elsewhere.find(|(_, entry)| !with_packages || exposes(entry));
    match wrong {
        Some((name, _)) if with_packages => Err(HostError::ExposedByPackage {
            aggregate: name.clone(),
        }),
        Some((name, _)) => Err(HostError::NotRegistered {
            aggregate: name.clone(),
        }),
        None => Ok(()),
    }
}

/// Refuses what `registry`, of the program's own components, has and an entry of `config`
/// launches too ([`HostError::LaunchedToo`]).
fn not_twice(config: &HostConfig, registry: &Registry) -> Result<(), HostError> {
    let launched = config.components.iter();
    let mut launched = launched.filter(|(_, entry)| entry.launch.is_some());
    match launched.find(|(name, _)| registry.kind_of(name).is_some()) {
        Some((name, _)) => Err(HostError::LaunchedToo {
            aggregate: name.clone(),
            upcaster: false,
        }),
        None => one_upcaster(config, registry),
    }
}

/// Refuses an entry of `config` with an `upcaster` where `registry` has one of the
/// component's in process.
fn one_upcaster(config: &HostConfig, registry: &Registry) -> Result<(), HostError> {
    let mut upcast = (config.components.iter()).filter(|(_, entry)| entry.upcaster.is_some());
    match upcast.find(|(name, _)| registry.catalog().upcasts_itself(name)) {
        Some((name, _)) => Err(HostError::LaunchedToo {
            aggregate: name.clone(),
            upcaster: true,
        }),
        None => Ok(()),
    }
}

/// Whether `entry` says that its component is reached from outside.
fn exposes(entry: &ComponentConfig) -> bool {
    entry.expose.unwrap_or_default() != Expose::None
}

/// Refuses the first component of `registry` that `config` does not list
/// ([`HostError::NotListed`]), but for a reactor, and an `expose` on what `registry` has as
/// no aggregate ([`HostError::NotExposable`]).
fn held(config: &HostConfig, registry: &Registry) -> Result<(), HostError> {
    let kind = |name: &str| registry.kind_of(name).unwrap_or_default();
    let unlisted =
        |name: &String| config.component(name).is_none() && kind(name) != ComponentKind::Reactor;
    let mut registered = in_program(registry.catalog()).components.into_iter();
    if let Some(aggregate) = registered.find(unlisted) {
        let kind = kind(&aggregate).as_str_name().to_string();
        return Err(HostError::NotListed { aggregate, kind });
    }
    let exposed = (config.components.iter())
        .filter(|(_, entry)| exposes(entry))
        .filter_map(|(name, _)| Some((name, registry.kind_of(name)?)));
    let mut wrong = exposed.filter(|(_, kind)| *kind != ComponentKind::Aggregate);
    match wrong.next() {
        Some((name, kind)) => Err(HostError::NotExposable {
            aggregate: name.clone(),
            kind: kind.as_str_name().to_string(),
        }),
        None => Ok(()),
    }
}

/// `error`, once `host`'s children are stopped.
async fn stopped(host: Host, error: HostError) -> HostError {
    host.shutdown().await;
    error
}

/// The registry of `config`'s application: `components` and `host`'s remote components,
/// held to the config.
fn registered(
    config: &HostConfig,
    host: &Host,
    components: impl Register,
) -> Result<Registry, HostError> {
    let mut registry = Registry::with_more_to_come();
    let refused = |e: Misconfigured| HostError::Register {
        cause: Report::of(&e),
    };
    registry.with(components).map_err(refused)?;
    not_twice(config, &registry)?;
    host.register_components(&mut registry).map_err(refused)?;
    registry.complete().map_err(refused)?;
    // Whose aggregate a launched component owns is known only now.
    one_upcaster(config, &registry)?;
    host.register_upcasters(&mut registry).map_err(refused)?;
    held(config, &registry)?;
    Ok(registry)
}

#[cfg(test)]
#[path = "configured.test.rs"]
mod tests;
