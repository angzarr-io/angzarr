//! [`Configured`]: an application's parts from its config, its components held to
//! it, for whoever has the store that it is started on.

use std::collections::BTreeSet;
use std::num::{NonZeroU16, NonZeroU32};

use angzarr_coordinator::Exposure;
use angzarr_embedded::{
    Catalog, Misconfigured, OnRetryable, Register, Registry, SnapshotPolicy, Time,
};
use coded_diagnostic::Report;

use crate::app::{App, AppBuilder};
use crate::config::{
    exposure, on_retryable, snapshot_policy, HostConfig, InProgram, Languages, SnapshotsConfig,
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
    snapshots: SnapshotPolicy,
    wedged_write_factor: u32,
}

impl Configured {
    /// The parts of the application `config` describes, held to it, from
    /// `host`, started of `config` in `languages` ([`Host::launcher`]),
    /// and `components`, the in-process ones (a
    /// registration it refuses is [`HostError::Register`]): the host's
    /// remote components registered by kind, then the in-process ones,
    /// held to the in-process `component` entries by name and kind (one
    /// listed and not registered, [`HostError::NotRegistered`]; one
    /// registered and not listed, [`HostError::NotListed`]); the kernel's settings the config's
    /// (`retry`, `store.snapshots` and each entry's `streams_at_once`). On a refusal the host's children are
    /// stopped. The store is the caller's: [`Configured::stores`].
    pub async fn of(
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
                dead_letter_after_crashes: config.retry.dead_letter_after_crashes,
                streams_at_once: (config.components.iter())
                    .filter_map(|one| Some((one.name.clone(), one.streams_at_once?)))
                    .collect(),
                snapshots: snapshot_policy(&config.store.snapshots),
                wedged_write_factor: config.store.wedged_write_factor,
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
            .wedged_write_factor(self.wedged_write_factor);
        let given = self.streams_at_once.into_iter();
        given.fold(app, |app, (component, streams)| {
            app.component_streams_at_once(component, streams.get())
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

    /// What it registers, for a package that is added once its store is there: the listing
    /// of the config is behind it, so what is added need not be listed, and nobody
    /// outside reaches it. A policy that names what is missing is told at the start.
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

/// What a registry holds by name: its aggregates' components, policies,
/// projectors and reactors.
#[derive(Default)]
struct Registered {
    aggregates: BTreeSet<String>,
    policies: BTreeSet<String>,
    projectors: BTreeSet<String>,
    reactors: BTreeSet<String>,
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
            reactors: names(&mut catalog.reactor_names()),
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
            reactors: new(self.reactors, &before.reactors),
        }
    }
}

/// The components that `catalog` lists, as a config would. A reactor may go unlisted, and
/// is among them all the same.
pub fn in_program(catalog: &Catalog) -> InProgram {
    use crate::config::ComponentKindConfig as Kind;
    let registered = Registered::of(catalog);
    let of = |names: BTreeSet<String>, kind: Kind| names.into_iter().map(move |name| (name, kind));
    InProgram {
        components: of(registered.aggregates, Kind::Aggregate)
            .chain(of(registered.policies, Kind::Policy))
            .chain(of(registered.projectors, Kind::Projector))
            .chain(of(registered.reactors, Kind::Reactor))
            .collect(),
        aggregates: Some(catalog.aggregates().map(str::to_string).collect()),
    }
}

/// The config's in-process components held to what was
/// registered in process, `local` (the registry's aggregates, policies,
/// projectors and reactors the host did not register), each by its component's name
/// (decision 14.87) and kind: a listed
/// one registered of no such kind and name is [`HostError::NotRegistered`]
/// (an upcaster's `upcasts` no aggregate registered at all,
/// [`HostError::UpcastsUnregistered`]), in the config's order; then one
/// registered that no in-process `component` entry of its kind lists is
/// [`HostError::NotListed`], aggregates first, then policies, then
/// projectors: a reactor may go unlisted.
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
            Kind::Reactor => local.reactors.contains(&component.name),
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

/// `error`, once `host`'s children are stopped.
async fn stopped(host: Host, error: HostError) -> HostError {
    host.shutdown().await;
    error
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
#[path = "configured.test.rs"]
mod tests;
