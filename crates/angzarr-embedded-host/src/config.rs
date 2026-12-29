//! The host's config: its schema, `angzarr.yaml`, is
//! angzarr-embedded-host-config's, re-exported here ([`HostConfig`] and its
//! children, its [`loader`]), and read
//! strictly ([`parse`]): a config that does not load is refused as
//! [`HostError::ConfigInvalid`], its cause the reader's error naming the
//! key path where it goes wrong. What the schema cannot know is here: the
//! languages the running application loads.
//!
//! `language` is a closed set, populated by the languages loaded
//! ([`Languages`]): the built-in Rust (in process) and Python (a child,
//! `uv run --locked`), and any the application loads before it starts
//! ([`crate::Configured::of`]); one not loaded is refused with its key
//! path and the languages loaded ([`HostError::UnknownLanguage`]). A loaded
//! language with no default launch command needs each component's
//! `launch`.
//!
//! A component's language picks where it runs and its default launch
//! command, and nothing else: the host speaks one protocol to every child
//! (readiness by gRPC health on a Unix socket, then gRPC there), so a language is loaded
//! with no more than its name ([`Language::child`]) and, if it has one, its
//! default launch ([`Language::launched_by`]).
//!
//! A child's descriptor must agree with its `kind`
//! ([`HostError::KindMismatch`]); a sidecar has none, and is up while its
//! health reports SERVING. An in-process component (Rust, no `launch`) is
//! registered by the application's `register`, and
//! [`Configured::of`](crate::Configured::of) holds the two to each other: one listed that `register` did not
//! register ([`HostError::NotRegistered`]), and one registered that no
//! `component` entry lists ([`HostError::NotListed`]), are refused, by name
//! and kind; an in-process upcaster's `upcasts` is an aggregate registered
//! here.

use angzarr_coordinator::{Exposure, Reach};
use angzarr_embedded::{Catalog, OnRetryable, SignedDuration, SnapshotPolicy, Spawn, TimeLimit};
pub use angzarr_embedded_host_config::{
    loader, stamped, AggregateSnapshots, ComponentConfig, ComponentKindConfig, Expose, Fraction,
    HostConfig, Language, Languages, Launch, Multiplier, Placement, RetryConfig, SnapshotsConfig,
    StoreConfig, Supervision, Unplaced, CURRENT, FILE_NAME, IN_PROCESS_LANGUAGE, KEY, KIND,
};
use coded_diagnostic::Report;
use file_system::Fs;
use std::path::PathBuf;
use std::sync::Arc;

use crate::error::HostError;

/// `text`, a config's YAML, read strictly through the [`loader`]: one that
/// does not load is refused as [`HostError::ConfigInvalid`], naming `path`
/// and, as its cause, the reader's error (its code, the source, and for a
/// decode the key path: `component[1].kind`, `retry.retries`). A text has no
/// folder: a relative path in it is the working directory's until the caller
/// places it
/// ([`HostConfig::in_folder`]). A config in a file is [`read`], which does.
pub fn parse(text: &str, path: &str) -> Result<HostConfig, HostError> {
    let invalid = |cause: Report| HostError::ConfigInvalid {
        path: path.to_string(),
        cause,
    };
    let config = HostConfig::from_yaml(text, path).map_err(|error| invalid(Report::of(&error)))?;
    let factor = config.store.wedged_write_factor;
    if factor < angzarr_embedded::LEAST_WEDGED_WRITE_FACTOR {
        return Err(invalid(Report::of(&WedgedWriteFactorTooSmall { factor })));
    }
    Ok(config)
}

/// A config's `store.wedged_write_factor` below 2 (decision 14.164;
/// angzarr-project's `health.md` §4): a writer waiting its whole lock wait
/// once could be taken for a wedge. The cause of the config's
/// [`HostError::ConfigInvalid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WedgedWriteFactorTooSmall {
    /// The factor the config gave.
    pub factor: u32,
}

impl std::fmt::Display for WedgedWriteFactorTooSmall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for WedgedWriteFactorTooSmall {}

impl coded_diagnostic::Diagnostic for WedgedWriteFactorTooSmall {
    fn code(&self) -> &str {
        coded_diagnostic::code!("wedged-write-factor-too-small")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![
            ("key_path", "store.wedged_write_factor".into()),
            ("factor", u64::from(self.factor).into()),
            (
                "least",
                u64::from(angzarr_embedded::LEAST_WEDGED_WRITE_FACTOR).into(),
            ),
        ]
    }
}

/// One value of every error this module defines, for the catalog parity
/// test.
pub(crate) fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    vec![Box::new(WedgedWriteFactorTooSmall { factor: 1 })]
}

/// The config file at `path`, read strictly ([`parse`]) on `fs`, the
/// host's filesystem: refused as [`HostError::ConfigUnreadable`] when it
/// cannot be read. Its relative paths are taken from its folder
/// ([`HostConfig::in_folder`]).
pub fn read(fs: &dyn Fs, path: &std::path::Path) -> Result<HostConfig, HostError> {
    let unreadable = |e: std::io::Error| HostError::ConfigUnreadable {
        path: path.display().to_string(),
        kind: format!("{:?}", e.kind()),
        ext_err_txt: e.to_string(),
    };
    let text = fs.read_to_string(path).map_err(unreadable)?;
    let config = parse(&text, &path.display().to_string())?;
    // A path with no parent names no file, and was not read.
    let folder = path.parent().unwrap_or(path);
    // A child is started by the system, which places a path itself.
    let on_disk = fs.real_path(folder).map_err(unreadable)?;
    Ok(config.in_folder(folder, &on_disk))
}

/// [`read`], which blocks, on a task handed to `spawn`, the host's spawner, whose
/// executor it blocks while it runs. A panic in it is the caller's; dropped by the
/// host's executor before it ends, it is [`HostError::RuntimeGone`].
pub async fn read_on(
    spawn: &dyn Spawn,
    fs: Arc<dyn Fs>,
    path: PathBuf,
) -> Result<HostConfig, HostError> {
    let mut read = crate::spawn::spawned(spawn, async move { read(&*fs, &path) });
    read.ended().await.ok_or(HostError::RuntimeGone)?
}

/// Who may reach each aggregate of `catalog` from outside: as far as the
/// `expose` of the entry that names the component which owns it. A caller asks
/// for an aggregate and an entry gives a component's name, so this is the one
/// place that goes from one to the other. An aggregate whose component no entry
/// names is exposed to nobody, and an entry whose component `catalog` lacks
/// exposes nothing.
pub fn exposure(config: &HostConfig, catalog: &Catalog) -> Exposure {
    Exposure::new(catalog.aggregates().filter_map(|aggregate| {
        let owner = catalog.component_name(aggregate)?;
        let mut entries = config.components.iter();
        let entry =
            entries.find(|c| c.kind == ComponentKindConfig::Aggregate && c.name == owner)?;
        let reach = match entry.expose {
            Expose::None => Reach::None,
            Expose::Loopback => Reach::Loopback,
            Expose::Ip => Reach::Ip,
        };
        Some((aggregate, reach))
    }))
}

/// `ms` milliseconds.
pub(crate) fn signed(ms: u64) -> SignedDuration {
    TimeLimit::from(std::time::Duration::from_millis(ms)).into()
}

/// `retry` as the kernel's [`OnRetryable`].
pub fn on_retryable(retry: &RetryConfig) -> OnRetryable {
    OnRetryable {
        max_retries: retry.max_retries,
        max_race_runs: retry.max_race_runs,
        backoff: angzarr_embedded::Backoff {
            initial: signed(retry.initial_backoff_ms),
            multiplier: retry.multiplier,
            max: signed(retry.max_backoff_ms),
            jitter: retry.jitter,
        },
    }
}

/// `store.snapshots` as the kernel's [`SnapshotPolicy`]: its `every` for
/// every aggregate, and each aggregate's own in its place.
pub fn snapshot_policy(snapshots: &SnapshotsConfig) -> SnapshotPolicy {
    snapshots.aggregate.iter().fold(
        SnapshotPolicy::every(snapshots.every),
        |policy, (aggregate, own)| policy.aggregate(aggregate.clone(), own.every),
    )
}

/// Whether every component of `config` is in one of `languages`: the first
/// that is not is refused as [`HostError::UnknownLanguage`], naming the
/// component and the languages loaded.
pub(crate) fn languages_known(languages: &Languages, config: &HostConfig) -> Result<(), HostError> {
    (config.components.iter())
        .try_for_each(|component| language_of(languages, component).map(|_| ()))
}

/// Where `component` runs, by its language of `languages`
/// ([`Language::placement`]).
pub(crate) fn placement(
    languages: &Languages,
    component: &ComponentConfig,
) -> Result<Placement, HostError> {
    language_of(languages, component)?
        .placement(component)
        .map_err(|unplaced| match unplaced {
            Unplaced::NoLaunch => HostError::NoLaunch {
                aggregate: component.name.clone(),
                language: component.language.clone(),
            },
            Unplaced::EmptyLaunch => HostError::EmptyLaunch {
                aggregate: component.name.clone(),
            },
        })
}

/// The language `component` is written in, of `languages`.
fn language_of<'a>(
    languages: &'a Languages,
    component: &ComponentConfig,
) -> Result<&'a Language, HostError> {
    languages
        .get(&component.language)
        .ok_or_else(|| HostError::UnknownLanguage {
            component: component.name.clone(),
            language: component.language.clone(),
            loaded: languages.names().collect::<Vec<_>>().join(","),
        })
}

#[cfg(test)]
#[path = "config.test.rs"]
mod tests;
