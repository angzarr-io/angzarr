//! The host's config: its schema, `angzarr.yaml`, is
//! angzarr-embedded-host-config's, re-exported here ([`HostConfig`] and its
//! children, the versioned [`loader`] and its [`FIXTURES`]), and read
//! strictly ([`parse`]): a config that does not load is refused as
//! [`HostError::ConfigInvalid`], its cause the reader's error naming the
//! key path where it goes wrong. What the schema cannot know is here: the
//! languages the running application loads.
//!
//! `language` is a closed set, populated by the languages loaded
//! ([`Languages`]): the built-in Rust (in process) and Python (a child,
//! `uv run --locked`), and any the application loads before it starts
//! ([`crate::run_with_languages`]); one not loaded is refused with its key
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
//! registered by the application's `register`, and [`run`](crate::run)
//! holds the two to each other: one listed that `register` did not
//! register ([`HostError::NotRegistered`]), and one registered that no
//! `component` entry lists ([`HostError::NotListed`]), are refused, by name
//! and kind; an in-process upcaster's `upcasts` is an aggregate registered
//! here.

use angzarr_coordinator::{Exposure, Reach};
use angzarr_embedded::{
    FailureSetting, HandlerFailures, OnHandlerFailure, OnRetryable, SnapshotPolicy,
};
pub use angzarr_embedded_host_config::{
    loader, stamped, AggregateSnapshots, ComponentConfig, ComponentKindConfig, Expose, Fraction,
    HandlersConfig, HostConfig, Language, Languages, Launch, Multiplier, OnFailure, Placement,
    RetryConfig, SnapshotsConfig, StoreConfig, Supervision, Unplaced, CURRENT, FILE_NAME, FIXTURES,
    IN_PROCESS_LANGUAGE, KEY, KIND,
};
use coded_diagnostic::Report;
use file_system::Fs;

use crate::error::HostError;

/// `text`, a config's YAML, read strictly through the [`loader`]: one that
/// does not load is refused as [`HostError::ConfigInvalid`], naming `path`
/// and, as its cause, the reader's error (its code, the source, and for a
/// decode the key path: `component[1].kind`, `retry.retries`).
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
/// cannot be read.
pub fn read(fs: &dyn Fs, path: &std::path::Path) -> Result<HostConfig, HostError> {
    let text = fs
        .read_to_string(path)
        .map_err(|e| HostError::ConfigUnreadable {
            path: path.display().to_string(),
            kind: format!("{:?}", e.kind()),
            ext_err_txt: e.to_string(),
        })?;
    parse(&text, &path.display().to_string())
}

/// Who may reach each of `config`'s components from outside: each entry's
/// `expose`, by its name.
pub fn exposure(config: &HostConfig) -> Exposure {
    Exposure::new(config.components.iter().map(|component| {
        let reach = match component.expose {
            Expose::None => Reach::None,
            Expose::Loopback => Reach::Loopback,
            Expose::Ip => Reach::Ip,
        };
        (component.name.as_str(), reach)
    }))
}

/// `retry` as the kernel's [`OnRetryable`].
pub fn on_retryable(retry: &RetryConfig) -> OnRetryable {
    OnRetryable {
        max_retries: retry.max_retries,
        max_race_runs: retry.max_race_runs,
        backoff: angzarr_embedded::Backoff {
            initial: std::time::Duration::from_millis(retry.initial_backoff_ms),
            multiplier: retry.multiplier,
            max: std::time::Duration::from_millis(retry.max_backoff_ms),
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

/// An `on_handler_failure` as the kernel's [`OnHandlerFailure`].
pub fn on_handler_failure(mode: OnFailure) -> OnHandlerFailure {
    match mode {
        OnFailure::Skip => OnHandlerFailure::Skip,
        OnFailure::Park => OnHandlerFailure::Park,
        OnFailure::Halt => OnHandlerFailure::Halt,
    }
}

/// `config`'s failure settings, as the kernel takes them (decision
/// 14.163): the application's, the `handlers` mapping; and each handler's
/// own, of every `component` entry that sets `on_handler_failure` or
/// `park_bound`, the key it leaves unset the application's.
pub fn handler_failures(config: &HostConfig) -> (FailureSetting, HandlerFailures) {
    let app = FailureSetting {
        mode: on_handler_failure(config.handlers.on_handler_failure),
        park_bound: config.handlers.park_bound,
    };
    let own = (config.components.iter())
        .filter(|c| c.on_handler_failure.is_some() || c.park_bound.is_some())
        .fold(HandlerFailures::new(), |own, c| {
            let setting = FailureSetting {
                mode: c.on_handler_failure.map_or(app.mode, on_handler_failure),
                park_bound: c.park_bound.unwrap_or(app.park_bound),
            };
            own.component(&c.name, setting)
        });
    (app, own)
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
