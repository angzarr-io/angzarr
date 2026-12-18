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

use std::collections::BTreeMap;
use std::path::PathBuf;

use angzarr_embedded::{
    FailureSetting, HandlerFailures, OnHandlerFailure, OnRetryable, SnapshotPolicy,
};
pub use angzarr_embedded_host_config::{
    loader, stamped, AggregateSnapshots, ComponentConfig, ComponentKindConfig, Expose, Fraction,
    HandlersConfig, HostConfig, Multiplier, OnFailure, RetryConfig, SnapshotsConfig, StoreConfig,
    Supervision, CURRENT, FILE_NAME, FIXTURES, KEY, KIND,
};
use coded_diagnostic::Report;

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
    let config = HostConfig::from_yaml(text, path).map_err(|error| match race_runs_zero(text) {
        // The schema's `NonZeroU32` refuses a 0 as a value of the wrong
        // type; the operator is told the cap's own rule instead.
        true => invalid(Report::of(&RaceRunsZero)),
        false => invalid(Report::of(&error)),
    })?;
    let factor = config.store.wedged_write_factor;
    if factor < angzarr_embedded::LEAST_WEDGED_WRITE_FACTOR {
        return Err(invalid(Report::of(&WedgedWriteFactorTooSmall { factor })));
    }
    Ok(config)
}

/// Whether `text`, a config the schema refused, gives `retry.max_race_runs`
/// as 0: read through the [`loader`] alone, never decoded.
fn race_runs_zero(text: &str) -> bool {
    let Ok(doc) = loader().load(None, text) else {
        return false;
    };
    let runs = doc
        .get("retry")
        .and_then(|retry| retry.get("max_race_runs"));
    runs.and_then(|runs| runs.as_str())
        .is_some_and(|runs| runs.parse::<u64>() == Ok(0))
}

/// A config's `retry.max_race_runs` of 0: the race re-run cap counts runs,
/// the first included, and is at least one (decision 14.84), so there is
/// no mode that hands a lost race back unrun. The cause of the config's
/// [`HostError::ConfigInvalid`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaceRunsZero;

impl std::fmt::Display for RaceRunsZero {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for RaceRunsZero {}

impl coded_diagnostic::Diagnostic for RaceRunsZero {
    fn code(&self) -> &str {
        coded_diagnostic::code!("race-runs-zero")
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        vec![("key_path", "retry.max_race_runs".into())]
    }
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
    vec![
        Box::new(WedgedWriteFactorTooSmall { factor: 1 }),
        Box::new(RaceRunsZero),
    ]
}

/// The config file at `path`, read strictly ([`parse`]): refused as
/// [`HostError::ConfigUnreadable`] when it cannot be read.
pub fn read(path: &std::path::Path) -> Result<HostConfig, HostError> {
    let text = std::fs::read_to_string(path).map_err(|e| HostError::ConfigUnreadable {
        path: path.display().to_string(),
        kind: format!("{:?}", e.kind()),
        ext_err_txt: e.to_string(),
    })?;
    parse(&text, &path.display().to_string())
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

/// The built-in language whose components run in the application's own
/// process, as angzarr-embedded components: the host launches none of them
/// unless the config gives one a `launch`.
pub const IN_PROCESS_LANGUAGE: &str = "rust";

/// A language a component may be written in, as the host knows it: its
/// name (a `component` entry's `language`) and where a component in it runs
/// when the config gives no `launch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Language {
    name: String,
    runs: Runs,
}

/// Where a component of a [`Language`] with no `launch` runs.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Runs {
    /// In the application's process, registered by its `register`.
    InProcess,
    /// As a child, launched by this command (program first) followed by the
    /// component's `entry`; with none, every component needs its `launch`.
    Child(Option<Vec<String>>),
}

impl Language {
    /// A language whose components with no `launch` run in process,
    /// registered by the application's `register`.
    pub fn in_process(name: impl Into<String>) -> Language {
        Language {
            name: name.into(),
            runs: Runs::InProcess,
        }
    }

    /// A language whose components run as children, each launched by its
    /// own `launch` until [`Language::launched_by`] gives a default.
    pub fn child(name: impl Into<String>) -> Language {
        Language {
            name: name.into(),
            runs: Runs::Child(None),
        }
    }

    /// This language with `command` (program first) as its default launch,
    /// before a component's `entry`. A child language.
    pub fn launched_by<W: Into<String>>(self, command: impl IntoIterator<Item = W>) -> Language {
        Language {
            name: self.name,
            runs: Runs::Child(Some(command.into_iter().map(Into::into).collect())),
        }
    }

    /// Its name, as a `component` entry's `language` names it.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// The languages the host knows: a closed set, the built-in ones
/// ([`Languages::builtin`]) and those the application loads before it
/// starts ([`Languages::with`]; [`crate::run_with_languages`]). A
/// `component` entry whose `language` is not among them is refused
/// ([`Languages::check`]). Its default is the built-in ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Languages(BTreeMap<String, Language>);

impl Languages {
    /// The host's own: Rust ([`IN_PROCESS_LANGUAGE`]), in process, and
    /// Python, a child launched by `uv run --locked` (the component's
    /// project with exactly its lock file's dependencies).
    pub fn builtin() -> Languages {
        Languages(BTreeMap::new())
            .with(Language::in_process(IN_PROCESS_LANGUAGE))
            .with(Language::child("python").launched_by(["uv", "run", "--locked"]))
    }

    /// These and `language`, which replaces one of its name.
    pub fn with(mut self, language: Language) -> Languages {
        self.0.insert(language.name.clone(), language);
        self
    }

    /// The language named `name`, if loaded.
    pub fn get(&self, name: &str) -> Option<&Language> {
        self.0.get(name)
    }

    /// The loaded languages' names, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// Whether every component of `config` is in one of these languages:
    /// the first that is not is refused as [`HostError::UnknownLanguage`],
    /// naming the component and the languages loaded.
    pub fn check(&self, config: &HostConfig) -> Result<(), HostError> {
        (0..config.components.len()).try_for_each(|index| self.of(config, index).map(|_| ()))
    }

    /// The language of `config`'s component `index`, or
    /// [`HostError::UnknownLanguage`] naming the component.
    pub(crate) fn of(&self, config: &HostConfig, index: usize) -> Result<&Language, HostError> {
        let component = &config.components[index];
        self.get(&component.language)
            .ok_or_else(|| HostError::UnknownLanguage {
                component: component.name.clone(),
                language: component.language.clone(),
                loaded: self.names().collect::<Vec<_>>().join(","),
            })
    }
}

impl Default for Languages {
    fn default() -> Languages {
        Languages::builtin()
    }
}

/// Where a component runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Placement {
    /// In the application's process: main.rs registers it; the host does
    /// nothing with it.
    InProcess,
    /// In a child process the host launches.
    Remote(Launch),
}

/// A child's resolved launch: what [`Language::placement`] makes of the
/// config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Launch {
    pub program: String,
    pub args: Vec<String>,
    pub dir: Option<PathBuf>,
    /// The child's environment, beside `ANGZARR_SOCKET`.
    pub env: BTreeMap<String, String>,
    /// Whether the child also inherits the host process's environment
    /// (`env` set over it); when not, `env` is all of it.
    pub inherit_env: bool,
}

impl Language {
    /// Where `component`, written in this language, runs and, when
    /// remote, how it is launched: its `launch`, else, for an in-process
    /// language, in process, and for a child language its default followed
    /// by its `entry`. Refused when the launch is empty, or when no launch
    /// is given for a child language with no default.
    pub fn placement(&self, component: &ComponentConfig) -> Result<Placement, HostError> {
        let words: Vec<String> = match (&component.launch, &self.runs) {
            (Some(launch), _) => launch.clone(),
            (None, Runs::InProcess) => return Ok(Placement::InProcess),
            (None, Runs::Child(Some(default))) => default
                .iter()
                .cloned()
                .chain(component.entry.iter().cloned())
                .collect(),
            (None, Runs::Child(None)) => {
                return Err(HostError::NoLaunch {
                    aggregate: component.name.clone(),
                    language: component.language.clone(),
                })
            }
        };
        let mut words = words.into_iter();
        let Some(program) = words.next() else {
            return Err(HostError::EmptyLaunch {
                aggregate: component.name.clone(),
            });
        };
        Ok(Placement::Remote(Launch {
            program,
            args: words.collect(),
            dir: component.dir.clone(),
            env: component.env.clone(),
            inherit_env: component.inherit_env,
        }))
    }
}

#[cfg(test)]
#[path = "config.test.rs"]
mod tests;
