//! The schema of an angzarr-embedded application's host config,
//! `angzarr.yaml` ([`FILE_NAME`]): EVERY component of the application,
//! in-process and remote, what kind each is, the language each is written
//! in, and how each remote one is launched. The CLI writes it once, beside
//! the thin `main.rs` it generates, and it is the user's from then on;
//! angzarr-embedded-host runs it, and the CLI's `lint app` holds the
//! generated code to it. Both read it here, through one [`loader`].
//!
//! ```yaml
//! schema_version: 7
//! component:
//!   - name: table
//!     kind: aggregate              # required: aggregate, policy, projector or upcaster
//!     language: rust            # in-process: registered by main.rs, not launched
//!     expose: loopback          # reachable through the host's listener from
//!                               # this machine; ip from the network; none (the
//!                               # default) from nowhere
//!     scaffold:
//!       snapshots: true         # `angzarr scaffold rust` writes its implementation
//!                               # taking snapshots (false, the default: none)
//!   - name: policy-table-player
//!     kind: policy              # in-process too: main.rs registers it
//!     language: rust
//!     on_handler_failure: halt  # its own failure setting, in place of
//!     park_bound: 10            # `handlers`' (an event handler's alone)
//!   - name: player
//!     kind: aggregate
//!     language: python          # launched as `uv run --locked -m player.serve`
//!     entry: [-m, player.serve]
//!     dir: aggregates/player
//!     inherit_env: false        # `env` alone (true, the default: the
//!                               # host's environment beneath `env`)
//!   - name: table-player
//!     kind: policy              # a PolicyService child
//!     language: python
//!     entry: [-m, table_player.serve]
//!   - name: table-upcaster
//!     kind: upcaster            # the table's inputs are upcast through it
//!     upcasts: table
//!     language: python
//!     entry: [-m, table_upcaster.serve]
//!   - name: dealer
//!     kind: aggregate
//!     language: go              # loaded by the application, with no default:
//!     launch: [./bin/dealer]    # the launch command is given
//! supervision:
//!   handshake_timeout_ms: 10000
//!   health_check_interval_ms: 5000  # a grpc.health.v1 Check of each child,
//!   health_check_deadline_ms: 2000  # answered SERVING within this, or it is
//!                                   # unhealthy;
//!   unhealthy_grace_ms: 15000       # unhealthy this long, it is restarted,
//!   unhealthy_restart_limit: 3      # at most this often, then left down,
//!   unhealthy_reset_ms: 600000      # the count clearing once a child is
//!                                   # healthy this long, unbroken
//!   start_poll_ms: 20               # a starting child checked this often
//!                                   # until it is ready
//!   liveness_failure_threshold: 3   # liveness failures in a row before a
//!                                   # child is down
//!   initial_backoff_ms: 1000        # a failed restart, or a restart for
//!   max_backoff_ms: 120000          # liveness, waits this long first, at
//!                                   # most this long,
//!   restart_backoff_multiplier: 1.6 # each wait this many times the last,
//!   restart_backoff_jitter: 0.2     # more or less up to this fraction of
//!                                   # it at random
//! store:
//!   path: angzarr.db            # SQLite; `in_memory: true` for none on disk
//!   snapshots:                  # the snapshot role's storage policy
//!     every: 1                  # the events a stream gains between the
//!                               # snapshots stored of it: 1, every write, by
//!                               # default; the newest only is kept
//!     aggregate:
//!       table:
//!         every: 10             # an aggregate's own, in place of `every`
//!   wedged_write_factor: 3      # a write of the application holding the
//!                               # store's write lock this many lock waits
//!                               # is wedged: liveness fails (at least 2)
//! handlers:
//!   on_handler_failure: park    # an event handler's own failure, dead-lettered:
//!                               # skip moves past it, park holds its stream,
//!                               # halt stops the handler; every handler's
//!                               # but one whose entry sets its own
//!   park_bound: 100             # streams one handler may park (at least 1);
//!                               # one more halts it
//! retry:
//!   max_retries: 3              # a retryable failure is retried this often
//!                               # (0: never), then dead-lettered; waiting
//!   max_race_runs: 10           # a command that keeps losing its write to
//!                               # another write to its stream runs this often,
//!                               # then is dead-lettered (0: never again, the
//!                               # conflict back to the caller, retryable, not
//!                               # dead-lettered); waiting
//!   initial_backoff_ms: 100     # this long first,
//!   multiplier: 2.0             # this many times longer each retry,
//!   max_backoff_ms: 5000        # at most this long,
//!   jitter: 0.2                 # more or less up to this fraction of it at random
//! ```
//!
//! - **Versioned.** The file is stamped `schema_version` ([`KEY`]), an
//!   unsigned integer that only increases; this build reads version
//!   [`CURRENT`]. A newer file is refused (`angzarr-yaml-too-new`), never
//!   half-read. A file with no stamp (an empty or comment-only file
//!   among them) is the oldest generation, version 0, which has version
//!   1's shape, and loads through every step. A later version adds a step
//!   from the one before it to [`loader`], and a fixture of the old version
//!   to [`FIXTURES`].
//! - **Strict.** Every mapping refuses a key it does not know, a missing
//!   required key (a component's `name`, `language` or `kind`) is refused,
//!   and so is a value outside a closed set (`kind`, `expose`,
//!   `handlers.on_handler_failure`, a component's `on_handler_failure`) or
//!   of the wrong type (a `park_bound` of 0 among them): each as an
//!   [`angzarr_yaml::versioned::LoadError`] whose problem names the key
//!   path where it goes wrong (`component[1].kind`, `retry.retries`).
//! - **`language`** is a closed set too, but of the languages the running
//!   application loads, which this schema cannot know: angzarr-embedded-host
//!   checks it.
//!
//! A component's `kind` is required, with no default: `aggregate` (an
//! aggregate or a process manager; a child serves
//! `CommandHandlerService`), `policy` (`PolicyService`), `projector`
//! (`ProjectorService`) or `upcaster` (an upcaster, naming the aggregate it
//! `upcasts`; a child is a sidecar, decision 14.39, serving
//! `UpcasterService` and gRPC health).

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::path::PathBuf;

use angzarr_yaml::versioned::{Fixture, LoadError, Loader, Migrations};
use serde::Deserialize;

pub use angzarr_yaml;

/// The config's file name, in the application's root.
pub const FILE_NAME: &str = "angzarr.yaml";

/// The document kind the loader's errors name.
pub const KIND: &str = "angzarr-host-config";

/// The root key the file's version is stamped under.
pub const KEY: &str = angzarr_yaml::versioned::DEFAULT_KEY;

/// The version this build reads and writes.
pub const CURRENT: u32 = 7;

/// The config's loader: kind [`KIND`], stamped under [`KEY`], at version
/// [`CURRENT`], with a step from every older version it still reads:
///
/// - **0 to 1**: a file with no stamp, written before the stamp, which
///   already had version 1's shape: nothing but the stamp, which the loader
///   writes.
/// - **1 to 2**: `supervision` gains its health keys
///   (`health_check_interval_ms`, `health_check_deadline_ms`,
///   `unhealthy_grace_ms`, `unhealthy_restart_limit`; decision 14.63).
///   A key left out is its default, so the step writes none: a version-1
///   file is a version-2 file left at its defaults, and the stamp is what
///   tells a version-1 reader to refuse a file that may give them (as too
///   new, never as an unknown key).
/// - **2 to 3**: `supervision` gains `unhealthy_reset_ms`, the healthy
///   window after which a component's restart count clears (decision
///   14.67), its default left in place as version 2's health keys were.
/// - **3 to 4**: a `component` entry gains `scaffold` (whether `angzarr
///   scaffold rust` writes its implementation taking snapshots), and
///   `store` gains `snapshots` (how often an aggregate's snapshots are
///   stored), each left at its default.
/// - **4 to 5**: a `component` entry gains `inherit_env` (whether its child
///   inherits the host's environment; true, as a version-4 file's children
///   did), and `supervision` gains
///   `start_poll_ms` and `restart_backoff_multiplier`, each left at its
///   default. A file still naming an aggregate `domain` (a component's
///   `kind: domain`, or `store.snapshots.domain`) is refused, never
///   translated ([`no_domain`]).
/// - **5 to 6**: the `policy` mapping's `on_bug` becomes the `handlers`
///   mapping's `on_handler_failure`, every event handler's failure
///   setting (decision 14.163): `move_past` is `skip`, `stay` is `park`;
///   `handlers` gains `park_bound`, left at its default ([`handlers`]).
/// - **6 to 7**: a `component` entry gains `on_handler_failure` and
///   `park_bound`, an event handler's own failure setting (decision
///   14.163: every event handler has its own), each left unset, so the
///   handler follows the `handlers` mapping as a version-6 file's did;
///   `store` gains `wedged_write_factor` (decision 14.164), left at its
///   default; `supervision` gains `restart_backoff_jitter` and
///   `liveness_failure_threshold` (decision 14.164), each left at its
///   default, and its `restart_backoff_multiplier` is a decimal, a
///   version-6 file's integer read as one.
pub fn loader() -> Loader {
    Migrations::new(KIND, CURRENT)
        .step(0, same_shape)
        .step(1, same_shape)
        .step(2, same_shape)
        .step(3, same_shape)
        .step(4, no_domain)
        .step(5, handlers)
        .step(6, same_shape)
        .build()
        .expect("the host config's migration chain is whole")
}

/// A step that edits nothing: the next version reads the file as it is,
/// a key it adds left at its default.
fn same_shape(_: &mut angzarr_yaml::Value) -> Result<(), angzarr_yaml::versioned::MigrationError> {
    Ok(())
}

/// The 4-to-5 step: edits nothing, and refuses a file that names an
/// aggregate by the word older versions used, `domain`, as a component's
/// `kind` or as `store.snapshots`' key
/// ([`MigrationError::Retired`](angzarr_yaml::versioned::MigrationError::Retired),
/// naming where, and `aggregate` to write instead). There is no
/// translation: angzarr is pre-release, and its config keeps no older shape.
fn no_domain(doc: &mut angzarr_yaml::Value) -> Result<(), angzarr_yaml::versioned::MigrationError> {
    let retired = |at: String| angzarr_yaml::versioned::MigrationError::Retired {
        at,
        was: "domain".to_string(),
        now: "aggregate".to_string(),
    };
    let components = doc.get("component").and_then(|c| c.as_seq()).unwrap_or(&[]);
    if let Some(index) = components
        .iter()
        .position(|c| c.get("kind").and_then(|k| k.as_str()) == Some("domain"))
    {
        return Err(retired(format!("component[{index}].kind")));
    }
    let snapshots = doc.get("store").and_then(|s| s.get("snapshots"));
    if snapshots.and_then(|s| s.get("domain")).is_some() {
        return Err(retired("store.snapshots.domain".to_string()));
    }
    Ok(())
}

/// The 5-to-6 step: `policy.on_bug` as `handlers.on_handler_failure`,
/// `move_past` as `skip` and `stay` as `park` (decision 14.163: the
/// policy's bug setting is every event handler's failure setting). A file
/// with no `policy` mapping is left as it is.
fn handlers(doc: &mut angzarr_yaml::Value) -> Result<(), angzarr_yaml::versioned::MigrationError> {
    use angzarr_yaml::versioned::rename_key;
    if doc.get("policy").is_none() {
        return Ok(());
    }
    rename_key(doc, "policy", "handlers")?;
    let Some(handlers) = doc.get_mut("handlers") else {
        return Ok(());
    };
    rename_key(handlers, "on_bug", "on_handler_failure")?;
    if let Some(angzarr_yaml::Value::Scalar(mode)) = handlers.get_mut("on_handler_failure") {
        let renamed = match mode.as_str() {
            "move_past" => Some("skip"),
            "stay" => Some("park"),
            _ => None,
        };
        if let Some(renamed) = renamed {
            *mode = renamed.to_string();
        }
    }
    Ok(())
}

/// A config at every version the [`loader`] reads, and what each must
/// load to: `Loader::assert_fixtures` holds old files to the current
/// schema.
pub const FIXTURES: &[Fixture<'static>] = &[
    Fixture {
        name: "fixtures/v0-unstamped.yaml",
        input: include_str!("../fixtures/v0-unstamped.yaml"),
        expected: Some(include_str!("../fixtures/v0-unstamped.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v1-documented.yaml",
        input: include_str!("../fixtures/v1-documented.yaml"),
        expected: Some(include_str!("../fixtures/v1-documented.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v1-minimal.yaml",
        input: include_str!("../fixtures/v1-minimal.yaml"),
        expected: Some(include_str!("../fixtures/v1-minimal.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v2-documented.yaml",
        input: include_str!("../fixtures/v2-documented.yaml"),
        expected: Some(include_str!("../fixtures/v2-documented.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v2-minimal.yaml",
        input: include_str!("../fixtures/v2-minimal.yaml"),
        expected: Some(include_str!("../fixtures/v2-minimal.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v3-documented.yaml",
        input: include_str!("../fixtures/v3-documented.yaml"),
        expected: Some(include_str!("../fixtures/v3-documented.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v3-minimal.yaml",
        input: include_str!("../fixtures/v3-minimal.yaml"),
        expected: Some(include_str!("../fixtures/v3-minimal.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v4-documented.yaml",
        input: include_str!("../fixtures/v4-documented.yaml"),
        expected: Some(include_str!("../fixtures/v4-documented.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v4-minimal.yaml",
        input: include_str!("../fixtures/v4-minimal.yaml"),
        expected: Some(include_str!("../fixtures/v4-minimal.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v5-documented.yaml",
        input: include_str!("../fixtures/v5-documented.yaml"),
        expected: Some(include_str!("../fixtures/v5-documented.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v5-minimal.yaml",
        input: include_str!("../fixtures/v5-minimal.yaml"),
        expected: Some(include_str!("../fixtures/v5-minimal.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v6-documented.yaml",
        input: include_str!("../fixtures/v6-documented.yaml"),
        expected: Some(include_str!("../fixtures/v6-documented.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v6-minimal.yaml",
        input: include_str!("../fixtures/v6-minimal.yaml"),
        expected: Some(include_str!("../fixtures/v6-minimal.expected.yaml")),
    },
    Fixture {
        name: "fixtures/v7-documented.yaml",
        input: include_str!("../fixtures/v7-documented.yaml"),
        expected: None,
    },
    Fixture {
        name: "fixtures/v7-minimal.yaml",
        input: include_str!("../fixtures/v7-minimal.yaml"),
        expected: None,
    },
];

/// The host's whole config. Every mapping refuses a key it does not know.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// Every component of the application, in-process and remote: the
    /// `component` entries.
    #[serde(rename = "component", default)]
    pub components: Vec<ComponentConfig>,
    /// How the host waits for, restarts and stops its children.
    #[serde(default)]
    pub supervision: Supervision,
    /// The store the host opens.
    #[serde(default)]
    pub store: StoreConfig,
    /// What the kernel does once an event handler's own failure is
    /// dead-lettered: every handler's, but where its `component` entry
    /// sets its own.
    #[serde(default)]
    pub handlers: HandlersConfig,
    /// How the kernel retries a step's retryable failure.
    #[serde(default)]
    pub retry: RetryConfig,
}

impl HostConfig {
    /// `text`, a config's YAML, read through the [`loader`] and decoded
    /// strictly. `source` (its path, say) is named in the error. Refused:
    /// YAML this reader does not take, a stamp that is not an unsigned
    /// integer, a version newer than [`CURRENT`] or older than the oldest
    /// the loader reads (no stamp is version 0), an unknown key, a missing
    /// required one, and a value outside its closed set or of the wrong
    /// type, each at its key path.
    pub fn from_yaml(text: &str, source: &str) -> Result<HostConfig, LoadError> {
        loader().load_as(Some(source), text, |doc| {
            let mut doc = doc.clone();
            doc.remove(KEY);
            angzarr_yaml::from_value::<HostConfig>(&doc)
        })
    }
}

/// The text of a config at the [`CURRENT`] version holding `body`, the
/// YAML of its mappings (`component:`, `store:` and the rest), which
/// must not stamp a version itself: the stamp, then `body`.
pub fn stamped(body: &str) -> String {
    format!("{KEY}: {CURRENT}\n{body}")
}

/// The `retry` mapping: how the kernel retries a step whose failure is
/// retryable (UNAVAILABLE, ABORTED, UNIMPLEMENTED, DEADLINE_EXCEEDED,
/// RESOURCE_EXHAUSTED and the like), with exponential backoff and jitter,
/// before it dead-letters it. Its defaults are the kernel's own
/// (angzarr-embedded's `OnRetryable`). Retrying is on with no config;
/// `max_retries: 0` turns it off. Every key has a default, so the mapping
/// may be left out.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RetryConfig {
    /// Retries after the first attempt, then the step is dead-lettered; 0
    /// turns retrying off.
    pub max_retries: u32,
    /// Runs of a command stamped with the head it loaded while it loses its
    /// write to another write to its stream, the first included: the race
    /// re-run cap (decision 14.46), then it is dead-lettered. 0 turns race
    /// re-runs off: the first lost race goes back to the caller as the
    /// store's conflict, retryable, and is not dead-lettered.
    pub max_race_runs: u32,
    /// The wait before the first retry.
    pub initial_backoff_ms: u64,
    /// What each retry's wait is the last one's times.
    pub multiplier: f64,
    /// The longest wait between retries.
    pub max_backoff_ms: u64,
    /// The most each wait is moved either side at random, as a fraction
    /// of it (0 to 1).
    pub jitter: f64,
}

impl Default for RetryConfig {
    /// The kernel's own defaults.
    fn default() -> Self {
        RetryConfig {
            max_retries: 3,
            max_race_runs: 10,
            initial_backoff_ms: 100,
            multiplier: 2.0,
            max_backoff_ms: 5_000,
            jitter: 0.2,
        }
    }
}

/// The `handlers` mapping: the application's failure setting (decision
/// 14.163), every event handler's but one whose `component` entry sets
/// its own ([`ComponentConfig::on_handler_failure`],
/// [`ComponentConfig::park_bound`]). Every key has a default, so the
/// mapping may be left out.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct HandlersConfig {
    /// What an event handler (a projector, a policy, a process manager)
    /// does once its own failure is dead-lettered: `skip` it, `park` its
    /// stream (the default) or `halt` the handler. The kernel's
    /// `OnHandlerFailure`.
    pub on_handler_failure: OnFailure,
    /// How many streams one handler may park: a failure that would park
    /// one more halts it. 100 by default; at least 1 (0 is refused when
    /// the config is loaded). The kernel's `park_bound`.
    pub park_bound: NonZeroU32,
}

impl Default for HandlersConfig {
    fn default() -> Self {
        HandlersConfig {
            on_handler_failure: OnFailure::default(),
            park_bound: NonZeroU32::new(100).expect("100 is not 0"),
        }
    }
}

/// The `handlers` mapping's `on_handler_failure`: `skip`, `park` or `halt`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFailure {
    /// Past the failed event: the dead letter is the record to replay.
    Skip,
    /// That stream held at the failed event, the handler's other streams
    /// flowing, until the letter is cleared.
    #[default]
    Park,
    /// The whole handler stopped until every letter holding it is cleared.
    Halt,
}

/// The `store` mapping: the application's SQLite store, and its storage
/// policy for snapshots.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct StoreConfig {
    /// The SQLite file, created when absent; relative to the working
    /// directory. `angzarr.db` by default.
    pub path: PathBuf,
    /// An in-memory SQLite store instead, gone when the application ends;
    /// `path` is then unused.
    pub in_memory: bool,
    /// How often each aggregate's snapshots are stored.
    pub snapshots: SnapshotsConfig,
    /// The wedge bound, in the store's lock waits (SQLite's busy timeout):
    /// a write of the application holding the store's write lock this long
    /// is wedged, and its liveness fails (decision 14.164). 3 by default;
    /// at least 2, below which the host refuses the config when it loads
    /// it (`ANGZARR_REASON_CONFIG_INVALID`).
    pub wedged_write_factor: u32,
}

impl Default for StoreConfig {
    fn default() -> Self {
        StoreConfig {
            path: PathBuf::from("angzarr.db"),
            in_memory: false,
            snapshots: SnapshotsConfig::default(),
            wedged_write_factor: 3,
        }
    }
}

/// The `store` mapping's `snapshots`: the snapshot role's storage policy,
/// per aggregate (angzarr's docs/design/snapshots.md section 1; angzarr core
/// names the role `storage.snapshots`). Snapshots are a framework
/// optimisation: a state offers one with every answer, and this says which
/// are stored. The newest only is kept. The kernel's `SnapshotPolicy`;
/// every key has a default, so the mapping may be left out.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SnapshotsConfig {
    /// The events a stream gains between the snapshots stored of it, at
    /// least 1: 1, every write, by default.
    pub every: NonZeroU64,
    /// An aggregate's own, by its name, in place of `every`.
    pub aggregate: BTreeMap<String, AggregateSnapshots>,
}

impl Default for SnapshotsConfig {
    fn default() -> Self {
        SnapshotsConfig {
            every: NonZeroU64::MIN,
            aggregate: BTreeMap::new(),
        }
    }
}

/// One aggregate's entry of `store.snapshots.aggregate`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateSnapshots {
    /// The events its stream gains between the snapshots stored of it, at
    /// least 1.
    pub every: NonZeroU64,
}

/// A component's `inherit_env` when its entry leaves it out: the host's
/// environment is inherited.
fn inherits() -> bool {
    true
}

/// One `component` entry.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComponentConfig {
    /// The component's name. An in-process aggregate's is its component name
    /// (decision 14.50): an aggregate's own name, a process manager's `pmg-`
    /// and its aggregate. A remote aggregate is registered as the aggregate this
    /// names.
    pub name: String,
    /// The language it is written in: one of the languages the application
    /// loads (`rust`, `python`, and any it adds), lowercase.
    pub language: String,
    /// What it is, required: `aggregate` (an aggregate or a process
    /// manager; a child serves `CommandHandlerService`), `policy`
    /// (`PolicyService`), `projector` (`ProjectorService`) or
    /// `upcaster` (a child is a sidecar, serving `UpcasterService` and
    /// gRPC health).
    pub kind: ComponentKindConfig,
    /// An upcaster's: the aggregate whose payloads it upcasts (decision
    /// 14.39); unset for every other kind.
    #[serde(default)]
    pub upcasts: Option<String>,
    /// The command that starts its child, program first. Overrides the
    /// language's default (and its `entry`) entirely.
    #[serde(default)]
    pub launch: Option<Vec<String>>,
    /// The arguments after the language's default launch command: the
    /// module or entry point (`[-m, player.serve]`, `[player-serve]`).
    /// Unused when `launch` is given.
    #[serde(default)]
    pub entry: Vec<String>,
    /// The child's working directory; the application's when absent.
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Environment variables set for the child, beside `ANGZARR_SOCKET`,
    /// over the host's environment it inherits; all of its environment
    /// when `inherit_env` is false.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Whether the child inherits the host process's whole environment,
    /// `env` set over it: true by default. False passes it its `env` and
    /// `ANGZARR_SOCKET` alone, so no credential the host holds reaches it
    /// unless the config passes it; such a child that needs `PATH` or
    /// `HOME` (one launched through `uv` does) is given them in `env`.
    #[serde(default = "inherits")]
    pub inherit_env: bool,
    /// Who may send it commands from outside the application, through the
    /// host's one listener (`CommandHandlerCoordinatorService`, routed by
    /// `cover.aggregate`, this component's `name`): nobody (`none`, the
    /// default), this machine only (`loopback`) or the network (`ip`).
    /// Only an aggregate may be exposed.
    #[serde(default)]
    pub expose: Expose,
    /// How `angzarr scaffold rust` writes its implementation (a Rust
    /// aggregate's or process manager's): nothing beyond the required
    /// methods by default.
    #[serde(default)]
    pub scaffold: ComponentScaffold,
    /// An event handler's own failure setting's mode (decision 14.163:
    /// every event handler has its own): `skip`, `park` or `halt`, in
    /// place of `handlers.on_handler_failure`; unset, that. Read for an
    /// event handler (a policy, a projector, a process manager) alone.
    #[serde(default)]
    pub on_handler_failure: Option<OnFailure>,
    /// An event handler's own park bound, in place of
    /// `handlers.park_bound`; unset, that. At least 1 (0 is refused when
    /// the config is loaded).
    #[serde(default)]
    pub park_bound: Option<NonZeroU32>,
}

/// A `component` entry's `scaffold`: what `angzarr scaffold rust` writes
/// into its implementation beyond the required methods. Read by the
/// scaffold alone, never by the host.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ComponentScaffold {
    /// Its implementation takes snapshots: the scaffold writes its
    /// interface's `snapshot` and `restore` over the state it holds. An
    /// implementation may override them later all the same.
    pub snapshots: bool,
}

/// A `component` entry's `expose`: from how far a command may reach the
/// component through the host's listener. Ordered: an exposure admits
/// every request a narrower one does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Expose {
    /// Not reachable from outside the application.
    #[default]
    None,
    /// Reachable from this machine: a request arriving on loopback.
    Loopback,
    /// Reachable from the network: a request arriving on any address.
    Ip,
}

impl Expose {
    /// Its form in the file: `none`, `loopback` or `ip`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Expose::None => "none",
            Expose::Loopback => "loopback",
            Expose::Ip => "ip",
        }
    }
}

/// A `component` entry's `kind`, required: what the component is, and for
/// a child, which of angzarr's component services it serves. A child's
/// descriptor's kind must agree.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComponentKindConfig {
    /// An aggregate or a process manager (`CommandHandlerService`); which,
    /// its descriptor says.
    Aggregate,
    /// A policy (`PolicyService`).
    Policy,
    /// A projector (`ProjectorService`).
    Projector,
    /// An upcaster sidecar (`UpcasterService` and gRPC health, decision
    /// 14.39) for the aggregate its component `upcasts`: no descriptor, no
    /// coordinator of its own.
    Upcaster,
}

impl ComponentKindConfig {
    /// Its form in the file: `aggregate`, `policy`, `projector` or
    /// `upcaster`.
    pub fn as_str(&self) -> &'static str {
        match self {
            ComponentKindConfig::Aggregate => "aggregate",
            ComponentKindConfig::Policy => "policy",
            ComponentKindConfig::Projector => "projector",
            ComponentKindConfig::Upcaster => "upcaster",
        }
    }
}

/// How the host supervises its children. Every key has a default, so the
/// `supervision` mapping, and any key in it, may be left out.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Supervision {
    /// How long a child has, from its start, to report SERVING on its
    /// socket's health service.
    pub handshake_timeout_ms: u64,
    /// The first wait of the restart backoff (decision 14.164; gRPC's
    /// connection backoff): a child that exits is restarted at once, but a
    /// restart that fails waits this before the next, and a child
    /// restarted for its liveness waits it before its first such restart;
    /// each later wait is `restart_backoff_multiplier` times the last, up
    /// to `max_backoff_ms`, jittered by `restart_backoff_jitter`. A child
    /// that comes up resets the first; the second resets with the restart
    /// count (`unhealthy_reset_ms`). 1 s by default; at least 1: no wait
    /// would relaunch a failing child in a hot loop.
    pub initial_backoff_ms: NonZeroU64,
    /// The longest wait between restarts before its jitter, at least 1:
    /// 120 s by default.
    pub max_backoff_ms: NonZeroU64,
    /// How long a child has, once its stdin is closed at shutdown, to exit
    /// before it is sent SIGTERM.
    pub shutdown_grace_ms: u64,
    /// How long a child has, once sent SIGTERM, to exit before it is
    /// killed (SIGKILL).
    pub terminate_grace_ms: u64,
    /// How long a dispatch waits for the child's answer; past it, the call
    /// fails retryably (`cause = timeout`).
    pub call_timeout_ms: u64,
    /// How often the host sends each child a grpc.health.v1 `Check` of
    /// its liveness, `angzarr-liveness` (the child protocol's supervision,
    /// decisions 14.63 and 14.164), and a starting child one of its
    /// readiness, `angzarr-readiness`, until it is ready; at least 1, as
    /// checks with no pause between them would be a hot loop.
    pub health_check_interval_ms: NonZeroU64,
    /// How long a `Check` has to be answered; past it, the child is
    /// unhealthy, as it is when the check answers other than SERVING. At
    /// least 1: none would fail every check.
    pub health_check_deadline_ms: NonZeroU64,
    /// How long a child may stay unhealthy, unbroken, before it is
    /// restarted: judged each time its health is seen, so at the first
    /// check (or health watch report) at or after it.
    pub unhealthy_grace_ms: u64,
    /// How many times a component's child is restarted for being
    /// unhealthy past its grace; past it, the child is stopped and none
    /// started, the component down until the host restarts (0: never
    /// restarted for its health). A child that exits by itself is
    /// restarted outside this limit.
    pub unhealthy_restart_limit: u32,
    /// How long a component's child must be healthy, unbroken, for its
    /// restarts for its health to stop counting against
    /// `unhealthy_restart_limit` (the count clears; decision 14.67).
    pub unhealthy_reset_ms: u64,
    /// The directory the host puts the children's sockets in. When absent,
    /// the one the application's host gives the library (the generated
    /// `main.rs`: `$XDG_RUNTIME_DIR` if it is set, absolute and short
    /// enough, else `/tmp`; never `$TMPDIR`, which may be deep). Named
    /// here, it overrides that one. A Unix socket's path is at most 103
    /// bytes, so the host refuses a directory too long to hold its socket
    /// names.
    pub socket_dir: Option<PathBuf>,
    /// How often a starting child is tried, its socket connected and its
    /// health checked, beside its check interval, until it is ready; at
    /// least 1.
    pub start_poll_ms: NonZeroU64,
    /// What each restart's wait is the last one's times
    /// (`initial_backoff_ms`, up to `max_backoff_ms`): a restart that
    /// fails, and a restart for liveness after the one before it; a
    /// decimal, at least 1, as less would take the wait to nothing. 1.6 by
    /// default, gRPC's connection backoff's (decision 14.164).
    pub restart_backoff_multiplier: Multiplier,
    /// How much of each restart's wait is added or taken off at random, as
    /// a fraction of it, 0 to 1: 0.2 by default, gRPC's connection
    /// backoff's, so children restarted together spread out.
    pub restart_backoff_jitter: Fraction,
    /// How many liveness checks (or health watch reports) in a row a
    /// child fails before it is down: sent no call, its grace running.
    /// Fewer change nothing (C-1202). At least 1; 3 by default, as a
    /// Kubernetes probe's `failureThreshold`.
    pub liveness_failure_threshold: NonZeroU32,
}

impl Default for Supervision {
    fn default() -> Self {
        Supervision {
            handshake_timeout_ms: 30_000,
            initial_backoff_ms: ms(1_000),
            max_backoff_ms: ms(120_000),
            shutdown_grace_ms: 5_000,
            terminate_grace_ms: 2_000,
            call_timeout_ms: 30_000,
            health_check_interval_ms: ms(5_000),
            health_check_deadline_ms: ms(2_000),
            unhealthy_grace_ms: 15_000,
            unhealthy_restart_limit: 3,
            unhealthy_reset_ms: 600_000,
            socket_dir: None,
            start_poll_ms: ms(20),
            restart_backoff_multiplier: Multiplier::default(),
            restart_backoff_jitter: Fraction::default(),
            liveness_failure_threshold: NonZeroU32::new(3).expect("3 is not 0"),
        }
    }
}

/// A backoff's multiplier: a finite decimal, at least 1, refused at its
/// key otherwise when the config is read. 1.6 by default, gRPC's
/// connection backoff's.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Multiplier(f64);

impl Multiplier {
    /// `value`, when it is finite and at least 1.
    pub fn new(value: f64) -> Option<Multiplier> {
        (value.is_finite() && value >= 1.0).then_some(Multiplier(value))
    }

    /// Its value.
    pub fn get(self) -> f64 {
        self.0
    }
}

impl Default for Multiplier {
    fn default() -> Self {
        Multiplier(1.6)
    }
}

impl<'de> Deserialize<'de> for Multiplier {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = f64::deserialize(deserializer)?;
        Multiplier::new(value).ok_or_else(|| {
            serde::de::Error::invalid_value(
                serde::de::Unexpected::Float(value),
                &"a finite number at least 1",
            )
        })
    }
}

/// A fraction, 0 to 1, refused at its key otherwise when the config is
/// read: a backoff's jitter. 0.2 by default, gRPC's connection backoff's.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Fraction(f64);

impl Fraction {
    /// `value`, when it is from 0 to 1.
    pub fn new(value: f64) -> Option<Fraction> {
        (0.0..=1.0).contains(&value).then_some(Fraction(value))
    }

    /// Its value.
    pub fn get(self) -> f64 {
        self.0
    }
}

impl Default for Fraction {
    fn default() -> Self {
        Fraction(0.2)
    }
}

impl<'de> Deserialize<'de> for Fraction {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = f64::deserialize(deserializer)?;
        Fraction::new(value).ok_or_else(|| {
            serde::de::Error::invalid_value(
                serde::de::Unexpected::Float(value),
                &"a fraction from 0 to 1",
            )
        })
    }
}

/// A default of `millis`, never 0.
fn ms(millis: u64) -> NonZeroU64 {
    NonZeroU64::new(millis).expect("a default is not 0")
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
