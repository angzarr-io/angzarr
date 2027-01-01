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
//! listen: 127.0.0.1:50051       # a client's calls are taken here; no port
//!                               # unless it is said
//! management_listen: 127.0.0.1:50052  # an operator's calls, likewise
//! component:
//!   - name: table
//!     kind: aggregate              # required: aggregate, policy, projector or upcaster
//!     language: rust            # in-process: registered by main.rs, not launched
//!     expose: loopback          # reachable through the host's listener from
//!                               # this machine; ip from the network; none from
//!                               # nowhere. By default ip with `listen`, else none
//!   - name: policy-table-player
//!     kind: policy              # in-process too: main.rs registers it
//!     language: rust
//!   - name: player
//!     kind: aggregate
//!     language: python          # launched as `uv run --locked -m player.serve`
//!     entry: [-m, player.serve]
//!     dir: aggregates/player    # from this file's folder
//!     inherit_env: false        # `env` alone (true, the default: the
//!                               # host's environment beneath `env`)
//!   - name: table-player
//!     kind: policy              # a PolicyService child
//!     language: python
//!     entry: [-m, table_player.serve]
//!     streams_at_once: 20       # its events of so many streams at once; 8 unless
//!                               # said; a projector's and a reactor's too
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
//!     every: 100                # the events a stream gains between the
//!                               # snapshots stored of it: 100 by default;
//!                               # the newest only is kept
//!     aggregate:
//!       table:
//!         every: 10             # an aggregate's own, in place of `every`
//!   wedged_write_factor: 3      # a write of the application holding the
//!                               # store's write lock this many lock waits
//!                               # is wedged: liveness fails (at least 2)
//! retry:
//!   max_retries: 2              # a client's own command or fact that met a failure
//!                               # which can pass is tried again this often (0:
//!                               # never), then answered; waiting
//!   max_race_runs: 10           # a command that keeps losing its write to
//!                               # another write to its stream runs this often,
//!                               # the first included, then is answered as one
//!                               # that can pass; at least 1, 0 refused at load:
//!                               # there is no mode that hands a lost race back
//!                               # unrun; waiting
//!   initial_backoff_ms: 100     # this long first,
//!   multiplier: 2.0             # this many times longer each retry,
//!   max_backoff_ms: 5000        # at most this long,
//!   jitter: 0.2                 # more or less up to this fraction of it at random
//!   suspend_after: 128          # an event handler stopped for good on this many
//!                               # streams is suspended until an operator resumes
//!                               # it (at least 1)
//!   dead_letter_after_crashes: 16 # an event over which its handler crashed this
//!                               # often is a dead letter (0: never, it is tried
//!                               # until it is handled)
//! ```
//!
//! An event whose failure can pass is tried until it is handled, after pauses that grow
//! from 1 second to 10 minutes; no key changes that, `max_retries` least of all.
//!
//! - **Versioned.** The file is stamped `schema_version` ([`KEY`]), an
//!   unsigned integer that only increases, and this build reads version
//!   [`CURRENT`] alone. A newer file is refused (`angzarr-yaml-too-new`) and
//!   so is an older one (`angzarr-yaml-too-old`), each naming the version it
//!   has, never half-read. A file with no stamp (an empty or comment-only
//!   file among them) is read as the current version.
//! - **Strict.** Every mapping refuses a key it does not know, a missing
//!   required key (a component's `name`, `language` or `kind`) is refused,
//!   and so is a value outside a closed set (`kind`, `expose`)
//!   or of the wrong type (a `retry.max_race_runs` of 0 among them): each as an
//!   [`angzarr_yaml::versioned::LoadError`] whose problem names the key
//!   path where it goes wrong (`component[1].kind`, `retry.retries`).
//! - **`language`** is a closed set too, but of the languages the running
//!   application loads ([`Languages`]: the built-in ones, and its own),
//!   which this schema cannot know: angzarr-embedded-host checks it. Where a
//!   component runs is its language's to say ([`Language::placement`]).
//! - **Paths.** Every relative path in the file (`store.path`,
//!   `supervision.socket_dir`, a component's `dir` and its `launch`'s program)
//!   counts from the file's own folder ([`HostConfig::in_folder`]).
//!
//! - **Ports.** `listen` and `management_listen` are opened by the application's program,
//!   `angzarr-app`, and by no library crate: neither unless it is said. A host that reads
//!   this file and is not `angzarr-app` opens what it names itself, or nothing is open.
//!   **Warning:** nothing on them is encrypted, and nobody is asked who they are. Whoever
//!   reaches the one reads every stream that is exposed and sends its aggregate commands
//!   as anybody, and facts, which nothing can refuse; whoever reaches the other does what an operator can, deleting included.
//!   So name an address that only those reach who may: `127.0.0.1` is this machine's.
//! - **Variables.** Each key has an environment variable, made of its name, which goes
//!   before the file ([`HostConfig::from_yaml_and`]): `retry.max_retries` is
//!   `ANGZARR_RETRY_MAX_RETRIES`. The host hands them in; this crate reads none.
//!
//! A component's `kind` is required, with no default: `aggregate` (a
//! child serves `CommandHandlerService`), `policy` (`PolicyService`), `projector`
//! (`ProjectorService`) or `upcaster` (an upcaster, naming the aggregate it
//! `upcasts`; a child is a sidecar, decision 14.39, serving
//! `UpcasterService` and gRPC health).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

use angzarr_yaml::decode::{Expected, Range};
use angzarr_yaml::versioned::{LoadError, Loader, Migrations};
use serde::Deserialize;

pub use angzarr_yaml;

mod language;
pub mod variables;
pub use language::{Language, Languages, Launch, Placement, Unplaced, IN_PROCESS_LANGUAGE};

/// The config's file name, in the application's root.
pub const FILE_NAME: &str = "angzarr.yaml";

/// The document kind the loader's errors name.
pub const KIND: &str = "angzarr-host-config";

/// The root key the file's version is stamped under.
pub const KEY: &str = angzarr_yaml::versioned::DEFAULT_KEY;

/// The version this build reads and writes.
pub const CURRENT: u32 = 7;

/// The config's loader: kind [`KIND`], stamped under [`KEY`], reading
/// version [`CURRENT`] alone. It has no step from an older one: the file is
/// edited to the current keys, so no old key is read under a new meaning.
pub fn loader() -> Loader {
    Migrations::new(KIND, CURRENT)
        .build()
        .expect("a loader with no steps is whole")
}

/// The host's whole config. Every mapping refuses a key it does not know.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    /// The address and port that a client's calls are taken on; none is opened unless it
    /// is said. Port 0 takes a free one. **Warning:** nothing on it is encrypted, and
    /// nobody is asked who they are.
    #[serde(default, deserialize_with = "address")]
    pub listen: Option<SocketAddr>,
    /// The address and port that an operator's calls are taken on (its readiness, the dead
    /// letters, a stream's end); none is opened unless it is said. **Warning:** whoever
    /// reaches it does what an operator can, and is not asked who they are.
    #[serde(default, deserialize_with = "address")]
    pub management_listen: Option<SocketAddr>,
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

    /// This config, as one read from a file in `folder`, which a config's text
    /// ([`HostConfig::from_yaml`]) does not name: every relative path in it
    /// taken from there, so a config names the same store and children whatever
    /// directory it is read from. They are `store.path`,
    /// `supervision.socket_dir`, each component's `dir`, and its `launch`'s
    /// program when that is a relative path (`./serve.sh`, not `uv`, which is
    /// `PATH`'s to find). `folder` is the host's filesystem's path, which that
    /// filesystem places for the store and the sockets; `on_disk` is where it
    /// places it (`file_system::Fs::real_path`), for the children, which the
    /// system starts. An absolute path stays as it is. A file that is a link is
    /// in the folder it was named in, not in its target's.
    pub fn in_folder(mut self, folder: &Path, on_disk: &Path) -> HostConfig {
        self.store.path = folder.join(&self.store.path);
        if let Some(dir) = &mut self.supervision.socket_dir {
            *dir = folder.join(&*dir);
        }
        for component in &mut self.components {
            if let Some(dir) = &mut component.dir {
                *dir = on_disk.join(&*dir);
            }
            let launch = component.launch.iter_mut();
            for program in launch.filter_map(|launch| launch.first_mut()) {
                *program = placed(on_disk, program);
            }
        }
        self
    }
}

/// `program` as [`HostConfig::in_folder`] takes it from `folder`: as it is when
/// it names no directory, and where `folder` is no text a config could hold.
fn placed(folder: &Path, program: &str) -> String {
    let on_path = Path::new(program).components().count() < 2;
    let from_folder = folder.join(program).into_os_string().into_string();
    match from_folder {
        Ok(placed) if !on_path => placed,
        _ => program.to_string(),
    }
}

/// The text of a config at the [`CURRENT`] version holding `body`, the
/// YAML of its mappings (`component:`, `store:` and the rest), which
/// must not stamp a version itself: the stamp, then `body`.
pub fn stamped(body: &str) -> String {
    format!("{KEY}: {CURRENT}\n{body}")
}

/// The `retry` mapping: how the kernel retries a client's own command or fact whose
/// failure can pass (UNAVAILABLE, ABORTED, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED and the
/// like), with exponential backoff and jitter, before it answers the failure; and when an
/// event is given up. Its defaults are the kernel's own (angzarr-embedded's
/// `OnRetryable`). Retrying is on with no config; `max_retries: 0` turns it off. Every key
/// has a default, so the mapping may be left out.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RetryConfig {
    /// Retries of a client's command or fact after the first attempt, then it is answered;
    /// 0 turns retrying off.
    pub max_retries: u32,
    /// Runs of a command stamped with the head it loaded while it loses its
    /// write to another write to its stream, the first included: the race
    /// re-run cap (decision 14.84), then it is given up,
    /// `RetryCapExhausted`. At least 1: there is no mode that
    /// hands a lost race back unrun, so a 0 is refused where the config
    /// gives it, at this key, as any value its type cannot hold.
    pub max_race_runs: NonZeroU32,
    /// The wait before the first retry.
    pub initial_backoff_ms: u64,
    /// What each retry's wait is the last one's times; below 1 it counts as 1.
    pub multiplier: f64,
    /// The longest wait between retries.
    pub max_backoff_ms: u64,
    /// The most each wait is moved either side at random, as a fraction
    /// of it, 0 to 1: a number outside that is refused where the config gives it.
    pub jitter: Fraction,
    /// How many streams an event handler may stop at, for good or by a crash,
    /// before it is suspended whole until an operator resumes it: one number for
    /// every handler of the application. At least 1, a 0 refused as
    /// `max_race_runs`' is.
    pub suspend_after: NonZeroU32,
    /// After how many crashes over one event that is a dead letter: one number for every
    /// handler of the application, and for an ingester's facts. 0, after no number of them:
    /// it is tried until it is handled. They are counted in memory, so a start counts anew.
    pub dead_letter_after_crashes: u32,
}

impl Default for RetryConfig {
    /// The kernel's own defaults.
    fn default() -> Self {
        RetryConfig {
            max_retries: 2,
            max_race_runs: NonZeroU32::new(10).expect("10 is not 0"),
            initial_backoff_ms: 100,
            multiplier: 2.0,
            max_backoff_ms: 5_000,
            jitter: Fraction::default(),
            suspend_after: NonZeroU32::new(128).expect("128 is not 0"),
            dead_letter_after_crashes: 16,
        }
    }
}

/// The `store` mapping: the application's SQLite store, and its storage
/// policy for snapshots.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct StoreConfig {
    /// The SQLite file, created when absent. `angzarr.db` by default. A
    /// relative path, the default included, is taken from the config file's
    /// folder by a host that reads the file, from the working directory in a
    /// config parsed from text ([`HostConfig::in_folder`]). A database that was
    /// made in another folder is not found there, and an empty one is begun:
    /// move it beside the config, or name it here.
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
    /// least 1: 100 by default.
    pub every: NonZeroU64,
    /// An aggregate's own, by its name, in place of `every`.
    pub aggregate: BTreeMap<String, AggregateSnapshots>,
}

impl Default for SnapshotsConfig {
    fn default() -> Self {
        SnapshotsConfig {
            every: const { NonZeroU64::new(100).unwrap() },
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
    /// The component's one name (decision 14.87), which need not be the
    /// aggregate it owns: its description says that.
    pub name: String,
    /// The language it is written in: one of the languages the application
    /// loads (`rust`, `python`, and any it adds), lowercase.
    pub language: String,
    /// What it is, required: `aggregate` (an aggregate or a process
    /// manager; a child serves `CommandHandlerService`), `policy`
    /// (`PolicyService`), `projector` (`ProjectorService`), `reactor`
    /// (`ReactorService`) or `upcaster` (a child is a sidecar, serving `UpcasterService` and
    /// gRPC health).
    pub kind: ComponentKindConfig,
    /// An upcaster's: the aggregate whose payloads it upcasts (decision
    /// 14.39); unset for every other kind.
    #[serde(default)]
    pub upcasts: Option<String>,
    /// A policy's, a projector's or a reactor's: how many streams it works on at once,
    /// one event of each. At least 1; unset, the kernel's own 8
    /// (`angzarr_embedded::DEFAULT_STREAMS_AT_ONCE`). A host refuses it for any other kind.
    #[serde(default)]
    pub streams_at_once: Option<NonZeroU16>,
    /// The command that starts its child, program first. Overrides the
    /// language's default (and its `entry`) entirely. A program that is a
    /// relative path is taken from the config file's folder by a host that
    /// reads the file, from the working directory in a config parsed from
    /// text ([`HostConfig::in_folder`]); its arguments pass as they are.
    #[serde(default)]
    pub launch: Option<Vec<String>>,
    /// The arguments after the language's default launch command: the
    /// module or entry point (`[-m, player.serve]`, `[player-serve]`).
    /// Unused when `launch` is given.
    #[serde(default)]
    pub entry: Vec<String>,
    /// The child's working directory; the application's when absent. A
    /// relative one is taken from the config file's folder by a host that
    /// reads the file, from the working directory in a config parsed from
    /// text ([`HostConfig::in_folder`]).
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
    /// `cover.aggregate`, the aggregate this component owns): nobody (`none`),
    /// this machine only (`loopback`) or the network (`ip`). Unsaid, it is as far as
    /// [`HostConfig::listen`] is reached, whose address is then the one choice; and
    /// without that, nobody. Only an aggregate may be exposed.
    #[serde(default)]
    pub expose: Option<Expose>,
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
    /// An aggregate (`CommandHandlerService`).
    Aggregate,
    /// A policy (`PolicyService`).
    Policy,
    /// A projector (`ProjectorService`).
    Projector,
    /// A reactor (`ReactorService`).
    Reactor,
    /// An upcaster sidecar (`UpcasterService` and gRPC health, decision
    /// 14.39) for the aggregate its component `upcasts`: no descriptor, no
    /// coordinator of its own.
    Upcaster,
}

impl ComponentKindConfig {
    /// Its form in the file: `aggregate`, `policy`, `projector`,
    /// `reactor` or `upcaster`.
    pub fn as_str(&self) -> &'static str {
        match self {
            ComponentKindConfig::Aggregate => "aggregate",
            ComponentKindConfig::Policy => "policy",
            ComponentKindConfig::Projector => "projector",
            ComponentKindConfig::Reactor => "reactor",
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
    /// socket's health service; at least 1.
    pub handshake_timeout_ms: NonZeroU64,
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
    /// fails retryably (`cause = timeout`). At least 1: none would fail every
    /// call.
    pub call_timeout_ms: NonZeroU64,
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
    /// here, it overrides that one, a relative path taken as `store.path` is.
    /// A Unix socket's path is at most 103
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
            handshake_timeout_ms: ms(30_000),
            initial_backoff_ms: ms(1_000),
            max_backoff_ms: ms(120_000),
            shutdown_grace_ms: 5_000,
            terminate_grace_ms: 2_000,
            call_timeout_ms: ms(30_000),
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
                &Range {
                    from: 1.0,
                    to: None,
                },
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
                &Range {
                    from: 0.0,
                    to: Some(1.0),
                },
            )
        })
    }
}

/// An address and a port, if one is said.
fn address<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Option<SocketAddr>, D::Error> {
    let Some(text) = Option::<String>::deserialize(from)? else {
        return Ok(None);
    };
    text.parse().map(Some).map_err(|_| {
        serde::de::Error::invalid_value(serde::de::Unexpected::Str(&text), &Expected::Address)
    })
}

/// A default of `millis`, never 0.
fn ms(millis: u64) -> NonZeroU64 {
    NonZeroU64::new(millis).expect("a default is not 0")
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
