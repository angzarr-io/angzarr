//! The schema of an angzarr-embedded application's host config,
//! `angzarr.yaml` ([`FILE_NAME`]): the application's components, and how each one that is
//! a program of its own is launched. The CLI writes it once, beside
//! the thin `main.rs` it generates, and it is the user's from then on;
//! angzarr-embedded-host runs it, and the CLI's `lint app` holds the
//! generated code to it. Both read it here, through one [`loader`].
//!
//! ```yaml
//! schema_version: 7
//! listen: 127.0.0.1:50051       # a client's calls are taken here; no port
//!                               # unless it is said
//! management_listen: 127.0.0.1:50052  # an operator's calls, likewise
//! components:                   # each by its own name, as the program registers
//!                               # it, or as the launched one describes itself
//!   agg-table:                  # no `launch`: it runs inside this program
//!     expose: loopback          # reachable through the host's listener from
//!                               # this machine; ip from the network; none from
//!                               # nowhere. By default ip with `listen`, else none
//!   policy-table-player: {}     # inside this program too
//!   agg-scheduler: {}           # and what a package of it brings
//!   agg-player:                 # a program of its own: its whole launch command
//!     launch: [uv, run, --locked, python, -m, player, agg-player]
//!     dir: aggregates/player    # from this file's folder
//!     inherit_env: false        # `env` alone (true, the default: the
//!                               # host's environment beneath `env`)
//!     upcaster:                 # what brings its old events to their present
//!                               # form, a program too; `dir`, `env` and
//!                               # `inherit_env` as above
//!       launch: [uv, run, --locked, python, -m, player, agg-player-upcaster]
//!   policy-table-dealer:
//!     streams_at_once: 20       # its events of so many streams at once; 8 unless
//!                               # said; a projector's and a reactor's too
//!     handle_from: 2027-01-01T00:00:00Z   # nothing older; a reactor's too
//!   agg-dealer:
//!     launch: [./bin/dealer]
//! supervision:
//!   handshake_timeout_ms: 10000
//!   health_check_interval_ms: 5000  # a grpc.health.v1 Check of each child,
//!   health_check_deadline_ms: 2000  # answered SERVING within this, or it is
//!                                   # unhealthy;
//!   unhealthy_grace_ms: 15000       # unhealthy this long, it is restarted,
//!   unhealthy_restart_limit: 3      # at most this often, then left down,
//!   unhealthy_reset_ms: 600000      # the count clearing once a child is
//!                                   # healthy this long, unbroken
//!   start_poll_ms: 20               # a starting child checked this often, and
//!                                   # one whose connection closed dialled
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
//!   required key (an upcaster's `launch`) is refused,
//!   and so is a value outside a closed set (`expose`)
//!   or of the wrong type (a `retry.max_race_runs` of 0 among them): each as an
//!   [`angzarr_yaml::versioned::LoadError`] whose problem names the key
//!   path where it goes wrong (`components.agg-table.expose`, `retry.retries`).
//! - **Where a component runs** is what its `launch` says: a child with it, inside the
//!   application's program without. What kind of component it is, it says itself.
//! - **Paths.** Every relative path in the file (`store.path`,
//!   `supervision.socket_dir`, the `dir` of a component or an upcaster, and the program of
//!   its `launch`)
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

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

use angzarr_yaml::decode::{Expected, Range};
use angzarr_yaml::versioned::{LoadError, Loader, Migrations};
use jiff::Timestamp;
use serde::Deserialize;

pub use angzarr_yaml;

pub mod variables;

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
    /// The components of the application, those inside its program and those launched, each
    /// by its own name, in the file's order: a source's policies run in it. None listed,
    /// they are those of the program.
    #[serde(default, deserialize_with = "in_order")]
    pub components: Vec<(String, ComponentConfig)>,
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
        for (_, component) in &mut self.components {
            let launch = component.launch.as_deref_mut().unwrap_or_default();
            in_place(on_disk, &mut component.dir, launch);
            if let Some(upcaster) = &mut component.upcaster {
                in_place(on_disk, &mut upcaster.dir, &mut upcaster.command);
            }
        }
        self
    }

    /// The entry of the component `name`.
    pub fn component(&self, name: &str) -> Option<&ComponentConfig> {
        let mut entries = self.components.iter();
        let (_, entry) = entries.find(|(its, _)| its == name)?;
        Some(entry)
    }

    /// Each entry without a `launch` that says what goes with one, by its name, and the
    /// first such key of it: that does nothing.
    pub fn without_launch(&self) -> impl Iterator<Item = (&str, &'static str)> {
        let entries = self.components.iter();
        entries.filter_map(|(name, entry)| {
            let said = [
                ("dir", entry.dir.is_some()),
                ("env", !entry.env.is_empty()),
                ("inherit_env", entry.inherit_env.is_some()),
            ];
            let (key, _) = said.into_iter().find(|(_, said)| *said)?;
            entry.launch.is_none().then_some((name.as_str(), key))
        })
    }

    /// Every program that it has launched, a component's before its upcaster's.
    pub fn programs(&self) -> Vec<Program> {
        let of = |(name, entry): &(String, ComponentConfig)| {
            let component = entry.launch.clone().map(|command| Program {
                name: name.clone(),
                upcasts: None,
                launch: Launch {
                    command,
                    dir: entry.dir.clone(),
                    env: entry.env.clone(),
                    inherit_env: entry.inherit_env.unwrap_or(inherits()),
                },
            });
            let upcaster = entry.upcaster.clone().map(|launch| Program {
                name: format!("{name}-upcaster"),
                upcasts: Some(name.clone()),
                launch,
            });
            component.into_iter().chain(upcaster)
        };
        self.components.iter().flat_map(of).collect()
    }
}

/// One program that a config has launched ([`HostConfig::programs`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Program {
    /// The component's name; its upcaster's is that with `-upcaster` after it.
    pub name: String,
    /// Of an upcaster, the component whose it is.
    pub upcasts: Option<String>,
    pub launch: Launch,
}

/// `dir`, and the program of `launch`, as [`HostConfig::in_folder`] takes them from
/// `folder`.
fn in_place(folder: &Path, dir: &mut Option<PathBuf>, launch: &mut [String]) {
    if let Some(dir) = dir {
        *dir = folder.join(&*dir);
    }
    if let Some(program) = launch.first_mut() {
        *program = placed(folder, program);
    }
}

/// The entries of a mapping, in the document's order.
fn in_order<'de, D: serde::Deserializer<'de>>(
    from: D,
) -> Result<Vec<(String, ComponentConfig)>, D::Error> {
    struct Entries;
    impl<'de> serde::de::Visitor<'de> for Entries {
        type Value = Vec<(String, ComponentConfig)>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            serde::de::Expected::fmt(&Expected::Mapping, f)
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            std::iter::from_fn(|| map.next_entry().transpose()).collect()
        }
    }
    from.deserialize_map(Entries)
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
/// YAML of its mappings (`components:`, `store:` and the rest), which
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

/// One component's entry, whose key is the component's own name: the one it is registered
/// by, or describes itself by. Every key has a default, so an entry may be `{}`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ComponentConfig {
    /// The whole command that starts it as a child, program first; without one it runs
    /// inside the application's program. A program that is a
    /// relative path is taken from the config file's folder by a host that
    /// reads the file, from the working directory in a config parsed from
    /// text ([`HostConfig::in_folder`]); its arguments pass as they are.
    #[serde(deserialize_with = "said")]
    pub launch: Option<Vec<String>>,
    /// The child's `dir` ([`Launch::dir`]). It, `env` and `inherit_env` go with a `launch`:
    /// a host refuses an entry that has one of them and no `launch`.
    #[serde(deserialize_with = "said")]
    pub dir: Option<PathBuf>,
    /// The child's `env` ([`Launch::env`]).
    pub env: BTreeMap<String, String>,
    /// The child's `inherit_env` ([`Launch::inherit_env`]), true when unsaid.
    #[serde(deserialize_with = "said")]
    pub inherit_env: Option<bool>,
    /// A policy's, a projector's or a reactor's: how many streams it works on at once, one
    /// event of each. At least 1; unset, the kernel's own 8
    /// (`angzarr_embedded::DEFAULT_STREAMS_AT_ONCE`). A host refuses it for any other kind.
    #[serde(deserialize_with = "said")]
    pub streams_at_once: Option<NonZeroU16>,
    /// A policy's or a reactor's: from when on it handles what is recorded, a fixed date
    /// and time with its zone, as `2027-01-01T00:00:00Z`, the same at every start; unset,
    /// the whole history, with a reactor's acts. It is given before the component first
    /// runs (angzarr-embedded-host's `AppBuilder::component_handles_from` says what a later
    /// one does). A host refuses it for any other kind.
    #[serde(deserialize_with = "instant")]
    pub handle_from: Option<Timestamp>,
    /// The program that brings the component's old events, and the commands and facts sent
    /// to it, to their present form (decision 14.39), a child beside the component wherever
    /// that runs. An upcaster that is compiled in is registered beside its aggregate and
    /// stands nowhere here.
    #[serde(deserialize_with = "said")]
    pub upcaster: Option<Launch>,
    /// Who may send it commands from outside the application, through the
    /// host's one listener (`CommandHandlerCoordinatorService`, routed by
    /// `cover.aggregate`, the aggregate this component owns): nobody (`none`),
    /// this machine only (`loopback`) or the network (`ip`). Unsaid, it is as far as
    /// [`HostConfig::listen`] is reached, whose address is then the one choice; and
    /// without that, nobody. Only an aggregate may be exposed.
    #[serde(deserialize_with = "said")]
    pub expose: Option<Expose>,
}

/// A key that is there, and so says something: one with nothing after it is refused.
fn said<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    from: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(from).map(Some)
}

/// How a program of its own is launched: an upcaster's entry, and what a component's comes
/// to ([`HostConfig::programs`]).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Launch {
    /// The whole command, program first ([`ComponentConfig::launch`]). An upcaster's entry
    /// that says none has an empty one, which the host refuses as any other.
    #[serde(rename = "launch", default)]
    pub command: Vec<String>,
    /// The child's working directory; the application's when absent. A
    /// relative one is taken from the config file's folder by a host that
    /// reads the file, from the working directory in a config parsed from
    /// text ([`HostConfig::in_folder`]).
    #[serde(default, deserialize_with = "said")]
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
}

/// An entry's `inherit_env` when it leaves it out: the host's environment is inherited.
fn inherits() -> bool {
    true
}

/// An entry's `expose`: from how far a command may reach the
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
    /// enough, else `/tmp`; never `$TMPDIR`, which may be deep). In one that
    /// others may enter, as `/tmp` is, each socket has a private folder of its own,
    /// removed with it. Named
    /// here, it overrides that one, and is used as it is: a component in Rust
    /// serves only in a private one (mode 0700). A relative path is
    /// taken as `store.path` is. A Unix socket's path is at most 103
    /// bytes, so the host refuses a directory too long to hold its socket
    /// names.
    pub socket_dir: Option<PathBuf>,
    /// How often a starting child is tried, its socket connected and its
    /// health checked, beside its check interval, until it is ready; and one
    /// that lives on after its connection closed, until it is connected to
    /// again. At least 1.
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

/// A date and time with its zone, which is there, as [`said`] is.
fn instant<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Option<Timestamp>, D::Error> {
    /// By [`Expected::Instant`]'s token.
    #[derive(Deserialize)]
    #[serde(rename = "date-and-time")]
    struct Text(String);
    let Text(text) = Text::deserialize(from)?;
    text.parse().map(Some).map_err(|_| {
        serde::de::Error::invalid_value(serde::de::Unexpected::Str(&text), &Expected::Instant)
    })
}

/// A default of `millis`, never 0.
fn ms(millis: u64) -> NonZeroU64 {
    NonZeroU64::new(millis).expect("a default is not 0")
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
