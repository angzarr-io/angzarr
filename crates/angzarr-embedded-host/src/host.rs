//! The host: launches every remote component of a [`HostConfig`], waits for
//! it to report SERVING on the socket the host chose, describes it, and
//! hands back a handler of its
//! kind (a [`RemoteCommandHandler`] per aggregate, a
//! [`RemotePolicyHandler`] per policy, a [`RemoteProjectorHandler`] per
//! projector, a [`RemoteReactorHandler`] per reactor) to register with
//! the application's registry beside its in-process ones. Then it
//! supervises: a child that
//! exits is restarted at once, then after a backoff that grows while
//! restarts fail, and one unhealthy past its grace is restarted after the
//! same backoff, growing with each restart for liveness its component has
//! counted (decision 14.164, C-1205; [`crate::vitals::restart_delay`]: 1 s,
//! times 1.6 each, at most 120 s, each the config's to set, jittered up to
//! a fifth either side from the host's randomness, [`Host::launcher`]),
//! up to its limit;
//! while it is down its handler's dispatch is retryable
//! ([`crate::is_retryable`]). A restarted child is described again, and its
//! component registered by its new descriptor before it is published
//! (C-0563): a registered aggregate's whole descriptor is replaced, and a
//! child describing another component (another name or kind, or a policy,
//! projector or reactor declared otherwise) is not published.
//!
//! Every child's gRPC health (`grpc.health.v1`) serves two named statuses,
//! which the child protocol has every child serve (decisions 14.63 and
//! 14.164; [`crate::vitals`]): its liveness, `angzarr-liveness`, is checked
//! every `health_check_interval_ms` with a `Check` given
//! `health_check_deadline_ms`, and, where the child serves `Watch`, both
//! it and its readiness, `angzarr-readiness`, are watched from when it is
//! ready on. A child is up while it is running and both, as last seen, are
//! SERVING, and down (its calls retryable, cause `not-serving`) while
//! either is not, a check unanswered within its deadline included, its
//! liveness down only once it has failed `liveness_failure_threshold`
//! times in a row (C-1202: fewer change nothing); a watch
//! that ends reports nothing more. Only its liveness counts towards its
//! grace: a child not ready is withdrawn and never restarted for it. A
//! child the host is stopping is watched no more, so its liveness going
//! down as it stops restarts nothing, and a stop told is heeded before any
//! launch (C-1203). A
//! child whose health answers either name NOT_FOUND, or UNIMPLEMENTED,
//! breaks the protocol: refused at its start at once, and once it is up,
//! logged (`EMBEDDED_REASON_CHILD_NOT_SERVING`), stopped, and none launched
//! again, as past its restart limit.
//! A child is ready once a `Check` of its readiness answers SERVING on the
//! socket path the host chose (`ANGZARR_SOCKET`), within the start limit,
//! and only then is it described (child-protocol.md §2; decision 14.80:
//! there is no handshake line); an upcaster
//! sidecar is ready once it answers its health at all, and may come up
//! down: it is described each time its health turns SERVING, and counts as
//! unreachable until it is (decision 14.155). A child down for `unhealthy_grace_ms`, unbroken, is stopped
//! at the first check (or watch report) past it and launched again after
//! the restart backoff's delay, up to `unhealthy_restart_limit` times for its component, a count
//! that clears once its child has been healthy for `unhealthy_reset_ms`,
//! unbroken (decision 14.67); past the limit, it is stopped and none
//! launched, its calls retryable (cause `not-running`) until the host ends. A call in flight on a child that
//! is stopped fails retryably, and is never sent again.
//!
//! A host that keeps its store in the config's own file calls angzarr-app's `run`,
//! which holds the
//! in-process registrations to the config's listing; by hand, in
//! outline:
//!
//! ```
//! # use std::{path::PathBuf, sync::Arc, time::Duration};
//! # use angzarr_embedded::{testing::MemoryStore, Misconfigured, Registry, Spawn};
//! # use angzarr_embedded_host::{config, Configured, Host, HostError, TokioTime};
//! # async fn by_hand(
//! #     path: PathBuf,
//! #     socket_dir: PathBuf,
//! #     fs: Arc<dyn file_system::Fs>,
//! #     store: Arc<MemoryStore>,
//! #     spawn: Arc<dyn Spawn>,
//! #     register: fn(&mut Registry) -> Result<(), Misconfigured>,
//! #     within: Duration,
//! # ) -> Result<(), HostError> {
//! let config = config::read(&*fs, &path)?;
//! let time = TokioTime::new();
//! let launcher = Host::launcher(config.clone(), socket_dir, fs, time.clone());
//! let host = launcher.spawn_on(spawn.clone()).start().await?;
//! // `register`: the generated in-process components; the App registers
//! // every remote one with them, by its kind.
//! let app = Configured::of(&config, host, register).await?;
//! let app = app.stores(store, time).spawn_on(spawn).start().await?;
//! // ... app.handle(book) for any aggregate;
//! app.shutdown(within).await; // or drop it: the children are told to stop
//! # Ok(())
//! # }
//! ```
//!
//! The host has no runtime and no thread of its own: [`Launcher::start`]
//! hands each child's supervisor, and the copy of each child's output it
//! routes into a writer, to the spawner it is given
//! ([`Launcher::spawn_on`]), else to a [`TokioSpawn`] on the runtime it is
//! awaited on, and awaits each child's coming up. Those tasks use tokio's
//! process, timer and socket drivers, so the spawner runs them within a
//! tokio runtime. A remote component's calls are not the host's: each is
//! awaited on the caller's runtime, which must be tokio's, with its timer.
//! [`Host::shutdown`] stops the children and awaits their ends; dropping
//! the host tells every supervisor to stop its child and returns at once,
//! the stops left to the supervisors on the host's executor (a runtime
//! shut down first kills the children: they are killed on drop).

use std::ffi::OsStr;
use std::fs::DirBuilder;
use std::future::Future;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use coded_diagnostic::Report;
use file_system::Fs;
use os::Mode;

use angzarr_embedded::angzarr_ports::metrics::{self, Metrics};
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::{Misconfigured, Registry, Spawn, Time};
use angzarr_proto::v1 as pb;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::oneshot;

use crate::attach::Place;
use crate::children::{Children, Running};
use crate::config::{HostConfig, Launch, Program, Supervision};
use crate::error::HostError;
use crate::origins::Origins;
use crate::output::{copied, stdio, ChildOutput, Stream, ToStderr};
use crate::remote::{
    causes, Link, RemoteCommandHandler, RemotePolicyHandler, RemoteProjectorHandler,
    RemoteReactorHandler, RemoteUpcaster, Timed,
};
use crate::rpc::{self, connect_once, Made};
use crate::spawn::TokioSpawn;
pub use crate::vitals::Verdict;
use crate::vitals::{alive, asked, not_alive, restart_delay, Answer, Clock, Vitals};
#[cfg(not(unix))]
pub(crate) use crate::without_unix::kill_group;
#[cfg(not(unix))]
use crate::without_unix::{spawn, terminate};
use angzarr_proto_component::v1::component_service_calls;
use angzarr_proto_component::v1::component_service_client::ComponentServiceClient;
use angzarr_proto_transport_embedded::child_protocol::{LIVENESS_SERVICE, READINESS_SERVICE};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

/// The environment variable the host sets to the socket path it chose, the
/// spec's (angzarr-proto-transport-embedded's `child_protocol`; decision
/// 14.64): the child serves gRPC there.
pub const SOCKET_ENV: &str = angzarr_proto_transport_embedded::child_protocol::SOCKET_ENV;

/// How a child ended at shutdown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildExit {
    /// It exited by itself once its stdin was closed: its exit code, `None`
    /// when a signal ended it.
    Exited(Option<i32>),
    /// It outlived its stdin's grace, and exited once sent SIGTERM.
    Terminated,
    /// It outlived SIGTERM's grace too, and was killed (SIGKILL), or its
    /// kill failed, which is logged (`angzarr_embedded::log::CHILD`).
    Killed,
    /// No child was running (it had exited and was waiting to be
    /// restarted).
    NotRunning,
    /// It was a process that something else runs, attached to
    /// ([`Host::attach`]): let go of, and left as it was.
    LetGo,
}

impl ChildExit {
    /// How it ended, as an arg: `exited` (with a status), `signalled`
    /// (exited by itself, a signal its end), `terminated`, `killed`,
    /// `not-running` or `let-go`.
    pub fn ended(self) -> &'static str {
        match self {
            ChildExit::Exited(Some(_)) => "exited",
            ChildExit::Exited(None) => "signalled",
            ChildExit::Terminated => "terminated",
            ChildExit::Killed => "killed",
            ChildExit::NotRunning => "not-running",
            ChildExit::LetGo => "let-go",
        }
    }
}

/// The running host: its children and their handlers. Dropping it tells
/// each child's supervisor to stop it, and returns without waiting;
/// [`Host::shutdown`] waits.
pub struct Host {
    aggregates: Vec<Supervised>,
    /// The runtime's conditions that a process attached to is among
    /// ([`Host::attach`]): none for children.
    pub(crate) conditions: Option<RuntimeConditions>,
    children: Children,
}

/// A [`Host`] about to start ([`Host::launcher`]): its config, the
/// directory its host gave for the children's sockets, the filesystem it
/// gave for their files and its time; and the
/// spawner its tasks are handed to, and what its supervisors measure
/// through, each the default until set.
pub struct Launcher {
    config: HostConfig,
    socket_dir: PathBuf,
    fs: Arc<dyn Fs>,
    spawn: Option<Arc<dyn Spawn>>,
    output: Arc<dyn ChildOutput>,
    time: Arc<dyn Time>,
    observer: Observer,
    metrics: Option<Arc<dyn Metrics>>,
    origins: Origins,
}

impl Launcher {
    /// The environment variables of this program that the config was read from
    /// ([`crate::config::WithVariables::origins`]). An error is told by them
    /// ([`Origins::told`]), and no child inherits them: one that is an application of
    /// angzarr's itself would take them for its own settings, and open this one's store.
    /// What a component's `env` names it is given all the same.
    pub fn read_from(mut self, origins: Origins) -> Launcher {
        self.origins = origins;
        self
    }

    /// The host's spawner, which runs its supervisors and the copies of its
    /// children's output: until given, a [`TokioSpawn`] on the runtime
    /// [`Launcher::start`] is awaited on. It runs them within a tokio
    /// runtime, whose process, timer and socket drivers they use.
    pub fn spawn_on(mut self, spawn: Arc<dyn Spawn>) -> Launcher {
        self.spawn = Some(spawn);
        self
    }

    /// Where its children's output goes, by component and stream:
    /// [`ToStderr`] until given.
    pub fn output(mut self, output: Arc<dyn ChildOutput>) -> Launcher {
        self.output = output;
        self
    }

    /// The host's observer of its supervisors, told of each child what
    /// happens to it ([`SupervisorEvent`]): among others why a child
    /// launched again failed, why a running one was stopped as
    /// misconfigured, and each restart delay. Each is logged whether or
    /// not it is observed. Until given, none.
    pub fn observed_by(mut self, observer: Observer) -> Launcher {
        self.observer = observer;
        self
    }

    /// What its supervisors measure through (angzarr-ports' metrics
    /// port): each child launched again that fails to come up, per
    /// component and failure code (`angzarr.relaunch_failed`,
    /// angzarr-project's `health.md` §8), counted before the observer is
    /// told of it. Until given, the kernel's default
    /// ([`angzarr_embedded::DEFAULT_METRICS`]): the global OpenTelemetry
    /// meter provider's with the `opentelemetry` feature, else nothing.
    pub fn metrics(mut self, metrics: Arc<dyn Metrics>) -> Launcher {
        self.metrics = Some(metrics);
        self
    }

    /// The host, started: see [`Host::start`]. Refused
    /// ([`HostError::NoRuntime`]) when it is given no spawner and is not
    /// awaited on a tokio runtime.
    pub async fn start(self) -> Result<Host, HostError> {
        let spawn = match self.spawn {
            Some(spawn) => spawn,
            None => {
                let runtime =
                    tokio::runtime::Handle::try_current().map_err(|_| HostError::NoRuntime)?;
                Arc::new(TokioSpawn::new(runtime))
            }
        };
        let origins = Arc::new(self.origins);
        let launched = Launched {
            fs: self.fs,
            spawn,
            output: self.output,
            time: self.time,
            observer: self.observer,
            metrics: self.metrics,
            origins: Arc::clone(&origins),
        };
        let started = Host::started(self.config, &self.socket_dir, launched);
        started.await.map_err(|error| origins.told(error))
    }
}

/// What a [`Launcher`] starts its host with, beside the config.
struct Launched {
    fs: Arc<dyn Fs>,
    spawn: Arc<dyn Spawn>,
    output: Arc<dyn ChildOutput>,
    time: Arc<dyn Time>,
    observer: Observer,
    metrics: Option<Arc<dyn Metrics>>,
    origins: Arc<Origins>,
}

/// What a remote component is handed back as, by its kind.
#[derive(Clone)]
pub(crate) enum Hosted {
    Aggregate(RemoteCommandHandler),
    Policy(RemotePolicyHandler),
    Projector(RemoteProjectorHandler),
    Reactor(RemoteReactorHandler),
    Upcaster(RemoteUpcaster),
    /// Which angzarr calls nothing of: what it declares.
    Ingester(Box<pb::ComponentDescriptor>),
}

/// One remote component under supervision.
pub(crate) struct Supervised {
    /// Its name in the config: an entry's in `components`, or its upcaster's.
    pub(crate) name: String,
    pub(crate) hosted: Hosted,
    /// Tells the supervisor to stop the child; taken when sent.
    pub(crate) stop: Mutex<Option<oneshot::Sender<()>>>,
    /// How the child ended, once the supervisor has stopped it.
    pub(crate) ended: tokio::sync::Mutex<End>,
}

/// How a child ended, as its supervisor says it once.
pub(crate) enum End {
    Awaited(oneshot::Receiver<ChildExit>),
    Known(ChildExit),
}

impl End {
    async fn known(&mut self) -> ChildExit {
        let exit = match self {
            End::Awaited(ended) => ended.await.unwrap_or(ChildExit::NotRunning),
            End::Known(exit) => *exit,
        };
        *self = End::Known(exit);
        exit
    }
}

impl Host {
    /// Starts every program that `config` has launched and waits for each to come
    /// up: launched, its gRPC health watch reporting SERVING on the socket
    /// the host chose within the start limit ([`HostError::NotServing`],
    /// whose `status` is the last it reported, or `none`, a child serving
    /// no health or exiting first included), and described, by the name of its entry (one
    /// that says another is [`HostError::Descriptor`]; so is one that fails
    /// validation, a policy, projector or reactor naming no input aggregate among
    /// them, and an ingester, which its host calls nothing of; an upcaster, which belongs in
    /// its component's entry, is [`HostError::UpcasterApart`]; one that does not answer within
    /// the call timeout, [`HostError::Describe`]). What kind of component it is, it says
    /// there. An upcaster sidecar may
    /// come up not SERVING: it is handed back down, its upcasts retryable,
    /// until it reports SERVING and is described (decision 14.155). A `launch` with no
    /// program in it is refused before
    /// any child starts ([`HostError::EmptyLaunch`]), and so is what goes with a `launch`
    /// where there is none ([`HostError::NoLaunch`]). The components in the program are
    /// left to the
    /// caller. Refused, with every child already started stopped again,
    /// when any child fails to come up
    /// the first time. Its children's sockets go in `config`'s
    /// `supervision.socket_dir` when it names one, else in `socket_dir`,
    /// the directory its host gives, on `fs`, the host's filesystem, and its
    /// supervisors run on `time`, the host's ([`Host::launcher`]). Its supervisors
    /// run on a [`TokioSpawn`] of the runtime it is awaited on:
    /// [`Host::launcher`] sets another.
    pub async fn start(
        config: HostConfig,
        socket_dir: impl Into<PathBuf>,
        fs: Arc<dyn Fs>,
        time: impl Time + 'static,
    ) -> Result<Host, HostError> {
        Host::launcher(config, socket_dir, fs, time).start().await
    }

    /// A host of `config` to start ([`Launcher::start`]), its
    /// spawner and children's output set first if they are not the
    /// defaults. Its children's sockets go in the directory `config`
    /// names (`supervision.socket_dir`), else in `socket_dir`: the
    /// application's host chooses it (angzarr-app: the runtime
    /// directory or `/tmp`), as the library reads no environment and knows
    /// no well-known path. In `socket_dir`, where others may enter it, as they may
    /// `/tmp`, each child's socket has a private folder of its own, removed with it:
    /// a component in Rust serves in no other. One the config names is used as it is.
    /// `fs` is the host's filesystem, which its
    /// children's socket files are on: each child is told to serve, and is
    /// reached, where `fs` places its socket, and its file is removed
    /// there. `time` is the host's ([`Time`]), which its supervisors run on:
    /// their health checks' intervals, deadlines and graces, a child's start
    /// limit, a call's timeout, its stop's graces, and the restart backoff,
    /// which waits on it and draws its jitter from it (C-1205): a draw uniform
    /// in `[0, 1)`, 0 the least delay, 0.5 the backoff's own, near 1 the most.
    /// Either directory is refused at start when too long to
    /// hold the socket names ([`HostError::SocketDirTooLong`]).
    pub fn launcher(
        config: HostConfig,
        socket_dir: impl Into<PathBuf>,
        fs: Arc<dyn Fs>,
        time: impl Time + 'static,
    ) -> Launcher {
        Launcher {
            config,
            socket_dir: socket_dir.into(),
            fs,
            spawn: None,
            output: Arc::new(ToStderr),
            time: Arc::new(time),
            observer: unobserved(),
            metrics: None,
            origins: Origins::default(),
        }
    }

    /// A host of no remote components: an application whose components are
    /// all in process.
    pub fn none() -> Host {
        Host {
            aggregates: Vec::new(),
            conditions: None,
            children: Children::default(),
        }
    }

    /// The component `name`, whose business process something else runs, as
    /// Kubernetes does, and which serves at `place`: to be attached to
    /// ([`Attach::start`](crate::Attach::start)), never started, stopped or
    /// restarted. The platform names the component; what kind it is, and its
    /// version, the process says ([`crate::attach`]). `time` is the host's, which
    /// its pauses and the limit of its calls are measured on.
    pub fn attach(
        name: impl Into<String>,
        place: crate::Place,
        time: impl Time + 'static,
    ) -> crate::Attach {
        crate::Attach::new(Some(name.into()), place, Arc::new(time))
    }

    /// [`Host::attach`], whichever component the process says it is: for a
    /// coordinator that has one process beside it and nothing else, so that a name
    /// would only repeat what the process says. Until its first description is taken
    /// it is told of by its place; from then on it is held to that name.
    pub fn attach_any(place: crate::Place, time: impl Time + 'static) -> crate::Attach {
        crate::Attach::new(None, place, Arc::new(time))
    }

    /// The host of one component whose process was attached to, and its upcaster's if it
    /// has one, among `conditions`.
    pub(crate) fn attached(components: Vec<Supervised>, conditions: RuntimeConditions) -> Host {
        Host {
            aggregates: components,
            conditions: Some(conditions),
            children: Children::default(),
        }
    }

    /// The host of `config`'s remote components, each supervisor handed to
    /// `launched`'s spawner, its child's output routed by its output, on
    /// its time and told to its observer.
    async fn started(
        config: HostConfig,
        given: &Path,
        launched: Launched,
    ) -> Result<Host, HostError> {
        let Launched {
            fs,
            spawn,
            output,
            time,
            observer,
            metrics,
            origins,
        } = launched;
        let programs = config.programs();
        if let Some(empty) = (programs.iter()).find(|one| one.launch.command.is_empty()) {
            return Err(empty_launch(&empty.name));
        }
        if let Some((name, setting)) = config.without_launch().next() {
            return Err(HostError::NoLaunch {
                aggregate: name.to_string(),
                setting,
            });
        }
        let socket_dir = socket_dir(&*fs, config.supervision.socket_dir.as_deref(), given)?;
        // Dropped part-way (its caller gone), the host tells every
        // supervisor it has to stop, and one it has not taken yet sees its
        // stop dropped: either way every child started is stopped.
        let mut host = Host::none();
        for Program {
            name,
            upcasts,
            launch,
        } in programs
        {
            let link = Arc::new(Link::default());
            let (stop, stopped) = oneshot::channel();
            let (up, came_up) = oneshot::channel();
            let (end, ended) = oneshot::channel();
            let supervisor = Supervisor {
                aggregate: name.clone(),
                sidecar: upcasts.is_some(),
                launch,
                supervision: config.supervision.clone(),
                socket_dir: socket_dir.clone(),
                fs: fs.clone(),
                link: link.clone(),
                output: output.clone(),
                spawn: spawn.clone(),
                time: time.clone(),
                observer: observer.clone(),
                metrics: metrics.clone(),
                origins: Arc::clone(&origins),
                children: host.children.clone(),
            };
            spawn.spawn(Box::pin(async move {
                let _ = end.send(supervisor.run(stopped, up).await);
            }));
            let error = match came_up.await {
                Ok(Ok(descriptor)) => {
                    let call_timeout =
                        Duration::from_millis(config.supervision.call_timeout_ms.get());
                    let timed = (call_timeout, time.clone());
                    let hosted = match upcasts {
                        Some(component) => Hosted::Upcaster(RemoteUpcaster::new(
                            name.clone(),
                            component,
                            link,
                            timed,
                        )),
                        None => hosted(name.clone(), descriptor, link, timed),
                    };
                    host.aggregates.push(Supervised {
                        name,
                        hosted,
                        stop: Mutex::new(Some(stop)),
                        ended: tokio::sync::Mutex::new(End::Awaited(ended)),
                    });
                    continue;
                }
                Ok(Err(error)) => error,
                // The supervisor ended without a word: only the host's
                // executor dropping it (its runtime shutting down) does that.
                Err(_) => HostError::RuntimeGone,
            };
            // Its supervisor has stopped its child already; stop the rest.
            let _ = ended.await;
            host.shutdown().await;
            return Err(error);
        }
        Ok(host)
    }

    /// One handler per remote aggregate, in the config's order: not its
    /// policies or projectors.
    pub fn handlers(&self) -> Vec<RemoteCommandHandler> {
        self.aggregates
            .iter()
            .filter_map(|d| match &d.hosted {
                Hosted::Aggregate(handler) => Some(handler.clone()),
                _ => None,
            })
            .collect()
    }

    /// The handler of the remote aggregate named `aggregate`; `None` for the
    /// name of a component, of any kind.
    pub fn handler(&self, aggregate: &str) -> Option<RemoteCommandHandler> {
        let mut handlers = self.handlers().into_iter();
        handlers.find(|handler| handler.aggregate() == aggregate)
    }

    /// The handler of the remote policy listed as `name`.
    pub fn policy(&self, name: &str) -> Option<RemotePolicyHandler> {
        self.hosted(name).and_then(|hosted| match hosted {
            Hosted::Policy(handler) => Some(handler.clone()),
            _ => None,
        })
    }

    /// The handler of the remote projector listed as `name`.
    pub fn projector(&self, name: &str) -> Option<RemoteProjectorHandler> {
        self.hosted(name).and_then(|hosted| match hosted {
            Hosted::Projector(handler) => Some(handler.clone()),
            _ => None,
        })
    }

    /// The handler of the remote reactor listed as `name`.
    pub fn reactor(&self, name: &str) -> Option<RemoteReactorHandler> {
        self.hosted(name).and_then(|hosted| match hosted {
            Hosted::Reactor(handler) => Some(handler.clone()),
            _ => None,
        })
    }

    /// The remote upcaster sidecar of `name`, its component's with `-upcaster` after it.
    pub fn upcaster(&self, name: &str) -> Option<RemoteUpcaster> {
        self.hosted(name).and_then(|hosted| match hosted {
            Hosted::Upcaster(upcaster) => Some(upcaster.clone()),
            _ => None,
        })
    }

    fn hosted(&self, name: &str) -> Option<&Hosted> {
        self.aggregates
            .iter()
            .find(|d| d.name == name)
            .map(|d| &d.hosted)
    }

    /// Registers every remote component into `registry`: an aggregate's
    /// handler as the aggregate that its component owns (the kernel then
    /// dispatches that aggregate's commands, and its policies' steps into it,
    /// through the child: `Kernel::handle_any`); a policy or a reactor beside every
    /// other of its source; a projector of its sources; an ingester by what it
    /// declares; and, last, an
    /// upcaster sidecar as the port its aggregate's inputs are upcast through
    /// (decision 14.39), which aggregate the caller registers first if it is
    /// in-process, by its last description if it has one (a refused one
    /// leaves it unreachable, the refusal logged; decision 14.155). In-process components are registered by the caller as
    /// ever. Refused as the registry refuses a component: an aggregate
    /// registered already, a descriptor with no state or program version, a
    /// policy, projector or reactor of a name registered already, an upcaster of
    /// what is not registered.
    pub fn register(&self, registry: &mut Registry) -> Result<(), Misconfigured> {
        self.register_components(registry)?;
        self.register_upcasters(registry)
    }

    /// [`Host::register`] of all but the upcasters.
    pub(crate) fn register_components(&self, registry: &mut Registry) -> Result<(), Misconfigured> {
        for component in &self.aggregates {
            match &component.hosted {
                Hosted::Aggregate(handler) => {
                    // Under the lock the supervisor describes a restarted
                    // child under: registered by the current child's
                    // descriptor, and every later one's replaces it.
                    let mut registered = handler.link().registered();
                    let description = registry.described_handler(
                        handler.aggregate(),
                        handler.clone(),
                        registered.descriptor.clone(),
                    )?;
                    registered.description = Some(description);
                }
                Hosted::Policy(handler) => {
                    registry.described_policy(handler.descriptor(), handler.clone())?;
                }
                Hosted::Projector(handler) => {
                    registry.described_projector(handler.descriptor(), handler.clone())?;
                }
                Hosted::Reactor(handler) => register_reactor(registry, handler)?,
                Hosted::Ingester(descriptor) => {
                    registry.described_ingester(pb::ComponentDescriptor::clone(descriptor))?;
                }
                Hosted::Upcaster(_) => {}
            }
        }
        Ok(())
    }

    /// [`Host::register`] of the upcasters: each one's component, a remote one or one in the
    /// program, is registered by now.
    pub(crate) fn register_upcasters(&self, registry: &mut Registry) -> Result<(), Misconfigured> {
        for component in &self.aggregates {
            if let Hosted::Upcaster(upcaster) = &component.hosted {
                register_sidecar(registry, upcaster)?;
            }
        }
        Ok(())
    }

    /// The processes that it started, for a program that ends at once, in no order.
    pub fn children(&self) -> Children {
        self.children.clone()
    }

    /// The names of its remote components that are called: all but an ingester.
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        let called = |one: &&Supervised| !matches!(one.hosted, Hosted::Ingester(_));
        let called = self.aggregates.iter().filter(called);
        called.map(|component| component.name.as_str())
    }

    /// Stops supervising and stops every child: closes its stdin, waits up
    /// to the shutdown grace for it to exit, and kills it if it has not.
    /// How each ended, by aggregate, in the config's order; asked again, the same.
    pub async fn shutdown(&self) -> Vec<(String, ChildExit)> {
        self.signal_all();
        let mut exits = Vec::new();
        for supervised in &self.aggregates {
            let exit = supervised.ended.lock().await.known().await;
            exits.push((supervised.name.clone(), exit));
        }
        exits
    }

    /// Tells every supervisor to stop its child, all at once.
    fn signal_all(&self) {
        for aggregate in &self.aggregates {
            let mut stop = aggregate
                .stop
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(stop) = stop.take() {
                let _ = stop.send(());
            }
        }
    }
}

/// `reactor` registered as it declares itself: idempotent or not.
fn register_reactor(
    registry: &mut Registry,
    reactor: &RemoteReactorHandler,
) -> Result<(), Misconfigured> {
    let descriptor = reactor.descriptor();
    match reactor.is_idempotent() {
        true => registry.idempotent_reactor(descriptor, reactor.clone())?,
        false => registry.reactor(descriptor, reactor.clone())?,
    };
    Ok(())
}

/// `upcaster` registered as its component's sidecar, under the lock its
/// supervisor describes it under: by its child's description, if it has
/// one by now; later ones replace it.
fn register_sidecar(
    registry: &mut Registry,
    upcaster: &RemoteUpcaster,
) -> Result<(), Misconfigured> {
    let mut registered = upcaster.link().registered();
    let port = upcaster.within(registry);
    let of = port.upcasts().to_string();
    let description = registry.upcast_sidecar(&of, upcaster.configured(), port)?;
    if registered.descriptor != pb::ComponentDescriptor::default() {
        // A refusal leaves the sidecar unreachable, and is logged.
        let _ = description.replace(registered.descriptor.clone());
    }
    registered.upcaster = Some(description);
    Ok(())
}

/// What the remote component `name` is handed back as, by the kind that its
/// `descriptor` says.
pub(crate) fn hosted(
    name: String,
    descriptor: pb::ComponentDescriptor,
    link: Arc<Link>,
    timed: Timed,
) -> Hosted {
    use pb::component_descriptor::Kind;
    match &descriptor.kind {
        Some(Kind::Aggregate(_)) => {
            Hosted::Aggregate(RemoteCommandHandler::new(name, descriptor, link, timed))
        }
        Some(Kind::Policy(_)) => {
            Hosted::Policy(RemotePolicyHandler::new(name, descriptor, link, timed))
        }
        Some(Kind::Projector(_)) => {
            Hosted::Projector(RemoteProjectorHandler::new(name, descriptor, link, timed))
        }
        Some(Kind::Reactor(_)) => {
            Hosted::Reactor(RemoteReactorHandler::new(name, descriptor, link, timed))
        }
        // One of no kind that is a component's was refused ([`described_well`]).
        _ => Hosted::Ingester(Box::new(descriptor)),
    }
}

/// `component`'s `launch` with no program in it.
fn empty_launch(component: &str) -> HostError {
    HostError::EmptyLaunch {
        aggregate: component.to_string(),
    }
}

impl Drop for Host {
    /// Tells every supervisor to stop its child, and returns: it never
    /// waits, so it blocks no thread and no runtime. Each supervisor stops
    /// its child as [`Host::shutdown`] does, on the host's executor.
    fn drop(&mut self) {
        self.signal_all();
    }
}

/// Refuses a child that describes another component than `configured`, the one
/// its entry names ([`Misconfigured::DescriptorNotItsComponent`]).
fn its_component(
    configured: &str,
    descriptor: &pb::ComponentDescriptor,
) -> Result<(), Misconfigured> {
    if descriptor.name == configured {
        return Ok(());
    }
    let kind = angzarr_embedded::kind_of(descriptor);
    Err(Misconfigured::DescriptorNotItsComponent {
        component: configured.to_string(),
        kind: kind.as_str_name().to_string(),
        described: descriptor.name.clone(),
    })
}

/// Refuses an ingester's `descriptor`: it takes no call, so nothing would become of it here.
fn is_called(descriptor: &pb::ComponentDescriptor) -> Result<(), HostError> {
    match descriptor.kind {
        Some(pb::component_descriptor::Kind::Ingester(_)) => Err(HostError::Descriptor {
            aggregate: descriptor.name.clone(),
            cause: Misconfigured::DescriptorNoKind {
                component: descriptor.name.clone(),
            },
        }),
        _ => Ok(()),
    }
}

/// Refuses an upcaster's `descriptor`, answered by the child of `entry`: it is the program
/// of another entry's `upcaster`.
fn no_upcaster(entry: &str, descriptor: &pb::ComponentDescriptor) -> Result<(), HostError> {
    match &descriptor.kind {
        Some(pb::component_descriptor::Kind::Upcaster(of)) => Err(HostError::UpcasterApart {
            aggregate: entry.to_string(),
            component: of.component.clone(),
        }),
        _ => Ok(()),
    }
}

/// Refuses a `descriptor` that fails the coordinator's validation, or is of
/// another component than `component` ([`HostError::Descriptor`]).
pub(crate) fn described_well(
    component: &str,
    descriptor: &pb::ComponentDescriptor,
) -> Result<(), HostError> {
    angzarr_embedded::validate_descriptor(descriptor)
        .and_then(|()| its_component(component, descriptor))
        .map_err(|cause| HostError::Descriptor {
            aggregate: component.to_string(),
            cause,
        })
}

/// `component` registered through `link` by `descriptor`, its
/// process's answer to `Describe`: the `first` is the one it is registered by; a
/// later one replaces it, its registered aggregate's descriptor replaced whole
/// ([`Description::replace`](angzarr_embedded::Description::replace)), under
/// the lock that [`Host::register`] registers under. Refused, the old
/// registration kept, when the registry refuses it ([`HostError::Register`]) or
/// it describes another kind than the first did
/// ([`HostError::DescriptorChanged`]), or a policy,
/// projector, reactor or ingester declared otherwise ([`HostError::Rerouted`]), which
/// the kernel runs it by for good.
pub(crate) fn registered_by(
    component: &str,
    link: &Link,
    descriptor: &pb::ComponentDescriptor,
    first: bool,
) -> Result<(), HostError> {
    let mut registered = link.registered();
    if !first {
        same_component(component, &registered.descriptor, descriptor)?;
    }
    if let Some(description) = &registered.description {
        let replaced = description.replace(descriptor.clone());
        replaced.map_err(|cause| HostError::Register {
            cause: Report::of(&cause),
        })?;
    }
    registered.descriptor = descriptor.clone();
    Ok(())
}

/// Refuses `described`, a restarted process's descriptor, unless it is of the same
/// component as `registered`, the one that `component` was registered by, whose name it has
/// ([`described_well`]): the same
/// kind, and for any but an aggregate, whose whole declaration (its inputs, its
/// outputs, whether it is idempotent) is what it is run by, the same declaration.
fn same_component(
    component: &str,
    registered: &pb::ComponentDescriptor,
    described: &pb::ComponentDescriptor,
) -> Result<(), HostError> {
    let named = |d| angzarr_embedded::kind_of(d).as_str_name().to_string();
    if named(registered) != named(described) {
        return Err(HostError::DescriptorChanged {
            aggregate: component.to_string(),
            registered: named(registered),
            described: named(described),
        });
    }
    let replaced_whole = matches!(
        described.kind,
        Some(pb::component_descriptor::Kind::Aggregate(_))
    );
    match !replaced_whole && registered.kind != described.kind {
        true => Err(HostError::Rerouted {
            component: component.to_string(),
            kind: named(described),
        }),
        false => Ok(()),
    }
}

/// Sends SIGTERM to `child`, unless it has been reaped.
#[cfg(unix)]
fn terminate(child: &mut Child) {
    let Some(pid) = child.id() else {
        return;
    };
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return;
    };
    // SAFETY: kill(2) takes no pointers. The pid is a child this host has
    // not yet reaped (tokio's Child gives its id only until then), so it
    // names that child and no other process.
    unsafe {
        libc::kill(pid, libc::SIGTERM);
    }
}

/// Kills the process group that `first` is the first of: a child's, and what it started.
#[cfg(unix)]
pub(crate) fn kill_group(first: u32) {
    let Ok(group) = libc::pid_t::try_from(first) else {
        return;
    };
    // SAFETY: killpg(2) takes no pointers. The group is of a child that this host started
    // as the first of it ([`spawn`]) and has not seen end (`Children`).
    unsafe {
        libc::killpg(group, libc::SIGKILL);
    }
}

/// Starts the child `command` runs. A child is reached on a Unix socket
/// (the child protocol's transport, [`connect_once`]), so a platform with
/// none starts no child (`crate::without_unix`'s `spawn`). It is in a process group of its
/// own: a terminal's Ctrl-C goes to the whole group of the program, and a child is ended
/// by its host alone, once the calls under way are over.
#[cfg(unix)]
fn spawn(command: &mut Command) -> std::io::Result<Child> {
    command.process_group(0).spawn()
}

/// The longest Unix socket path, in bytes: the portable minimum of
/// `sun_path` (macOS and the BSDs' 104), less the NUL (the spec's 103, from
/// its `(child_protocol)` option; decision 14.108).
pub const MAX_SOCKET_PATH: usize =
    angzarr_proto_transport_embedded::child_protocol::MAX_SOCKET_PATH_BYTES;

/// The longest name [`SocketFile::fresh`] gives, with its leading `/`: a pid
/// (at most 7 digits on Linux) and a counter (at most 20). The path in a folder
/// that [`SocketFile::within`] makes is as long at most: it ends in `/sock` instead.
const MAX_SOCKET_NAME: usize = "/angzarr--.sock".len() + 7 + 20;

/// The longest socket directory the host takes: one that holds its socket
/// names within [`MAX_SOCKET_PATH`].
const MAX_SOCKET_DIR: usize = MAX_SOCKET_PATH - MAX_SOCKET_NAME;

/// The mode of the only directory that a component in Rust serves in.
const OWNERS_ALONE: Mode = Mode::from_bits(0o700);

/// The name of a socket in a folder of its own, which never changes ([`is_childs_socket`]).
const ALONE: &str = "sock";

/// Which of this process's sockets it is, so that no two have one name.
fn nth_socket() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Whether a host gave its child `socket` to serve on, by the name alone: the host's pid and
/// a counter, of the socket or of its folder. So a program that serves there knows that a
/// host launched it. Whoever writes a pod, or starts a program by hand, names it otherwise.
///
/// **The name never changes**: `angzarr-<pid>-<n>.sock`, or `angzarr-<pid>-<n>/sock`. The
/// program is built apart from its host and can have another release of angzarr; one that
/// did not know the name would outlive a host that is killed.
pub fn is_childs_socket(socket: &Path) -> bool {
    let name = match socket.ends_with(ALONE) {
        true => socket.parent().and_then(Path::file_name),
        false => (socket
            .extension()
            .is_some_and(|extension| extension == "sock"))
        .then(|| socket.file_stem())
        .flatten(),
    };
    let numbers = name.and_then(OsStr::to_str);
    let numbers = numbers.and_then(|name| name.strip_prefix("angzarr-")?.split_once('-'));
    numbers.is_some_and(|(pid, n)| pid.parse::<u32>().is_ok() && n.parse::<u64>().is_ok())
}

/// A folder made in `dir`, its owner's alone from the start: a moment later others could
/// have put something in it. One that is there already, whoever made it, is left alone. The
/// filesystem's own temporary folder is as open as the user's others are.
fn private_folder(fs: &dyn Fs, dir: &Path) -> std::io::Result<PathBuf> {
    let mut builder = DirBuilder::new();
    fs.os().dir_mode(&mut builder, OWNERS_ALONE);
    loop {
        let folder = dir.join(format!("angzarr-{}-{}", std::process::id(), nth_socket()));
        match builder.create(fs.real_path(&folder)?) {
            Ok(()) => return Ok(folder),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
}

/// Where the host puts its sockets: the directory its config names
/// (`configured`), else the one its host gave (`given`); refused when too
/// long to hold the socket names where `fs`, the host's filesystem, places
/// it (one it cannot place is refused as its child is launched). One rule:
/// the config, when it names a
/// directory, is the operator's word for this deployment, and the host's
/// is the application's choice for every deployment that names none.
pub(crate) fn socket_dir(
    fs: &dyn Fs,
    configured: Option<&Path>,
    given: &Path,
) -> Result<PathBuf, HostError> {
    let dir = configured.unwrap_or(given);
    let placed = fs.real_path(dir);
    let measured = placed.as_deref().unwrap_or(dir);
    match measured.as_os_str().len() <= MAX_SOCKET_DIR {
        true => Ok(dir.to_path_buf()),
        false => Err(HostError::SocketDirTooLong {
            dir: dir.display().to_string(),
            max_bytes: MAX_SOCKET_DIR as u64,
        }),
    }
}

/// The runtime directory as a socket directory, from `xdg_runtime_dir`
/// (`$XDG_RUNTIME_DIR`, which the application's host reads, never this
/// crate): taken when it is absolute and short enough to hold the host's
/// socket names. What a host gives angzarr-app's `run`, else a short directory of its
/// own choice.
pub fn runtime_socket_dir(xdg_runtime_dir: Option<PathBuf>) -> Option<PathBuf> {
    xdg_runtime_dir.filter(|dir| dir.is_absolute() && dir.as_os_str().len() <= MAX_SOCKET_DIR)
}

/// The socket a child is told to serve on, its file removed when this
/// drops: however the child's supervision ends, stopped, restarted, given
/// up, or cancelled with the runtime it ran on, it leaves no socket file
/// behind (only a host killed outright does, and the folder that was made
/// for it).
pub(crate) struct SocketFile {
    /// Its path on `fs`.
    path: PathBuf,
    /// The folder that was made for it alone, if one was.
    folder: Option<PathBuf>,
    /// Where `fs` places it on disk: what the child serves on, and the
    /// host connects to.
    real: PathBuf,
    /// The host's filesystem, which the file is removed on.
    fs: Arc<dyn Fs>,
}

impl SocketFile {
    /// A fresh path in `dir` on `fs`, the host's pid and a counter, kept
    /// short (at most [`MAX_SOCKET_NAME`] bytes after `dir`), a name that never changes
    /// ([`is_childs_socket`]); a leftover file there
    /// is removed. Refused when `fs` cannot place it on disk.
    pub(crate) fn fresh(fs: Arc<dyn Fs>, dir: &Path) -> std::io::Result<SocketFile> {
        let path = dir.join(format!(
            "angzarr-{}-{}.sock",
            std::process::id(),
            nth_socket()
        ));
        let real = fs.real_path(&path)?;
        let _ = fs.remove_file(&path);
        Ok(SocketFile {
            path,
            folder: None,
            real,
            fs,
        })
    }

    /// [`SocketFile::fresh`] where `dir` is its owner's alone, or not there yet: the
    /// child makes it then. In any other, as `/tmp` is, which a child in Rust serves on no
    /// socket in, it is in a folder made there for it alone, whose name is as short.
    pub(crate) fn within(fs: Arc<dyn Fs>, dir: &Path) -> std::io::Result<SocketFile> {
        let mode = fs.metadata(dir).ok().and_then(|found| found.mode);
        if mode.is_none_or(|mode| mode.bits() & 0o777 == OWNERS_ALONE.bits()) {
            return SocketFile::fresh(fs, dir);
        }
        let folder = private_folder(&*fs, dir)?;
        let path = folder.join(ALONE);
        Ok(SocketFile {
            real: fs.real_path(&path)?,
            path,
            folder: Some(folder),
            fs,
        })
    }

    /// Removed from the disk, where a program ends and drops nothing.
    pub(crate) fn remove(&self) {
        let _ = match &self.folder {
            Some(folder) => self.fs.remove_dir_all(folder),
            None => self.fs.remove_file(&self.path),
        };
    }
}

impl Deref for SocketFile {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.real
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        self.remove();
    }
}

/// A child that came up: SERVING on its socket, its health watched, and
/// described (a sidecar is not).
pub(crate) struct Up {
    child: Child,
    /// It as one of its host's, for as long as it runs.
    _running: Running,
    stdin: Option<ChildStdin>,
    connected: Connected,
    pub(crate) descriptor: pb::ComponentDescriptor,
    /// The socket it was told to serve on, held for its removal when this
    /// drops.
    socket: Arc<SocketFile>,
}

impl Up {
    /// The channel of the connection to it.
    pub(crate) fn channel(&self) -> &tonic::transport::Channel {
        &self.connected.channel
    }

    /// Whether its calls are sent to it: ready and live.
    fn serving(&self) -> bool {
        self.connected.ready && self.connected.live
    }
}

/// The one connection to a child ([`connect_once`]), its health asked on it and watched.
struct Connected {
    channel: tonic::transport::Channel,
    /// Its end; `None` once it was seen.
    ended: Option<rpc::Ended>,
    /// Whether the child is ready, as its readiness watch first reported it, else
    /// as its readiness check answered.
    ready: bool,
    /// Whether it is live, as its liveness watch first reported it, else
    /// SERVING (the protocol has it SERVING from its start).
    live: bool,
    /// Its liveness, each status it changes to; `None` when the child serves no
    /// watch (its checks alone tell).
    liveness: Option<tonic::Streaming<HealthCheckResponse>>,
    /// Its readiness, each status it changes to; `None` when the child serves no
    /// watch.
    readiness: Option<tonic::Streaming<HealthCheckResponse>>,
}

impl Connected {
    /// The connection `made`, on which a check of the child's readiness was answered
    /// `checked`: both of its statuses watched, each given `deadline` on `clock`.
    async fn watching(
        made: Made,
        checked: ServingStatus,
        deadline: Duration,
        clock: &Clock,
    ) -> Connected {
        let (channel, ended) = made;
        let (readiness, ready) =
            watched(&channel, (READINESS_SERVICE, checked), deadline, clock).await;
        let live = (LIVENESS_SERVICE, ServingStatus::Serving);
        let (liveness, live) = watched(&channel, live, deadline, clock).await;
        Connected {
            channel,
            ended: Some(ended),
            ready,
            live,
            liveness,
            readiness,
        }
    }

    /// What comes next on it. A watch ends with its connection; one that ends alone tells
    /// nothing of the child any more, which is the same.
    async fn next(&mut self) -> Seen {
        tokio::select! {
            _ = or_never(&mut self.ended) => Seen::Closed,
            live = next_health(&mut self.liveness) => live.map_or(Seen::Closed, Seen::Liveness),
            ready = next_health(&mut self.readiness) => ready.map_or(Seen::Closed, Seen::Readiness),
        }
    }

    /// It has ended: nothing more comes on it, and the child is not ready until it is
    /// connected to again.
    fn closed(&mut self) {
        self.ended = None;
        self.liveness = None;
        self.readiness = None;
        self.ready = false;
    }
}

/// What `one` comes to; never, when there is none.
async fn or_never<F: Future + Unpin>(one: &mut Option<F>) -> F::Output {
    match one {
        Some(one) => one.await,
        None => std::future::pending().await,
    }
}

/// What a supervisor saw of its running child's health.
enum Seen {
    /// Its liveness, by its watch or a check: SERVING or not.
    Liveness(bool),
    /// Its readiness, by its watch: SERVING or not.
    Readiness(bool),
    /// Its health answered a name NOT_FOUND or UNIMPLEMENTED (by that
    /// code's name): it breaks the protocol.
    Unserved(&'static str),
    /// The end of its connection.
    Closed,
    /// The child, connected to again.
    Again(Box<Connected>),
}

/// The next status `health` reports, `true` for SERVING, or `None` once the watch has
/// ended (or failed); never, when there is none.
async fn next_health(health: &mut Option<tonic::Streaming<HealthCheckResponse>>) -> Option<bool> {
    let Some(watch) = health else {
        return std::future::pending().await;
    };
    let reported = watch.message().await.ok()??;
    Some(reported.status == ServingStatus::Serving as i32)
}

/// A channel of one connection to the child's `socket`, and that connection's end, given
/// `deadline` on `clock`, its tasks handed to `spawn`, the host's spawner: `None` while
/// nothing listens there.
async fn connect(
    socket: &Path,
    deadline: Duration,
    (clock, spawn): (&Clock, &Arc<dyn Spawn>),
) -> Option<Made> {
    let place = Place::socket(socket);
    tokio::select! {
        connected = connect_once(&place, Arc::clone(spawn)) => connected.ok(),
        _ = clock.sleep(deadline) => None,
    }
}

/// The ready child's watch of its health's `service` on `channel`
/// (child-protocol.md §8), given `deadline` on `clock`, and whether it is
/// SERVING: the watch's first report, the status now, read here, so the
/// supervisor hears only its changes. A child that serves no watch, or
/// does not report within the deadline, is watched by its checks alone,
/// and is SERVING as `checked` says.
async fn watched(
    channel: &tonic::transport::Channel,
    (service, checked): (&str, ServingStatus),
    deadline: Duration,
    clock: &Clock,
) -> (Option<tonic::Streaming<HealthCheckResponse>>, bool) {
    let opened = async {
        let request = HealthCheckRequest {
            service: service.to_string(),
        };
        let mut watch = HealthClient::new(channel.clone())
            .watch(request)
            .await
            .ok()?
            .into_inner();
        let now = watch.message().await.ok()??;
        Some((watch, now.status == ServingStatus::Serving as i32))
    };
    let opened = tokio::select! {
        opened = opened => opened,
        _ = clock.sleep(deadline) => None,
    };
    match opened {
        Some((watch, serving)) => (Some(watch), serving),
        None => (None, checked == ServingStatus::Serving),
    }
}

/// `component`'s child brought to readiness (docs/design/child-protocol.md
/// §2; decision 14.80: there is no handshake line): a `Check` of its
/// readiness sent on the socket the host chose, `socket`, until it
/// answers SERVING (for a sidecar, `ready_at_any`, until it answers at
/// all), every `start_poll_ms` and within the start limit, both on the
/// clock. Refused ([`HostError::NotServing`]) when the limit passes first, or
/// `child` exits first: `status` the last status a check answered, `none` for
/// none, with how it ended ([`HostError::ExitedEarly`]); and at once when its health answers the name NOT_FOUND or
/// UNIMPLEMENTED, `status` that code's name: a child that breaks the protocol,
/// not one still starting. Its connection ([`connect`]), and the status its check
/// answered.
async fn ready(
    component: &str,
    child: &mut Child,
    socket: &Path,
    supervision: &Supervision,
    (clock, observer, spawn): (&Clock, &Observer, &Arc<dyn Spawn>),
    ready_at_any: bool,
) -> Result<(Made, ServingStatus), HostError> {
    let limit = Duration::from_millis(supervision.handshake_timeout_ms.get());
    let deadline = Duration::from_millis(supervision.health_check_deadline_ms.get());
    let start_poll = Duration::from_millis(supervision.start_poll_ms.get());
    let started = clock.now();
    let mut seen: Option<ServingStatus> = None;
    let not_serving = |seen: Option<&str>, exited: Option<Report>| HostError::NotServing {
        component: component.to_string(),
        status: seen.unwrap_or("none").to_string(),
        timeout_ms: supervision.handshake_timeout_ms.get(),
        exited,
    };
    let exited = |seen: Option<ServingStatus>, how: std::io::Result<ExitStatus>| {
        let how = how.ok().map(|how| exited_early(component, how));
        not_serving(seen.map(|s| s.as_str_name()), how)
    };
    let mut made: Option<Made> = None;
    let mut told = false;
    loop {
        let connected = match made.take() {
            Some(made) => Some(made),
            None => tokio::select! {
                how = child.wait() => return Err(exited(seen, how)),
                connected = connect(socket, deadline, (clock, spawn)) => connected,
            },
        };
        if let Some(connected) = connected {
            let channel = &connected.0;
            let answered = tokio::select! {
                how = child.wait() => return Err(exited(seen, how)),
                answered = asked(channel, READINESS_SERVICE, deadline, clock) => answered,
            };
            match answered {
                Answer::Status(status) if status == ServingStatus::Serving || ready_at_any => {
                    return Ok((connected, status));
                }
                Answer::Status(status) => {
                    (seen, made) = (Some(status), Some(connected));
                    let starting = SupervisorEvent::Starting(status.as_str_name());
                    observer(component, &starting).await;
                }
                Answer::Unserved(code) => return Err(not_serving(Some(code), None)),
                // A failed check: connected again at the next turn.
                Answer::Unanswered => {}
            }
        }
        let waited = clock.now().saturating_sub(started);
        if waited >= limit {
            let status = seen.map_or("none", |seen| seen.as_str_name());
            let runs = Report::of(&HostError::NeverReady {
                component: component.to_string(),
                status: status.to_string(),
            });
            return Err(not_serving(Some(status), Some(runs)));
        }
        told = told || still_waited_for(component, waited, limit);
        let pause = start_poll.min(limit - waited);
        tokio::select! {
            how = child.wait() => return Err(exited(seen, how)),
            _ = clock.sleep(pause) => {}
        }
    }
}

/// How long a child's start may take before the log says that it is waited for.
const WAITED_FOR: Duration = Duration::from_secs(5);

/// Whether the log was told that `component`'s child, which is not ready after `waited`, is
/// waited for, until `limit`: a silent start looks like one that hangs.
fn still_waited_for(component: &str, waited: Duration, limit: Duration) -> bool {
    let long = waited >= WAITED_FOR;
    if long {
        angzarr_embedded::log::child_waited_for(component, waited, limit);
    }
    long
}

/// `reached`, the start of `component`'s child, unless `stopped` ends first:
/// before it `served`, or as it was described.
async fn unless_stopped<T>(
    (stopped, served): (impl Future<Output = ()>, &OnceLock<()>),
    component: &str,
    reached: impl Future<Output = Result<T, HostError>>,
) -> Result<T, HostError> {
    tokio::select! {
        biased;
        () = stopped => Err(HostError::ProbeStopped {
            component: component.to_string(),
            step: served.get().map_or("serving", |()| "describe"),
        }),
        reached = reached => reached,
    }
}

/// How the child of `component` ended before it served
/// ([`HostError::ExitedEarly`]).
fn exited_early(component: &str, how: ExitStatus) -> Report {
    // One a signal ended has no code: the system's words for it.
    let status = how
        .code()
        .map_or_else(|| how.to_string(), |code| code.to_string());
    Report::of(&HostError::ExitedEarly {
        component: component.to_string(),
        status,
    })
}

/// What a supervisor tells its host's observer
/// ([`Launcher::observed_by`]), each as it happens, of the child of
/// the component it supervises: the observer's future is awaited before
/// the supervisor goes on, so an observer may hold it (a test forcing an
/// interleaving).
#[derive(Debug)]
#[non_exhaustive]
pub enum SupervisorEvent<'a> {
    /// A child process was launched.
    Launched,
    /// A starting child's readiness check answered this status, by its
    /// grpc.health.v1 name, before it was ready.
    Starting(&'static str),
    /// The first child came up, and the host's start was told.
    ReportedUp,
    /// The child's connection was published (`true`) or withdrawn.
    Applied(bool),
    /// A verdict on a running child's health, acted on.
    Judged(Verdict),
    /// A running child ended (it exited, or was stopped for its
    /// liveness): another is launched next.
    Relaunching,
    /// A child launched again (once its first came up) did not come up,
    /// or was refused, and is stopped: why. Another is launched after the
    /// restart backoff's delay.
    RelaunchFailed(&'a HostError),
    /// A running child that breaks the protocol was stopped, and none is
    /// launched again; or the description of a process attached to
    /// ([`Host::attach`]) was refused, and it is given no work until it is
    /// replaced: why.
    Misconfigured(&'a HostError),
    /// A process attached to ([`Host::attach`]) could not be asked for its
    /// description: why, and whether the quick tries are spent, so that this one
    /// is an alert. Another try follows.
    NotDescribed { error: &'a HostError, alert: bool },
    /// The restart backoff's delay before the next launch, as the
    /// supervisor begins to wait it out.
    RestartDelayed(Duration),
}

/// A host's observer of its supervisors ([`Launcher::observed_by`]): told
/// the component's name and what happened to its child.
pub type Observer =
    Arc<dyn for<'a> Fn(&str, &SupervisorEvent<'a>) -> BoxFuture<'static, ()> + Send + Sync>;

/// The observer a launcher has until given one: it is told everything and
/// does nothing.
pub(crate) fn unobserved() -> Observer {
    Arc::new(|_: &str, _: &SupervisorEvent<'_>| Box::pin(std::future::ready(())))
}

/// The children launched again since one was up.
#[derive(Default)]
struct Relaunches {
    /// Those that did not come up: the restart backoff's attempt.
    in_a_row: u32,
    /// Whether one of them came up as something else than before.
    refused: bool,
}

/// How a running child's supervision ended ([`Supervisor::watch`]).
#[derive(PartialEq)]
enum Ended {
    /// It exited by itself: it is restarted at once.
    Exited,
    /// The host stopped it, ending supervision: how it ended.
    Stopped(ChildExit),
    /// It was unhealthy past its grace, and is stopped: it is restarted.
    Unhealthy,
    /// It was unhealthy past its grace with its component's restart limit
    /// spent, and is stopped: none is launched again.
    GivenUp,
    /// It broke the protocol, and is stopped: none is launched again.
    Refused,
}

impl Ended {
    /// How its component's logic was lost by it, as a measure has it; not where the host
    /// asked for its end.
    fn lost(&self) -> Option<&'static str> {
        match self {
            Ended::Stopped(_) => None,
            Ended::Exited => Some(metrics::EXITED),
            Ended::Unhealthy | Ended::GivenUp => Some(metrics::UNHEALTHY),
            Ended::Refused => Some(metrics::REFUSED),
        }
    }
}

/// One remote component's supervisor: it starts the child, restarts it when it
/// exits or is unhealthy past its grace, and stops it when told.
pub(crate) struct Supervisor {
    pub(crate) aggregate: String,
    /// Whether it is a component's upcaster, and no component.
    pub(crate) sidecar: bool,
    pub(crate) launch: Launch,
    pub(crate) supervision: Supervision,
    pub(crate) socket_dir: PathBuf,
    /// The host's filesystem, its children's socket files' ([`Host::launcher`]).
    pub(crate) fs: Arc<dyn Fs>,
    pub(crate) link: Arc<Link>,
    pub(crate) output: Arc<dyn ChildOutput>,
    /// The host's spawner, which runs the copies of the child's output.
    pub(crate) spawn: Arc<dyn Spawn>,
    /// The host's time, its checks', start limit's, restart backoff's and
    /// stop graces' ([`Host::launcher`]).
    pub(crate) time: Arc<dyn Time>,
    /// The host's observer ([`Launcher::observed_by`]).
    pub(crate) observer: Observer,
    /// What it measures through ([`Launcher::metrics`]); the kernel's
    /// default when none.
    pub(crate) metrics: Option<Arc<dyn Metrics>>,
    /// The variables that the config was read from ([`Launcher::read_from`]).
    pub(crate) origins: Arc<Origins>,
    /// Its host's processes, its child's among them ([`Host::children`]).
    pub(crate) children: Children,
}

impl Supervisor {
    /// Supervises until `stop`; how the child ended. The first start's
    /// outcome goes to `up`; a first start that fails ends supervision.
    async fn run(
        self,
        mut stop: oneshot::Receiver<()>,
        up: oneshot::Sender<Result<pb::ComponentDescriptor, HostError>>,
    ) -> ChildExit {
        let mut up = Some(up);
        let mut failed = Relaunches::default();
        let clock = Clock::of(self.time.clone());
        let mut vitals = Vitals::new(&self.supervision);
        loop {
            // A stop already told is heeded before a child is launched
            // (C-1203); one told as it starts stops it as any child.
            if stop.try_recv() != Err(oneshot::error::TryRecvError::Empty) {
                return ChildExit::NotRunning;
            }
            let mut stopped = false;
            let told = async {
                let _ = (&mut stop).await;
                stopped = true;
            };
            let started = self.come_up(told).await;
            let started = match started {
                Err((_, exit)) if stopped => return exit,
                // Every child is registered by its descriptor before it is
                // published: a restarted one is described again (C-0563).
                Ok(mut child) => match self.registered_by(&child.descriptor, up.is_some()) {
                    Ok(()) => Ok(child),
                    Err(error) => {
                        self.stop_child(&mut child).await;
                        Err(error)
                    }
                },
                Err((error, _)) => Err(error),
            };
            match started {
                Ok(mut child) => {
                    failed = Relaunches::default();
                    // Published before `start` hears the child is up, so
                    // the handler it hands back reaches the child at once.
                    self.serve(child.serving(), child.channel()).await;
                    if let Some(up) = up.take() {
                        let _ = up.send(Ok(child.descriptor.clone()));
                        self.told(SupervisorEvent::ReportedUp).await;
                    }
                    vitals.launched();
                    let ended = self.watch(&mut child, &mut stop, &mut vitals, &clock).await;
                    self.lost(&ended);
                    match ended {
                        Ended::Stopped(exit) => return exit,
                        // Restarted at once (child-protocol.md §8): the
                        // backoff is for a child that fails to come up.
                        Ended::Exited => self.told(SupervisorEvent::Relaunching).await,
                        // Restarted after the restart backoff's delay, the
                        // longer the more restarts for liveness are
                        // counted (C-1205).
                        Ended::Unhealthy => {
                            self.told(SupervisorEvent::Relaunching).await;
                            let attempt = vitals.restarts().saturating_sub(1);
                            if !self.waited_out(attempt, &clock, &mut stop).await {
                                return ChildExit::NotRunning;
                            }
                        }
                        Ended::GivenUp | Ended::Refused => {
                            drop(child);
                            let _ = (&mut stop).await;
                            return ChildExit::NotRunning;
                        }
                    }
                }
                Err(error) => {
                    if let Some(up) = up.take() {
                        let _ = up.send(Err(error));
                        return ChildExit::NotRunning;
                    }
                    self.relaunch_failed(&mut failed, &error);
                    let error = self.origins.told(error);
                    self.told(SupervisorEvent::RelaunchFailed(&error)).await;
                    if !self
                        .waited_out(failed.in_a_row - 1, &clock, &mut stop)
                        .await
                    {
                        return ChildExit::NotRunning;
                    }
                }
            }
        }
    }

    /// One more child launched again that did not come up, after those that `failed`,
    /// with `error`: logged, an upcaster's once for one outage, and counted on the host's
    /// metrics. The first of them that came up as something else than before is a loss of
    /// its component's logic too: the next are the same wrong release.
    // @spec MANAGE-MEASURE-005
    fn relaunch_failed(&self, failed: &mut Relaunches, error: &HostError) {
        use coded_diagnostic::Diagnostic;
        failed.in_a_row = failed.in_a_row.saturating_add(1);
        let told = self.origins.told(error.clone());
        match &self.link.registered().upcaster {
            Some(upcaster) => upcaster.stays_away(&told),
            None => {
                angzarr_embedded::log::child_relaunch_failed(
                    &self.aggregate,
                    failed.in_a_row,
                    &told,
                );
            }
        }
        let metrics = self.measured_by();
        metrics.relaunch_failed(&self.aggregate, error.code());
        let another = matches!(
            error,
            HostError::DescriptorChanged { .. }
                | HostError::Descriptor { .. }
                | HostError::UpcasterApart { .. }
        );
        if another && !std::mem::replace(&mut failed.refused, true) {
            metrics.component_lost(&self.aggregate, metrics::REFUSED);
        }
    }

    /// The component's logic lost as its child `ended`, logged and measured, and beside it
    /// that no other child is launched, which a person is told once. Of one that broke the
    /// protocol he was ([`Supervisor::misconfigured`]).
    // @spec MANAGE-MEASURE-005
    // @spec BUS-AWAY-001
    fn lost(&self, ended: &Ended) {
        let lost = ended.lost();
        angzarr_embedded::log::child_ended(&self.aggregate, lost.unwrap_or("stopped"));
        let Some(reason) = lost else {
            return;
        };
        if matches!(ended, Ended::GivenUp) {
            angzarr_embedded::log::child_given_up(&self.aggregate, reason);
        }
        let metrics = self.measured_by();
        metrics.component_lost(&self.aggregate, reason);
        if matches!(ended, Ended::GivenUp | Ended::Refused) {
            metrics.component_lost(&self.aggregate, metrics::GIVEN_UP);
        }
    }

    fn measured_by(&self) -> &dyn Metrics {
        let metrics = self.metrics.as_deref();
        metrics.unwrap_or(angzarr_embedded::DEFAULT_METRICS)
    }

    /// `event`, of this supervisor's child, told to the host's observer,
    /// and its future awaited.
    async fn told(&self, event: SupervisorEvent<'_>) {
        (self.observer)(&self.aggregate, &event).await;
    }

    /// The restart backoff's delay `attempt` ([`restart_delay`]) waited
    /// out on `clock`, the host's time: `false` once `stop` is told
    /// instead.
    async fn waited_out(
        &self,
        attempt: u32,
        clock: &Clock,
        stop: &mut oneshot::Receiver<()>,
    ) -> bool {
        let delay = restart_delay(&self.supervision, attempt, self.time.draw());
        self.told(SupervisorEvent::RestartDelayed(delay)).await;
        tokio::select! {
            biased;
            _ = &mut *stop => false,
            () = clock.sleep(delay) => true,
        }
    }

    /// Supervises the running `child` until it ends: it exits, `stop` is
    /// told (the child is stopped), its liveness, from its watch and from a
    /// check every interval, is unhealthy past its grace (the child is
    /// stopped, to be restarted or, past the restart limit, given up), or
    /// its health answers a name NOT_FOUND or UNIMPLEMENTED (the child is
    /// stopped and given up). Meanwhile it is published while it is ready
    /// and live and withdrawn while it is not, each time that changes; its
    /// readiness never counts towards its grace. A connection that ends is no
    /// word on its health: it is withdrawn, and connected to again
    /// ([`Supervisor::again`]), its checks failing meanwhile, each due when it was.
    async fn watch(
        &self,
        child: &mut Up,
        stop: &mut oneshot::Receiver<()>,
        vitals: &mut Vitals,
        clock: &Clock,
    ) -> Ended {
        let mut published = child.serving();
        let interval = Duration::from_millis(self.supervision.health_check_interval_ms.get());
        let mut due = clock.sleep(interval);
        let mut checking = None;
        let mut again = None;
        loop {
            let seen = tokio::select! {
                _ = child.child.wait() => {
                    self.withdraw(causes::NOT_RUNNING);
                    return Ended::Exited;
                }
                _ = &mut *stop => return Ended::Stopped(self.stopped(child).await),
                seen = child.connected.next() => seen,
                connected = or_never(&mut again) => Seen::Again(Box::new(connected)),
                () = &mut due, if checking.is_none() => {
                    checking = Some(Box::pin(self.checked(child.channel().clone(), clock)));
                    continue;
                }
                seen = or_never(&mut checking) => {
                    self.still_away(child);
                    checking = None;
                    due = clock.sleep(interval);
                    seen
                }
            };
            let verdict = match seen {
                Seen::Closed => {
                    child.connected.closed();
                    published = self.published(child, published).await;
                    again = Some(Box::pin(self.again(child.socket.to_path_buf(), clock)));
                    continue;
                }
                Seen::Again(connected) => {
                    child.connected = *connected;
                    again = None;
                    // A check under way is asked here; the next is due when it was.
                    if checking.is_some() {
                        checking = Some(Box::pin(self.checked(child.channel().clone(), clock)));
                    }
                    published = self.published(child, published).await;
                    continue;
                }
                Seen::Readiness(ready) => {
                    child.connected.ready = ready;
                    published = self.published(child, published).await;
                    continue;
                }
                Seen::Unserved(code) => return self.misconfigured(child, code).await,
                Seen::Liveness(live) => {
                    let verdict = vitals.seen(live, clock.now());
                    // Live as judged: a failure below the threshold
                    // changes nothing (C-1202).
                    child.connected.live = verdict == Verdict::Up;
                    verdict
                }
            };
            let ended = match verdict {
                Verdict::Up | Verdict::Down => {
                    published = self.published(child, published).await;
                    None
                }
                Verdict::Restart => Some(Ended::Unhealthy),
                Verdict::GiveUp => Some(Ended::GivenUp),
            };
            if ended.is_some() {
                self.stopped(child).await;
            }
            self.told(SupervisorEvent::Judged(verdict)).await;
            if let Some(ended) = ended {
                return ended;
            }
        }
    }

    /// `child` published or withdrawn as it now serves, when that is not
    /// `published`, else a sidecar whose Describe failed asked again; what
    /// is published now.
    async fn published(&self, child: &Up, published: bool) -> bool {
        let serving = child.serving();
        if serving != published {
            self.serve(serving, child.channel()).await;
        } else if serving && self.undescribed() {
            self.describe_sidecar(child.channel()).await;
        }
        serving
    }

    /// The child on `socket`, whose connection ended, connected to again: a check of its
    /// health answered on a new connection, whatever the status, and its health watched
    /// there. Tried every `start_poll_ms`, as one that starts is, for as long as it takes:
    /// who awaits it ends it with the child. One that ends takes connections for a moment
    /// more, and answers nothing on them.
    async fn again(&self, socket: PathBuf, clock: &Clock) -> Connected {
        let deadline = Duration::from_millis(self.supervision.health_check_deadline_ms.get());
        let pause = Duration::from_millis(self.supervision.start_poll_ms.get());
        loop {
            clock.sleep(pause).await;
            let Some(made) = connect(&socket, deadline, (clock, &self.spawn)).await else {
                continue;
            };
            let answered = asked(&made.0, READINESS_SERVICE, deadline, clock).await;
            if let Answer::Status(status) = answered {
                return Connected::watching(made, status, deadline, clock).await;
            }
        }
    }

    /// An upcaster sidecar's `child` that still cannot be asked as its next check comes:
    /// an alert, once for one outage. Of any other child, nothing.
    fn still_away(&self, child: &Up) {
        let undescribed = self.undescribed();
        let registered = self.link.registered();
        let Some(upcaster) = &registered.upcaster else {
            return;
        };
        if !child.serving() {
            upcaster.stays_away(&not_alive(&self.aggregate, &self.supervision));
        } else if undescribed {
            upcaster.stays_away(&upcaster.undescribed());
        }
    }

    /// `child`, whose health answered a name `code` (NOT_FOUND or
    /// UNIMPLEMENTED), stopped as misconfigured (child-protocol.md §8):
    /// logged `EMBEDDED_REASON_CHILD_NOT_SERVING`, its `status` the code's
    /// name, and given up, none launched again.
    async fn misconfigured(&self, child: &mut Up, code: &'static str) -> Ended {
        let error = HostError::NotServing {
            component: self.aggregate.clone(),
            status: code.to_string(),
            timeout_ms: self.supervision.handshake_timeout_ms.get(),
            exited: None,
        };
        let error = self.origins.told(error);
        angzarr_embedded::log::child_not_serving(&self.aggregate, &error);
        self.stopped(child).await;
        self.told(SupervisorEvent::Misconfigured(&error)).await;
        Ended::Refused
    }

    /// The child's liveness, checked on `channel` ([`alive`]).
    async fn checked(&self, channel: tonic::transport::Channel, clock: &Clock) -> Seen {
        let live = alive(&self.supervision, &channel, clock).await;
        live.map_or_else(Seen::Unserved, Seen::Liveness)
    }

    /// The child withdrawn and stopped ([`Supervisor::stop_child`]): how
    /// it ended. A call in flight on it fails retryably, and is never sent
    /// again. Its socket file goes when it is dropped.
    async fn stopped(&self, child: &mut Up) -> ChildExit {
        self.withdraw(causes::NOT_RUNNING);
        self.stop_child(child).await
    }

    /// Registers a child by `descriptor`, its answer to `Describe`, before it is
    /// published ([`registered_by`]); an upcaster sidecar, described once it is
    /// SERVING, is left as it is ([`Supervisor::describe_sidecar`]).
    fn registered_by(
        &self,
        descriptor: &pb::ComponentDescriptor,
        first: bool,
    ) -> Result<(), HostError> {
        if self.sidecar {
            return Ok(());
        }
        registered_by(&self.aggregate, &self.link, descriptor, first)
    }

    /// Publishes `channel`, the running child `serving`, counting it, and
    /// describes it if it is an upcaster sidecar; or, not serving,
    /// withdraws the child's connection, the child down.
    async fn serve(&self, serving: bool, channel: &tonic::transport::Channel) {
        match serving {
            true => {
                self.link.publish(channel.clone());
                self.describe_sidecar(channel).await;
            }
            false => self.withdraw(causes::NOT_SERVING),
        }
        self.told(SupervisorEvent::Applied(serving)).await;
    }

    /// Withdraws the child's connection, for `cause`; an upcaster sidecar's
    /// description goes with it, to be described again before it is asked
    /// anything (decision 14.155, C-1113).
    fn withdraw(&self, cause: &'static str) {
        match self.sidecar {
            true => self.link.withdraw_upcaster(cause),
            false => self.link.withdraw(cause),
        }
    }

    /// Whether this is an upcaster sidecar not described since its
    /// connection was last published.
    fn undescribed(&self) -> bool {
        self.sidecar && self.link.registered().descriptor.kind.is_none()
    }

    /// An upcaster sidecar on `channel` described (decision 14.155): its
    /// answer to `Describe` held, and its registration, if it is
    /// registered, checked by it (a refusal leaves it unreachable, and is
    /// logged). Not answered within the call timeout, it stays undescribed,
    /// unreachable, and is asked again at its next health. Anything other
    /// than a sidecar is left as it is.
    async fn describe_sidecar(&self, channel: &tonic::transport::Channel) {
        if !self.sidecar {
            return;
        }
        let call_timeout = Duration::from_millis(self.supervision.call_timeout_ms.get());
        let Ok(descriptor) = describe(channel, call_timeout, &*self.time).await else {
            return;
        };
        let _ = self.link.describe_upcaster(descriptor);
    }

    /// Ends the host's watches of the child's health (calls in flight the
    /// child would otherwise wait out its grace for), closes the child's
    /// stdin and gives it the grace to exit; then sends it SIGTERM (where
    /// there is none, starts its kill) and gives it the terminate grace;
    /// then kills it.
    pub(crate) async fn stop_child(&self, up: &mut Up) -> ChildExit {
        drop(up.connected.liveness.take());
        drop(up.connected.readiness.take());
        self.stop_process(&mut up.child, up.stdin.take()).await
    }

    /// `child`, whose stdin is `stdin`, stopped by the child protocol's
    /// three steps (docs/design/child-protocol.md §5): its stdin closed and
    /// a grace waited for it to exit, then SIGTERM and a second grace, then
    /// SIGKILL, each grace on the host's time. How it ended.
    async fn stop_process(&self, child: &mut Child, stdin: Option<ChildStdin>) -> ChildExit {
        drop(stdin);
        let grace = Duration::from_millis(self.supervision.shutdown_grace_ms);
        if let Some(Ok(status)) = self.within(grace, child.wait()).await {
            return ChildExit::Exited(status.code());
        }
        terminate(child);
        let grace = Duration::from_millis(self.supervision.terminate_grace_ms);
        if let Some(Ok(_)) = self.within(grace, child.wait()).await {
            return ChildExit::Terminated;
        }
        killed(&self.aggregate, child.kill().await)
    }

    /// `work`'s output, or `None` once `grace` has passed on the host's
    /// time first.
    async fn within<T>(
        &self,
        grace: Duration,
        work: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        tokio::select! {
            done = work => Some(done),
            () = self.time.sleep(grace) => None,
        }
    }

    /// Launches the child and brings it up: [`ready`] on the socket the
    /// host chose, then its health watched and, but for a sidecar, the
    /// child described and its descriptor checked. Its stdout and stderr
    /// are its own output, never parsed: each routed where the host's
    /// [`ChildOutput`] says from its start, a copied one drained, on a
    /// task handed to the host's spawner, so the child never blocks on a
    /// full pipe. Its environment is its launch's
    /// `env` and `ANGZARR_SOCKET`, beside the host's own only when its
    /// launch inherits it. On a failure the child, if one started, is
    /// stopped ([`Supervisor::stop_child`]'s three steps) and reaped, and
    /// its socket file removed, before the error is returned, with how the
    /// child ended. `stopped` ending first is such a failure
    /// ([`HostError::ProbeStopped`]); it is awaited only once the child is
    /// launched.
    pub(crate) async fn come_up(
        &self,
        stopped: impl Future<Output = ()>,
    ) -> Result<Up, (HostError, ChildExit)> {
        let Some((program, args)) = self.launch.command.split_first() else {
            return Err((empty_launch(&self.aggregate), ChildExit::NotRunning));
        };
        let unstarted = |e| (self.unstarted(program, &e), ChildExit::NotRunning);
        let socket = match self.supervision.socket_dir {
            Some(_) => SocketFile::fresh,
            None => SocketFile::within,
        };
        let socket = socket(Arc::clone(&self.fs), &self.socket_dir);
        let socket = socket.map_err(|e| (self.without_socket(&e), ChildExit::NotRunning))?;
        let socket = Arc::new(socket);
        let (stdout, stdout_into) = stdio(self.output.route(&self.aggregate, Stream::Stdout));
        let (stderr, stderr_into) = stdio(self.output.route(&self.aggregate, Stream::Stderr));
        let mut command = Command::new(program);
        if !self.launch.inherit_env {
            command.env_clear();
        }
        for variable in self.origins.variables() {
            command.env_remove(variable);
        }
        command
            .args(args)
            .envs(&self.launch.env)
            .env(SOCKET_ENV, &**socket)
            .stdin(Stdio::piped())
            .stdout(stdout)
            .stderr(stderr)
            .kill_on_drop(true);
        if let Some(dir) = &self.launch.dir {
            command.current_dir(dir);
        }
        let started = self.children.started(&socket, || spawn(&mut command));
        let (mut child, running) = started.map_err(unstarted)?;
        angzarr_embedded::log::child_launched(&self.aggregate);
        self.told(SupervisorEvent::Launched).await;
        let stdin = child.stdin.take();
        let stdout_of = (self.aggregate.as_str(), Stream::Stdout);
        copied(&*self.spawn, stdout_of, child.stdout.take(), stdout_into);
        let stderr_of = (self.aggregate.as_str(), Stream::Stderr);
        copied(&*self.spawn, stderr_of, child.stderr.take(), stderr_into);
        let call_timeout = Duration::from_millis(self.supervision.call_timeout_ms.get());
        let clock = Clock::of(self.time.clone());
        let served = OnceLock::new();
        let reached = async {
            let (made, checked) = ready(
                &self.aggregate,
                &mut child,
                &socket,
                &self.supervision,
                (&clock, &self.observer, &self.spawn),
                self.sidecar,
            )
            .await?;
            let _ = served.set(());
            let deadline = Duration::from_millis(self.supervision.health_check_deadline_ms.get());
            let connected = Connected::watching(made, checked, deadline, &clock).await;
            // An upcaster sidecar is up while its health reports SERVING,
            // and described by its supervisor once it is published
            // (decision 14.155).
            if self.sidecar {
                let descriptor = pb::ComponentDescriptor::default();
                return Ok((connected, descriptor));
            }
            let descriptor = describe(&connected.channel, call_timeout, &*self.time)
                .await
                .map_err(|status| described_not(&self.aggregate, &status))?;
            no_upcaster(&self.aggregate, &descriptor)?;
            described_well(&self.aggregate, &descriptor)?;
            is_called(&descriptor)?;
            Ok((connected, descriptor))
        };
        let reached = unless_stopped((stopped, &served), &self.aggregate, reached).await;
        match reached {
            Ok((connected, descriptor)) => Ok(Up {
                child,
                _running: running,
                stdin,
                connected,
                descriptor,
                socket,
            }),
            // Refused, it is stopped as any child is (child-protocol.md
            // §7), never killed outright.
            Err(error) => Err((error, self.stop_process(&mut child, stdin).await)),
        }
    }

    /// No child started, for its socket could be put nowhere, `e` the reason.
    fn without_socket(&self, e: &std::io::Error) -> HostError {
        HostError::NoSocketDir {
            aggregate: self.aggregate.clone(),
            dir: self.socket_dir.display().to_string(),
            ext_err_txt: e.to_string(),
        }
    }

    /// No child started, `e` the reason ([`HostError::Spawn`]), or that its `dir` is no folder
    /// that is there, which the system tells as if the program were not.
    fn unstarted(&self, program: &str, e: &std::io::Error) -> HostError {
        let dir = self.launch.dir.as_deref();
        if let Some(dir) = dir.filter(|dir| !is_folder(&*self.fs, dir)) {
            return HostError::NoDir {
                aggregate: self.aggregate.clone(),
                dir: dir.display().to_string(),
            };
        }
        HostError::Spawn {
            aggregate: self.aggregate.clone(),
            program: program.to_string(),
            kind: format!("{:?}", e.kind()),
            ext_err_txt: e.to_string(),
        }
    }
}

/// Whether `dir` is a folder, or cannot be looked at.
fn is_folder(fs: &dyn Fs, dir: &Path) -> bool {
    match fs.metadata(dir) {
        Ok(meta) => meta.kind == file_system::Kind::Dir,
        Err(why) => why.kind() != std::io::ErrorKind::NotFound,
    }
}

/// `component`'s child's `Describe` failing with `status`
/// ([`HostError::Describe`]): its code, and its reason and args as the host
/// reads any status of a child's
/// ([`failed`](angzarr_proto_status::call::failed)), text included;
/// a call that never reached the child carries no reason of the child's,
/// the transport's text alone ([`HostError::DescribeUnreached`]).
pub(crate) fn described_not(component: &str, status: &tonic::Status) -> HostError {
    if let Some(ext_err_txt) = angzarr_proto_status::unreached(status) {
        return HostError::DescribeUnreached {
            aggregate: component.to_string(),
            ext_err_txt,
        };
    }
    let call = angzarr_proto_status::call::Call {
        of: angzarr_proto_status::call::Logic::Component(component),
        path: component_service_calls::DESCRIBE,
    };
    let coded = angzarr_proto_status::call::failed(call, status);
    let cause = (coded.args.into_iter()).fold(
        coded_diagnostic::Report::new(coded.key),
        |cause, (name, value)| cause.arg(name, value),
    );
    HostError::Describe {
        aggregate: component.to_string(),
        grpc_code: status.code() as i32,
        cause,
    }
}

/// The child on `channel`'s answer to `Describe`, within `call_timeout` on
/// `time`, the host's: past it, DEADLINE_EXCEEDED, and the call is cancelled.
/// It carries no `grpc-timeout`, which tonic would time on a timer of its own.
pub(crate) async fn describe(
    channel: &tonic::transport::Channel,
    call_timeout: Duration,
    time: &dyn Time,
) -> Result<pb::ComponentDescriptor, tonic::Status> {
    let mut client = ComponentServiceClient::new(channel.clone());
    let asked = angzarr_proto_component::v1::DescribeRequest::default();
    tokio::select! {
        biased;
        described = client.describe(asked) => Ok(described?.into_inner()),
        () = time.sleep(call_timeout) => Err(tonic::Status::deadline_exceeded("")),
    }
}

/// How the stop of the child of `component` ended at its last step, its
/// kill answering `kill`: [`ChildExit::Killed`], a kill that failed logged
/// (`angzarr_embedded::log::child_kill_failed`).
fn killed(component: &str, kill: std::io::Result<()>) -> ChildExit {
    if let Err(error) = kill {
        angzarr_embedded::log::child_kill_failed(component, &error.to_string());
    }
    ChildExit::Killed
}

#[cfg(test)]
#[path = "host.test.rs"]
mod tests;

#[cfg(test)]
#[path = "kernel.test.rs"]
mod kernel_tests;

#[cfg(test)]
#[path = "components.test.rs"]
mod component_tests;
