//! angzarr-embedded's host for remote components: an application's aggregates,
//! policies and projectors written in another language (or another
//! process) run as child processes speaking gRPC on a Unix socket, in the
//! [HashiCorp go-plugin] model, and reach the kernel beside its in-process
//! ones, each as its service's generated trait, which an in-process one is
//! too: an aggregate a [`CommandHandlerService`], a policy a
//! [`PolicyService`], a projector a [`ProjectorService`].
//!
//! For each remote `component` entry of a [`HostConfig`], [`Host::start`]:
//!
//! 1. launches the child with its launch command (the config's, or its
//!    language's default: [`Language::launched_by`]), `ANGZARR_SOCKET` set
//!    to the socket path the host chose (at most 103 bytes), its stdout
//!    and stderr routed where the application says ([`ChildOutput`]: by
//!    default its stdout copied to the host's stderr, its stderr the
//!    host's own), and its environment the host's with its config's `env`
//!    set over it, or that `env` alone where its entry has `inherit_env:
//!    false`;
//! 2. waits for it to be ready: a `Check` of its gRPC health
//!    (`grpc.health.v1`, the server's) answering SERVING on that socket
//!    within the start limit, there being no handshake line (decision
//!    14.80), else `EMBEDDED_REASON_CHILD_NOT_SERVING`, a child exiting
//!    first included;
//! 3. watches its health where it serves `Watch`, and calls
//!    `ComponentService.Describe`, refusing a child of another
//!    kind than its `kind` says, and one whose descriptor fails the
//!    kernel's one validation (`angzarr_embedded::validate_descriptor`,
//!    the rules a Rust registration meets too); an upcaster sidecar is not
//!    described, and may come up not serving;
//! 4. hands back, by its kind, a [`RemoteCommandHandler`] over
//!    `CommandHandlerService`, a [`RemotePolicyHandler`] over
//!    `PolicyService`, a [`RemoteProjectorHandler`] over
//!    `ProjectorService` or a [`RemoteUpcaster`] over `UpcasterService`
//!    (an upcaster sidecar), which
//!    [`Host::register`] registers with the kernel;
//! 5. supervises it: a child that exits is restarted at once, then with a
//!    backoff while restarts fail; its health is checked every interval
//!    within a deadline (and watched, where it serves a watch), and
//!    a child unhealthy past its grace is restarted, up to a restart limit
//!    past which it stays down (the child protocol's supervision, decision
//!    14.63); while it is down (exited, unhealthy, or given up) its
//!    dispatch fails retryably ([`is_retryable`]).
//!
//! A child exits when its stdin reaches end of file, or on SIGTERM; the
//! host ends its health watch and closes its stdin to stop it. The launch
//! contract is angzarr-project's `docs/design/child-protocol.md`.
//!
//! The host has no runtime and no thread of its own: every task it runs (a
//! child's supervisor, the copy of a child's output, the App's event handlers,
//! the read of a config's file) is handed to the spawner the application gives
//! it ([`Launcher::spawn_on`], [`AppBuilder::spawn_on`]), the application's
//! own or a [`TokioSpawn`] on its tokio runtime. A child's gRPC channel is
//! tonic's, and the tasks it keeps (its connection's, its request buffer's,
//! one per call) are handed to the same spawner, as hyper's executor. Its
//! children are tokio's `tokio::process` children, which
//! tokio reaps through its process-wide SIGCHLD handling: compatible with
//! a host that also launches through `tokio::process`, not with one that
//! reaps every child itself (`waitpid(-1)`).
//!
//! Every file it touches is on the filesystem the application gives it
//! ([`config::read_on`], [`Host::launcher`], [`probe`]), required, with no default: the
//! config it reads, and its children's socket files. An [`App`] built from its parts
//! ([`App::builder`]) touches none. A child's socket is opened by the child and tokio,
//! at the path that filesystem places it at.
//!
//! **It names no database.** An [`App`] is started on the store that it is handed
//! ([`Stores`]), whose host opened it and closes it: angzarr-app opens a SQLite file,
//! angzarr-coordinator-app a database of Postgres.
//!
//! **Event handlers.** An [`App`]'s policies, reactors and projectors run beside its
//! store, on tasks handed to the host's spawner, fed by its commits; [`report`]
//! is what the host is told of them.
//!
//! **A process that something else runs**, as Kubernetes does, is attached to
//! instead ([`Host::attach`], [`attach`]): asked for its description until it
//! answers, and again whenever it comes back, never started or stopped.
//!
//! [`probe`] takes one child through that contract a step at a time,
//! reporting each as passed or as the keyed failure the host would refuse
//! it with: the conformance check a client library runs against its own
//! child shim.
//!
//! [`CommandHandlerService`]: angzarr_router::cpb::CommandHandlerService
//! [`PolicyService`]: angzarr_router::cpb::PolicyService
//! [`ProjectorService`]: angzarr_router::cpb::ProjectorService
//! [`ReactorService`]: angzarr_router::cpb::ReactorService
//!
//! [HashiCorp go-plugin]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#go-plugin

mod answer;
pub mod app;
pub mod attach;
mod builder;
mod by_age;
mod children;
pub mod config;
mod configured;
pub mod coordinator;
mod door;
mod elsewhere;
pub mod error;
pub mod host;
mod ingester;
mod may_block;
mod open;
pub mod origins;
mod output;
pub mod probe;
pub mod remote;
pub mod report;
pub mod rpc;
pub mod signals;
mod spawn;
mod states;
pub mod stores;
pub mod time;
pub(crate) mod vitals;
mod wedged;
#[cfg(not(unix))]
mod without_unix;

/// Who may reach an application's aggregates from outside
/// ([`App::exposure`]): the one decision every edge in front of it asks.
pub use angzarr_coordinator::{Arrival, Exposure, Hidden, Reach};
/// The host config's schema crate, whose types [`config`] re-exports.
/// How soon a machine that vanished is noticed ([`Attach::keepalive`]).
pub use angzarr_coordinator_grpc::Keepalive;
pub use angzarr_embedded_host_config;
pub use answer::coded;
pub use app::{App, AppBuilder, Shutdown};
pub use attach::{Attach, Hangs, Place};
pub use children::Children;
pub use config::{
    ComponentConfig, ComponentKindConfig, Expose, HostConfig, Language, Languages, Launch,
    Placement, StoreConfig, Supervision,
};
pub use configured::{in_program, Configured};
pub use coordinator::{RemoteCoordinator, RemoteStreams};
pub use elsewhere::Elsewhere;
pub use error::{AppError, Embedded, HostError, NotCaughtUp};
pub use host::{runtime_socket_dir, ChildExit, Host, Launcher, Observer, SupervisorEvent, Verdict};
pub use may_block::MayBlock;
pub use output::{ChildOutput, Route, Stream, ToStderr};
pub use probe::{probe, Input, Outcome, Probed, Step, PROBE_ROOT};
pub use remote::{
    is_retryable, RemoteCommandHandler, RemotePolicyHandler, RemoteProjectorHandler,
    RemoteReactorHandler, RemoteUpcaster,
};
pub use signals::Signals;
pub use spawn::TokioSpawn;
pub use stores::Stores;
pub use time::TokioTime;
/// rust-support's filesystem seam and the operating system's calls it is
/// made with, whose [`Fs`](file_system::Fs) the host gives
/// ([`Host::launcher`]): re-exported, so an application makes one of the
/// same crates.
pub use {file_system, os};

/// This crate's en-US Fluent catalog, its name first: what a dependent
/// embeds to render this crate's diagnostics. The text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// One value of every error this crate defines, each variant once, for the
/// catalog parity test.
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    let mut samples = error::diagnostic_samples();
    samples.extend(config::diagnostic_samples());
    samples.push(Box::new(by_age::PutBackAfterZero));
    samples
}

#[cfg(test)]
#[path = "fake_child.test.rs"]
pub(crate) mod fake_child;

#[cfg(test)]
#[path = "disk.test.rs"]
pub(crate) mod disk;

#[cfg(test)]
#[path = "alone.test.rs"]
pub(crate) mod alone;

#[cfg(test)]
#[path = "counted.test.rs"]
pub(crate) mod counted;

#[cfg(test)]
#[path = "clock.test.rs"]
pub(crate) mod clock;
#[cfg(test)]
#[path = "hooks.test.rs"]
pub(crate) mod hooks;

#[cfg(test)]
#[path = "served.test.rs"]
pub(crate) mod served;

#[cfg(test)]
#[path = "../../angzarr-ports/src/traced.test.rs"]
pub(crate) mod traced;

#[cfg(test)]
#[path = "forwarding.test.rs"]
mod forwarding;

#[cfg(test)]
#[path = "seating.test.rs"]
pub(crate) mod seating;

/// The benchmarks' aggregate, typed: what the state calls' tests count with.
#[cfg(test)]
#[path = "../benches/embedded/aggregate.rs"]
pub(crate) mod tally;

#[cfg(test)]
#[path = "described.test.rs"]
pub(crate) mod described;
