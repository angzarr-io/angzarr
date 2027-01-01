//! A fake remote aggregate for the host's tests: this very test binary, run
//! again as the child. The host launches it as
//! `<test binary> --exact fake_child::entry --nocapture` with
//! `ANGZARR_FAKE_CHILD` set to a mode; [`entry`] is a no-op in every other
//! run. libtest's own "running 1 test" line is on its stdout, as a chatty
//! child's would be: the host never reads it.
//!
//! The child serves stub `CommandHandlerService` and `ComponentService`s
//! on `ANGZARR_SOCKET`, describing itself as `ANGZARR_FAKE_NAME` (an
//! aggregate whose program version is `pid-<its pid>`, so a test can tell one
//! child from its restart), and handles a command by its type URL's last
//! segment:
//!
//! - `...Refuse`: refused, OK, with the typed refusal [`refusal`]
//!   (decision 14.124: a refusal is an answer, never a status), its
//!   descriptor declaring it for each of [`REFUSING`];
//! - `...Break`: INTERNAL, with an ErrorInfo (reason `PLAYER_BROKE`, a
//!   code the router does not know, metadata `seat = 3`): a bug;
//! - `...Die`: the process exits with code 7, mid-call;
//! - `...Hang`: never answers;
//! - `...Count`: decodes the snapshot it is handed, as an aggregate that
//!   keeps its own state does, and answers one that it cannot decode as the
//!   router does; else one event, [`counted`], of what it was handed;
//! - `...Trace`: one event whose value is the trace that the call came in, as its
//!   header says it;
//! - anything else: one event, [`noted`], on the command's cover, program
//!   version `pid-<its pid>`.
//!
//! A fact is recorded as any other command is: one event, [`noted`].
//!
//! `ANGZARR_FAKE_KIND` makes it another kind (unset: an aggregate):
//!
//! - `policy`: a `PolicyService` from `ANGZARR_FAKE_INPUT` to
//!   `ANGZARR_FAKE_TARGET`, reacting to a `...Seated` event with
//!   [`HOLD`] and a `...SeatedBig` one with [`HOLD_TOO_MUCH`], each to the
//!   event's root and caused by it; and answering a refusal with the fact
//!   [`SEAT_RELEASED`] for the trigger's root, caused by the trigger, its
//!   value the refused command's type URL;
//! - `projector`: a `ProjectorService` of `ANGZARR_FAKE_INPUT`'s events,
//!   failing an event by its type URL's last segment: `...Break` INTERNAL
//!   (`PROJECTOR_BROKE`), `...Refuse` FAILED_PRECONDITION
//!   (`VIEW_REFUSED`), `...Down` UNAVAILABLE (`VIEW_DB_DOWN`) every time,
//!   and the first time only, `...Flaky` UNAVAILABLE (`VIEW_DB_DOWN`) and
//!   `...Stale` ABORTED (`VIEW_STALE`).
//!
//! - `reactor`: a `ReactorService` of `ANGZARR_FAKE_INPUT`'s events, declared
//!   idempotent where `ANGZARR_FAKE_IDEMPOTENT` is set, its verdict SKIP on a
//!   `...Done` event, unset on an `...Unsure` one, DELIVER beside an output on a
//!   `...Both` one and DELIVER on any other; it logs `verdict <type>` and
//!   `act <type> <key>`, and has no act for a refusal.
//!
//! A policy or projector appends a line to `ANGZARR_FAKE_LOG` for each call:
//! `handle <type>` per event, `refused <typed refusal type URL>`.
//!
//! - `upcaster`: an upcaster sidecar (decision 14.39), serving
//!   `UpcasterService` and gRPC health, and described (decision 14.155) as
//!   the upcaster of `ANGZARR_FAKE_AGGREGATE`, its name its component's,
//!   its rules taking `test.table.v0.Sit`, `...v0.Die` and `...v0.Bad` to
//!   `test.table.v1.Seat`; answering each page keyed by its sequence: a page whose event is
//!   `/test.table.v0.Sit` comes back `/test.table.v1.Seat`;
//!   `...v0.Die` exits with code 7 mid-call; `...v0.Bad` is INTERNAL
//!   (`UPCAST_RULE_BROKE`); any other passes through.
//!
//! Every kind serves gRPC health on `ANGZARR_SOCKET`, as the child protocol
//! says a child must (its readiness: there is no handshake line): SERVING,
//! or `ANGZARR_FAKE_HEALTH`'s ([`health`]: `none` serves no health at
//! all); given `ANGZARR_FAKE_CONTROL`, a Unix socket's path, it
//! connects there as it starts, and each byte read sets its status (`1`
//! SERVING, any other NOT_SERVING) but `x`, which makes it exit with code
//! 0; and it writes `h` there when a
//! `...Hang` command reaches it, so a test knows the call is in flight.
//! Given `ANGZARR_FAKE_CHECK_HANG`, a path, a health `Check` made while a
//! file is there never answers (a wedged child, its health watch still
//! answering); one made once it is gone answers as ever.
//!
//! An aggregate appends `handle <type URL> pid-<its pid>` to
//! `ANGZARR_FAKE_LOG` for each command, before it acts on it.
//!
//! It exits with code 0 when its stdin reaches end of file.

use std::collections::BTreeMap;
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::OnceLock;

use angzarr_proto::v1 as pb;
use angzarr_proto::Any;
use prost::Message;
use test_dir::{OnPanic, TestDir};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Request, Response, Status, Streaming};
use tonic_types::pb::{ErrorInfo, Status as RpcStatus};

use crate::config::{ComponentConfig, HostConfig, Supervision};
use crate::host::SOCKET_ENV;
use angzarr_proto_component::calls::EventPart;
use angzarr_proto_component::v1::command_handler_service_server::{
    CommandHandlerService, CommandHandlerServiceServer,
};
use angzarr_proto_component::v1::component_service_server::{
    ComponentService, ComponentServiceServer,
};
use angzarr_proto_component::v1::policy_service_server::{PolicyService, PolicyServiceServer};
use angzarr_proto_component::v1::projector_service_server::{
    ProjectorService, ProjectorServiceServer,
};
use angzarr_proto_component::v1::reactor_service_server::{ReactorService, ReactorServiceServer};
use angzarr_proto_component::v1::upcaster_service_server::{
    UpcasterService, UpcasterServiceServer,
};
use angzarr_proto_component::v1::DescribeRequest;
use angzarr_proto_status::call::{one, whole};
use angzarr_router::cpb;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_server::{Health, HealthServer};
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

/// The variable naming the fake's mode.
pub(crate) const MODE_ENV: &str = "ANGZARR_FAKE_CHILD";
/// The variable naming a file the fake adds a line to (its pid) when it
/// exits on stdin's end, and only then: a kill or a signal leaves no mark,
/// so the file has one line per child stopped by its stdin's end.
pub(crate) const EOF_MARK_ENV: &str = "ANGZARR_FAKE_EOF_MARK";
/// The variable naming the component it describes.
pub(crate) const NAME_ENV: &str = "ANGZARR_FAKE_NAME";
/// The variable naming its kind: [`kind`]'s; an aggregate when unset.
pub(crate) const KIND_ENV: &str = "ANGZARR_FAKE_KIND";
/// A policy's or projector's input aggregate.
pub(crate) const INPUT_ENV: &str = "ANGZARR_FAKE_INPUT";
/// Set: a reactor declares itself idempotent.
pub(crate) const IDEMPOTENT_ENV: &str = "ANGZARR_FAKE_IDEMPOTENT";
/// The file a policy or projector logs its calls to.
pub(crate) const LOG_ENV: &str = "ANGZARR_FAKE_LOG";
/// A file the fake writes its environment's names to, one a line, as it
/// starts.
pub(crate) const ENV_LOG_ENV: &str = "ANGZARR_FAKE_ENV_LOG";
/// The line the noisy fake writes on stderr.
pub(crate) const NOISY_STDERR: &str = "player: noise on stderr";
/// Its health as it starts: [`health`]'s; SERVING when unset.
pub(crate) const HEALTH_ENV: &str = "ANGZARR_FAKE_HEALTH";
/// The Unix socket a child reads its health from, byte by byte.
pub(crate) const CONTROL_ENV: &str = "ANGZARR_FAKE_CONTROL";
/// The aggregate an aggregate describes; its described name when unset.
pub(crate) const AGGREGATE_ENV: &str = "ANGZARR_FAKE_AGGREGATE";
/// A path: while a file is there, a health `Check` never answers.
pub(crate) const CHECK_HANG_ENV: &str = "ANGZARR_FAKE_CHECK_HANG";
/// Set: its health answers `Check` and refuses `Watch` (UNIMPLEMENTED), as
/// a health server that serves only what child-protocol.md §2 requires.
pub(crate) const NO_WATCH_ENV: &str = "ANGZARR_FAKE_NO_WATCH";
/// Milliseconds: how old a connection to it gets, as with a server that sets a maximum
/// connection age. It then lets what is open finish and takes nothing new. None when unset.
pub(crate) const AGE_ENV: &str = "ANGZARR_FAKE_AGE_MS";
/// A reason: its `Describe` fails FAILED_PRECONDITION under that key, its
/// metadata `seats=6`.
pub(crate) const DESCRIBE_FAILS_ENV: &str = "ANGZARR_FAKE_DESCRIBE_FAILS";
/// A path: while a file is there, the fake describes itself as the
/// component it names, its name and its aggregate both.
pub(crate) const RENAMED_ENV: &str = "ANGZARR_FAKE_RENAMED";

/// What the fake writes on its control socket when a `...Hang` command
/// reaches it.
pub(crate) const HUNG: u8 = b'h';

/// What the stopping fake ([`mode::STOPPING`]) writes to the control
/// socket once its stdin has ended and its health reports NOT_SERVING.
pub(crate) const STOPPING: u8 = b'e';

/// Read from the control socket, it makes the fake exit with code 0.
pub(crate) const EXIT: u8 = b'x';

/// Read from the control socket, it makes the fake close every connection to it, the
/// calls on them included, and live on, taking new ones.
pub(crate) const CLOSE: u8 = b'c';

/// The connections made to the fake's socket: a second hold on each, to close it by.
static CONNECTIONS: std::sync::Mutex<Vec<std::os::unix::net::UnixStream>> =
    std::sync::Mutex::new(Vec::new());

/// The control socket's writing half, once the fake has connected: where
/// a `...Hang` command says it arrived.
static CONTROL: std::sync::OnceLock<tokio::sync::Mutex<tokio::net::unix::OwnedWriteHalf>> =
    std::sync::OnceLock::new();

/// A child's health as it starts, besides SERVING.
pub(crate) mod health {
    /// NOT_SERVING.
    pub(crate) const NOT_SERVING: &str = "not-serving";
    /// UNKNOWN.
    pub(crate) const UNKNOWN: &str = "unknown";
    /// SERVICE_UNKNOWN (a Watch's answer for a service it does not know).
    pub(crate) const SERVICE_UNKNOWN: &str = "service-unknown";
    /// No health service at all.
    pub(crate) const NONE: &str = "none";
}

/// The kinds besides an aggregate.
pub(crate) mod kind {
    pub(crate) const POLICY: &str = "policy";
    pub(crate) const PROJECTOR: &str = "projector";
    pub(crate) const REACTOR: &str = "reactor";
    pub(crate) const UPCASTER: &str = "upcaster";
    pub(crate) const INGESTER: &str = "ingester";
}

/// The command a policy answers `...Seated` with.
pub(crate) const HOLD: &str = "/test.wallet.v1.Hold";
/// The command a policy answers `...SeatedBig` with.
pub(crate) const HOLD_TOO_MUCH: &str = "/test.wallet.v1.HoldTooMuch";
/// The fact a policy answers a refusal with.
pub(crate) const SEAT_RELEASED: &str = "/test.table.v1.SeatReleased";

/// The fake's behaviours.
pub(crate) mod mode {
    /// Serve on the socket the host chose.
    pub(crate) const SERVE: &str = "serve";
    /// Lines of chatter on stdout and one on stderr
    /// ([`NOISY_STDERR`](super::NOISY_STDERR)), then serve.
    pub(crate) const NOISY: &str = "noisy";
    /// Never listen on the path; wait for stdin's end.
    pub(crate) const SILENT: &str = "silent";
    /// Exit with status 3 at once, before any health Check is answered.
    pub(crate) const EXITS: &str = "exits";
    /// Serve, and ignore stdin's end: SIGTERM (its default action) stops
    /// it.
    pub(crate) const STUBBORN: &str = "stubborn";
    /// Serve, and ignore stdin's end and SIGTERM: only SIGKILL stops it.
    pub(crate) const DEAF: &str = "deaf";
    /// Close stdout, then serve: the host sees stdout's end while the
    /// child lives on.
    pub(crate) const CLOSES_STDOUT: &str = "closes-stdout";
    /// Serve; on stdin's end, exit only once no health watch is open, as a
    /// server letting its calls in flight finish does.
    pub(crate) const GRACEFUL: &str = "graceful";
    /// Serve; on stdin's end, report its liveness and readiness
    /// NOT_SERVING, as a server stopping does, write
    /// [`STOPPING`](super::STOPPING) to the control socket, and exit
    /// once it reads [`EXIT`](super::EXIT) there.
    pub(crate) const STOPPING: &str = "stopping";
    /// Write more on stdout than a pipe holds
    /// ([`FLOOD_BYTES`](super::FLOOD_BYTES)), then serve: it serves only
    /// once the host drains its stdout.
    pub(crate) const FLOOD: &str = "flood";
}

/// What the flooding fake writes on stdout before it listens: four times
/// Linux's default pipe capacity.
pub(crate) const FLOOD_BYTES: usize = 4 * 65_536;

/// The `...Refuse` commands the fake's tests send, each declaring
/// [`refusal`]'s type (`(command).refuses`), so the kernel takes its
/// refusal as declared (decision 14.124).
pub(crate) const REFUSING: &[&str] = &["test.player.v1.Refuse", "examples.blackjack.Refuse"];

/// The other commands the fake's tests send it, each answered with one
/// [`noted`] event.
const ANSWERED: &[&str] = &[
    "test.player.v1.SitDown",
    "test.player.v1.Bet",
    "test.player.v1.Count",
    "test.player.v1.Trace",
    "test.player.v1.Break",
    "test.player.v1.Die",
    "examples.blackjack.SitDown",
    "examples.blackjack.Hang",
    "examples.blackjack.Die",
];

/// The fake's command descriptors: [`REFUSING`], declaring [`refusal`]'s
/// type, and [`ANSWERED`]; every one emitting [`noted`]'s type.
fn refusing_commands() -> Vec<pb::CommandDescriptor> {
    let refused = refusal().type_url.trim_start_matches('/').to_string();
    let refusing = (REFUSING.iter()).map(|command| pb::CommandDescriptor {
        type_name: command.to_string(),
        refuses: vec![refused.clone()],
        emits: vec![NOTED.to_string()],
        ..pb::CommandDescriptor::default()
    });
    let answered = (ANSWERED.iter()).map(|command| pb::CommandDescriptor {
        type_name: command.to_string(),
        emits: vec![NOTED.to_string()],
        ..pb::CommandDescriptor::default()
    });
    refusing.chain(answered).collect()
}

/// The full name of the one event the fake answers every input with.
const NOTED: &str = "test.player.v1.Noted";

/// The full name of the player's current event, the shape the tests'
/// upcasters bring a stored `Noted` to.
const NOTED_AGAIN: &str = "test.player.v1.NotedAgain";

/// The typed refusal a `...Refuse` command is answered with.
pub(crate) fn refusal() -> Any {
    Any {
        type_url: "/examples.blackjack.TableFull".to_string(),
        value: vec![8, 6].into(),
    }
}

/// The launch command that runs this binary as the fake child.
pub(crate) fn launch() -> Vec<String> {
    vec![
        std::env::current_exe()
            .unwrap()
            .to_string_lossy()
            .into_owned(),
        "--exact".to_string(),
        "fake_child::entry".to_string(),
        "--nocapture".to_string(),
    ]
}

/// An entry of a config's `components`.
pub(crate) type Entry = (String, ComponentConfig);

/// The entry of component `name`, which owns the aggregate `owns`, its child
/// the fake in `mode`.
pub(crate) fn aggregate(owns: &str, name: &str, mode: &str) -> Entry {
    let env = [(MODE_ENV, mode), (NAME_ENV, name), (AGGREGATE_ENV, owns)];
    let entry = ComponentConfig {
        launch: Some(launch()),
        inherit_env: Some(false),
        ..ComponentConfig::default()
    };
    with((name.to_string(), entry), &env)
}

/// The entry of the component `name`, which is in the program.
pub(crate) fn in_program(name: &str) -> Entry {
    (name.to_string(), ComponentConfig::default())
}

/// `component`, its child given `env` besides.
pub(crate) fn with((name, mut entry): Entry, env: &[(&str, &str)]) -> Entry {
    let env = env
        .iter()
        .map(|(name, held)| (name.to_string(), held.to_string()));
    entry.env.extend(env);
    (name, entry)
}

/// The tokio runtime the tests' hosts run on, as an application's own
/// runtime is: built once per test process, and running until it ends.
pub(crate) fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("the tests' runtime builds")
    })
}

/// The socket directory the tests give their hosts, as an application's
/// host gives its own ([`Host::launcher`](crate::host::Host::launcher)):
/// short whatever `$TMPDIR` is, as a Unix socket's path must be. A test
/// that counts its sockets gives a directory of its own beside it.
///
/// It goes with the test's process, and with it what is in it: a test that
/// lets go of its host ends before the host's supervisors, on the tests'
/// [`runtime`], have removed their children's sockets.
pub(crate) fn sockets() -> &'static Path {
    static SOCKETS: OnceLock<TestDir> = OnceLock::new();
    extern "C" fn removed() {
        if let Some(sockets) = SOCKETS.get() {
            let _ = std::fs::remove_dir_all(sockets.path());
        }
    }
    let made = || {
        // SAFETY: `removed` may be called at any moment of the process, its end included:
        // it reads a value that is never dropped, and unwinds nowhere.
        unsafe { libc::atexit(removed) };
        TestDir::under(Path::new("/tmp"), "angzarr-sockets", OnPanic::Remove)
    };
    SOCKETS.get_or_init(made).path()
}

/// A host started and stopped from a test's own thread, on the tests'
/// [`runtime`].
impl crate::host::Host {
    /// [`Host::start`](crate::host::Host::start), awaited on the tests'
    /// runtime, its sockets in [`sockets`].
    pub(crate) fn start_blocking(
        config: HostConfig,
    ) -> Result<crate::host::Host, crate::error::HostError> {
        runtime().block_on(crate::host::Host::start(
            config,
            sockets(),
            crate::disk::given(),
            crate::TokioTime::new(),
        ))
    }

    /// [`Host::start_blocking`], its sockets in `sockets` and its
    /// supervisors held at `hooks`' points.
    pub(crate) fn start_with(
        config: HostConfig,
        sockets: &std::path::Path,
        hooks: crate::hooks::Hooks,
    ) -> Result<crate::host::Host, crate::error::HostError> {
        let time = hooks.time();
        let launcher = crate::host::Host::launcher(config, sockets, crate::disk::given(), time);
        runtime().block_on(hooks.on(launcher).start())
    }

    /// [`Host::shutdown`](crate::host::Host::shutdown), awaited on the
    /// tests' runtime.
    pub(crate) fn shutdown_blocking(self) -> Vec<(String, crate::host::ChildExit)> {
        runtime().block_on(self.shutdown())
    }
}

/// A [`ChildOutput`](crate::output::ChildOutput) that keeps what each
/// child writes, by component and stream, as a daemon's log would.
#[derive(Clone, Debug, Default)]
pub(crate) struct Captured(Kept);

/// What each child wrote, by component and stream.
type Kept = std::sync::Arc<std::sync::Mutex<BTreeMap<(String, crate::output::Stream), Vec<u8>>>>;

impl Captured {
    /// What `component`'s child has written on `stream` so far.
    pub(crate) fn text(&self, component: &str, stream: crate::output::Stream) -> String {
        let kept = self.0.lock().unwrap();
        let bytes = kept.get(&(component.to_string(), stream));
        String::from_utf8_lossy(bytes.map_or(&[][..], Vec::as_slice)).into_owned()
    }
}

impl crate::output::ChildOutput for Captured {
    fn route(&self, component: &str, stream: crate::output::Stream) -> crate::output::Route {
        crate::output::Route::Into(Box::pin(Keeping {
            kept: self.0.clone(),
            key: (component.to_string(), stream),
        }))
    }
}

/// A writer into one stream's place in a [`Captured`].
struct Keeping {
    kept: Kept,
    key: (String, crate::output::Stream),
}

impl tokio::io::AsyncWrite for Keeping {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let mut kept = self.kept.lock().unwrap();
        kept.entry(self.key.clone())
            .or_default()
            .extend_from_slice(buf);
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Whether `holds` comes to hold within `limit`, asked every 10 ms: for
/// what a host's supervisors do on their runtime after a call has
/// returned (a dropped host's children stopping).
pub(crate) fn eventually(limit: std::time::Duration, holds: impl Fn() -> bool) -> bool {
    let started = std::time::Instant::now();
    while !holds() {
        if started.elapsed() >= limit {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    true
}

/// A config of `aggregates`, with short waits so the tests are quick, its
/// store in memory: the default path is relative to the working directory,
/// the crate's own for a test, so a test that wants a file names one under
/// its `TestDir`.
pub(crate) fn config(aggregates: Vec<Entry>) -> HostConfig {
    HostConfig {
        store: angzarr_embedded_host_config::StoreConfig {
            in_memory: true,
            ..Default::default()
        },
        listen: None,
        management_listen: None,
        retry: Default::default(),
        components: aggregates,
        supervision: Supervision {
            handshake_timeout_ms: NonZeroU64::new(20_000).unwrap(),
            initial_backoff_ms: NonZeroU64::new(50).unwrap(),
            max_backoff_ms: NonZeroU64::new(200).unwrap(),
            shutdown_grace_ms: 3_000,
            terminate_grace_ms: 3_000,
            call_timeout_ms: NonZeroU64::new(20_000).unwrap(),
            // No test waits for a check: one that is about checks holds
            // the supervisor's time (`Hooks::clock`) and moves it itself.
            health_check_interval_ms: NonZeroU64::new(3_600_000).unwrap(),
            health_check_deadline_ms: NonZeroU64::new(3_600_000).unwrap(),
            unhealthy_grace_ms: 3_600_000,
            unhealthy_restart_limit: 3,
            unhealthy_reset_ms: 3_600_000,
            socket_dir: None,
            ..Supervision::default()
        },
    }
}

/// The child's entry: a no-op unless this run is the fake.
#[test]
fn entry() {
    let Ok(mode) = std::env::var(MODE_ENV) else {
        return;
    };
    let name = std::env::var(NAME_ENV).unwrap_or_default();
    if let Some(log) = std::env::var_os(ENV_LOG_ENV) {
        let names: Vec<String> = std::env::vars_os()
            .map(|(name, _)| name.to_string_lossy().into_owned())
            .collect();
        crate::disk::write(log, names.join("\n")).unwrap();
    }
    if mode == mode::DEAF {
        // SAFETY: setting a signal's disposition to SIG_IGN installs no
        // handler code; nothing else here touches SIGTERM.
        unsafe {
            libc::signal(libc::SIGTERM, libc::SIG_IGN);
        }
    }
    if ![mode::STUBBORN, mode::DEAF, mode::STOPPING].contains(&mode.as_str()) {
        let graceful = mode == mode::GRACEFUL;
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
            // A graceful server lets its calls in flight finish: a health
            // watch the host keeps open holds it up, for good.
            while graceful && WATCHES.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            if let Some(mark) = std::env::var_os(EOF_MARK_ENV) {
                let mut marked = crate::disk::append(mark).unwrap();
                writeln!(marked, "{}", std::process::id()).unwrap();
            }
            std::process::exit(0);
        });
    }
    match mode.as_str() {
        mode::SILENT => park(),
        mode::EXITS => std::process::exit(3),
        mode::NOISY => {
            say("Loading player...");
            say("");
            eprintln!("{NOISY_STDERR}");
            serve(name, false, false)
        }
        mode::CLOSES_STDOUT => serve(name, true, false),
        mode::FLOOD => serve(name, false, true),
        _ => serve(name, false, false),
    }
}

fn say(line: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{line}").unwrap();
    out.flush().unwrap();
}

fn park() -> ! {
    loop {
        std::thread::park();
    }
}

/// What a fake's health holds: its liveness and readiness statuses, and
/// whether its liveness is not served (answered NOT_FOUND).
#[derive(Clone, Copy)]
struct Held {
    liveness: i32,
    readiness: i32,
    liveness_unserved: bool,
}

impl Held {
    /// Both statuses `status`, both served.
    fn both(status: ServingStatus) -> Held {
        Held {
            liveness: status as i32,
            readiness: status as i32,
            liveness_unserved: false,
        }
    }

    /// `byte`, read from the control socket, applied: `1` both SERVING,
    /// `R` readiness SERVING, `r` readiness NOT_SERVING, `n` liveness not
    /// served, anything else both NOT_SERVING.
    fn told(self, byte: u8) -> Held {
        let not_serving = ServingStatus::NotServing as i32;
        match byte {
            b'1' => Held::both(ServingStatus::Serving),
            b'R' => Held {
                readiness: ServingStatus::Serving as i32,
                ..self
            },
            b'r' => Held {
                readiness: not_serving,
                ..self
            },
            b'n' => Held {
                liveness_unserved: true,
                ..self
            },
            _ => Held::both(ServingStatus::NotServing),
        }
    }

    /// The status of `service`: each name's own; the overall status
    /// (`""`) NOT_SERVING while the two differ; NOT_FOUND for a name not
    /// served.
    fn of(&self, service: &str) -> Result<i32, Status> {
        use angzarr_proto_transport_embedded::child_protocol::{
            LIVENESS_SERVICE, READINESS_SERVICE,
        };
        match service {
            LIVENESS_SERVICE if self.liveness_unserved => Err(Status::not_found(service)),
            LIVENESS_SERVICE => Ok(self.liveness),
            READINESS_SERVICE => Ok(self.readiness),
            "" if self.liveness == self.readiness => Ok(self.liveness),
            "" => Ok(ServingStatus::NotServing as i32),
            _ => Err(Status::not_found(service.to_string())),
        }
    }
}

/// The health a child starts with (`started`, [`HEALTH_ENV`]'s), changed by
/// each byte read from the control socket [`CONTROL_ENV`] names, if any
/// ([`Held::told`]).
async fn health_status(started: &str) -> tokio::sync::watch::Receiver<Held> {
    let initial = match started {
        health::NOT_SERVING => ServingStatus::NotServing,
        health::UNKNOWN => ServingStatus::Unknown,
        health::SERVICE_UNKNOWN => ServingStatus::ServiceUnknown,
        _ => ServingStatus::Serving,
    };
    let (set, status) = tokio::sync::watch::channel(Held::both(initial));
    let Ok(control) = std::env::var(CONTROL_ENV) else {
        std::mem::forget(set);
        return status;
    };
    let (mut control, writer) = tokio::net::UnixStream::connect(control)
        .await
        .unwrap()
        .into_split();
    let _ = CONTROL.set(tokio::sync::Mutex::new(writer));
    let set = std::sync::Arc::new(set);
    if std::env::var(MODE_ENV).is_ok_and(|mode| mode == mode::STOPPING) {
        tokio::spawn(stopped_by_stdin(std::sync::Arc::clone(&set)));
    }
    tokio::spawn(async move {
        use tokio::io::AsyncReadExt;
        let mut byte = [0u8];
        while control.read_exact(&mut byte).await.is_ok() {
            if byte[0] == EXIT {
                std::process::exit(0);
            }
            if byte[0] == CLOSE {
                close_connections();
                continue;
            }
            let now = set.borrow().told(byte[0]);
            let _ = set.send(now);
        }
        std::future::pending::<()>().await;
    });
    status
}

/// The stopping fake's stop ([`mode::STOPPING`]): once its stdin ends,
/// its health set NOT_SERVING, then [`STOPPING`] written to the control
/// socket.
async fn stopped_by_stdin(set: std::sync::Arc<tokio::sync::watch::Sender<Held>>) {
    let _ = tokio::io::copy(&mut tokio::io::stdin(), &mut tokio::io::sink()).await;
    let _ = set.send(Held::both(ServingStatus::NotServing));
    if let Some(control) = CONTROL.get() {
        use tokio::io::AsyncWriteExt;
        let _ = control.lock().await.write_all(&[STOPPING]).await;
    }
}

/// Every connection made so far closed, as a connection's own end closes it.
fn close_connections() {
    for connection in CONNECTIONS.lock().unwrap().drain(..) {
        let _ = connection.shutdown(std::net::Shutdown::Both);
    }
}

/// `connection`, held to be closed too ([`close_connections`]) where a test can say so:
/// held, it would outlive its own server's closing of it.
fn closable(connection: tokio::net::UnixStream) -> std::io::Result<tokio::net::UnixStream> {
    use std::os::fd::AsFd;
    if std::env::var_os(CONTROL_ENV).is_none() {
        return Ok(connection);
    }
    let held = connection.as_fd().try_clone_to_owned()?;
    CONNECTIONS.lock().unwrap().push(held.into());
    Ok(connection)
}

fn serve(name: String, close_stdout: bool, flood: bool) -> ! {
    let socket = PathBuf::from(std::env::var(SOCKET_ENV).expect("the host sets ANGZARR_SOCKET"));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async move {
        let _ = crate::disk::remove_file(&socket);
        if close_stdout {
            close_stdout_for_good();
        }
        if flood {
            // More than a pipe holds, before anything is served: a child
            // whose stdout is not drained blocks here.
            let mut out = std::io::stdout().lock();
            out.write_all(&[b'.'; FLOOD_BYTES]).unwrap();
            writeln!(out).unwrap();
            out.flush().unwrap();
        }
        let listener = UnixListener::bind(&socket).unwrap();
        let fake = Fake { name };
        let kind = std::env::var(KIND_ENV).unwrap_or_default();
        let started = std::env::var(HEALTH_ENV).unwrap_or_default();
        let health = match started.as_str() {
            health::NONE => None,
            _ => Some(HealthServer::new(FakeHealth {
                status: health_status(&started).await,
            })),
        };
        let mut server = tonic::transport::Server::builder();
        if let Ok(age) = std::env::var(AGE_ENV) {
            let age = std::time::Duration::from_millis(age.parse().unwrap());
            server = server.max_connection_age(age);
        }
        let server = server.add_optional_service(health);
        let server = match kind.as_str() {
            kind::UPCASTER => server
                .add_service(ComponentServiceServer::new(fake.clone()))
                .add_service(UpcasterServiceServer::new(fake)),
            kind::POLICY => server
                .add_service(ComponentServiceServer::new(fake.clone()))
                .add_service(PolicyServiceServer::new(fake)),
            kind::PROJECTOR => server
                .add_service(ComponentServiceServer::new(fake.clone()))
                .add_service(ProjectorServiceServer::new(fake)),
            kind::REACTOR => server
                .add_service(ComponentServiceServer::new(fake.clone()))
                .add_service(ReactorServiceServer::new(fake)),
            _ => server
                .add_service(ComponentServiceServer::new(fake.clone()))
                .add_service(CommandHandlerServiceServer::new(fake)),
        };
        server
            .serve_with_incoming(UnixListenerStream::new(listener).map(|one| closable(one?)))
            .await
            .unwrap();
    });
    // Reached only if the server stopped on its own.
    std::process::exit(3)
}

/// Closes the stdout pipe, so its reader sees end of file, and parks
/// /dev/null on descriptor 1 (the lowest free one, just closed), so a later
/// write to stdout goes nowhere rather than into a socket.
fn close_stdout_for_good() {
    use std::os::fd::{FromRawFd, OwnedFd};
    // SAFETY: descriptor 1 is this process's stdout, which nothing else
    // here owns; it is flushed, and closed exactly once.
    drop(unsafe { OwnedFd::from_raw_fd(1) });
    let null = crate::disk::for_writing("/dev/null").unwrap();
    std::mem::forget(null);
}

#[derive(Clone)]
struct Fake {
    name: String,
}

/// How many health watches are open on the fake: the graceful fake waits
/// for none.
static WATCHES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// A child's gRPC health: the statuses it holds ([`Held`]).
struct FakeHealth {
    status: tokio::sync::watch::Receiver<Held>,
}

#[tonic::async_trait]
impl Health for FakeHealth {
    type WatchStream = tokio_stream::wrappers::ReceiverStream<Result<HealthCheckResponse, Status>>;

    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        if std::env::var_os(CHECK_HANG_ENV).is_some_and(crate::disk::exists) {
            std::future::pending::<()>().await;
        }
        let status = self.status.borrow().of(&request.into_inner().service)?;
        Ok(Response::new(HealthCheckResponse { status }))
    }

    /// The status now, then each status it changes to.
    async fn watch(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        if std::env::var_os(NO_WATCH_ENV).is_some() {
            return Err(Status::unimplemented("no health watch"));
        }
        let service = request.into_inner().service;
        self.status.borrow().of(&service)?;
        let mut status = self.status.clone();
        let (send, sent) = tokio::sync::mpsc::channel(4);
        WATCHES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::spawn(async move {
            // Each status the name changes to, once: a change of the other
            // name's is not reported here.
            let mut last = None;
            loop {
                let Ok(now) = status.borrow_and_update().of(&service) else {
                    break;
                };
                if last != Some(now)
                    && send
                        .send(Ok(HealthCheckResponse { status: now }))
                        .await
                        .is_err()
                {
                    break;
                }
                last = Some(now);
                tokio::select! {
                    changed = status.changed() => if changed.is_err() { break },
                    _ = send.closed() => break,
                }
            }
            WATCHES.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        });
        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(
            sent,
        )))
    }
}

#[tonic::async_trait]
impl UpcasterService for Fake {
    type UpcastStream = angzarr_proto_status::call::Answers<cpb::UpcastResponse>;

    async fn upcast(
        &self,
        request: Request<Streaming<cpb::UpcastRequest>>,
    ) -> Result<Response<Self::UpcastStream>, Status> {
        let call: cpb::UpcastCall = whole(request.into_inner(), cpb::Parts::gathered).await?;
        let sent = call
            .payloads
            .into_iter()
            .filter_map(|sent| match sent.input? {
                cpb::upcast_request::Input::LonePayload(payload) => Some((None, payload)),
                cpb::upcast_request::Input::Event(page) => {
                    let event = angzarr_router::page_event(&page)?.clone();
                    Some((Some(page.plain_sequence()), event))
                }
            });
        let mut answered = Vec::new();
        for (sequence, mut payload) in sent {
            match payload.type_url.as_str() {
                "/test.table.v0.Sit" => payload.type_url = "/test.table.v1.Seat".to_string(),
                "/test.table.v0.Die" => std::process::exit(7),
                "/test.table.v0.Bad" => {
                    return Err(status(
                        tonic::Code::Internal,
                        "the upcast rule broke",
                        "UPCAST_RULE_BROKE",
                        ("type_url", "/test.table.v0.Bad"),
                        None,
                    ))
                }
                _ => {}
            }
            let key = match sequence {
                Some(sequence) => cpb::upcast_response::Key::Sequence(pb::Sequence::at(sequence)),
                None => cpb::upcast_response::Key::NoSequence(cpb::NoSequence {}),
            };
            answered.push(Ok(cpb::UpcastResponse {
                key: Some(key),
                payload: Some(payload),
                serialization: None,
            }));
        }
        Ok(Response::new(tokio_stream::iter(answered)))
    }
}

fn program_version() -> String {
    format!("pid-{}", std::process::id())
}

#[tonic::async_trait]
impl ComponentService for Fake {
    async fn describe(
        &self,
        _: Request<DescribeRequest>,
    ) -> Result<Response<pb::ComponentDescriptor>, Status> {
        use pb::component_descriptor::Kind;
        if let Ok(reason) = std::env::var(DESCRIBE_FAILS_ENV) {
            let code = tonic::Code::FailedPrecondition;
            return Err(status(code, "not now", &reason, ("seats", "6"), None));
        }
        let env = |name| std::env::var(name).unwrap_or_default();
        let renamed =
            std::env::var_os(RENAMED_ENV).and_then(|path| crate::disk::read_to_string(path).ok());
        // The aggregate it serves: the one it is renamed to
        // ([`RENAMED_ENV`]), else [`AGGREGATE_ENV`]'s, else its described
        // name.
        let aggregate = match (&renamed, env(AGGREGATE_ENV)) {
            (Some(renamed), _) => renamed.clone(),
            (None, named) if !named.is_empty() => named,
            (None, _) => self.name.clone(),
        };
        let state = Some(pb::StateDescriptor {
            type_name: "test.player.v1.State".to_string(),
        });
        let kind = match env(KIND_ENV).as_str() {
            kind::POLICY => Kind::Policy(pb::PolicyDescriptor {
                shared_facts: Vec::new(),
                input_aggregates: [env(INPUT_ENV)]
                    .into_iter()
                    .filter(|d| !d.is_empty())
                    .collect(),
                // What its React and its refusal callback answer
                // (decisions 14.126 and 14.140).
                sends: [HOLD, HOLD_TOO_MUCH, SEAT_RELEASED]
                    .map(|url| url.trim_start_matches('/').to_string())
                    .to_vec(),
            }),
            kind::UPCASTER => Kind::Upcaster(pb::UpcasterDescriptor {
                // The registered name of the component it belongs to.
                component: renamed.clone().unwrap_or_else(|| self.name.clone()),
                rules: ["Sit", "Die", "Bad"]
                    .map(|old| pb::UpcastRule {
                        from_type: format!("test.table.v0.{old}"),
                        to_type: "test.table.v1.Seat".to_string(),
                    })
                    .to_vec(),
            }),
            kind::INGESTER => Kind::Ingester(pb::IngesterDescriptor::default()),
            kind::PROJECTOR => Kind::Projector(pb::ProjectorDescriptor {
                input_aggregates: [env(INPUT_ENV)]
                    .into_iter()
                    .filter(|d| !d.is_empty())
                    .collect(),
            }),
            kind::REACTOR => Kind::Reactor(pb::ReactorDescriptor {
                input_aggregates: vec![env(INPUT_ENV)],
                idempotent: std::env::var_os(IDEMPOTENT_ENV).is_some(),
                ..pb::ReactorDescriptor::default()
            }),
            _ => Kind::Aggregate(pb::AggregateDescriptor {
                aggregate: aggregate.clone(),
                state,
                commands: refusing_commands(),
                // Its current event is what the tests' upcasters bring the
                // `Noted` it records to: an upcaster's chain ends in a
                // current type (decision 14.155).
                events: vec![pb::EventDescriptor {
                    type_name: NOTED_AGAIN.to_string(),
                    ..pb::EventDescriptor::default()
                }],
                ..Default::default()
            }),
        };
        Ok(Response::new(pb::ComponentDescriptor {
            name: renamed.unwrap_or_else(|| self.name.clone()),
            program_version: program_version(),
            kind: Some(kind),
        }))
    }
}

#[tonic::async_trait]
impl CommandHandlerService for Fake {
    async fn handle(
        &self,
        request: Request<Streaming<cpb::HandleRequest>>,
    ) -> Result<Response<cpb::HandleResponse>, Status> {
        let trace = request.metadata().get(angzarr_ports::trace::TRACEPARENT);
        let trace = trace.map(|trace| trace.as_bytes().to_vec());
        let call: cpb::HandleCall = whole(request.into_inner(), cpb::Parts::gathered).await?;
        let next = call.history.head();
        let type_url = (call.command.page.as_ref())
            .and_then(|page| page.payload.as_ref())
            .map(|any| any.type_url.clone())
            .unwrap_or_default();
        log(&format!("handle {type_url} {}", program_version()));
        if type_url.ends_with("Refuse") {
            return Ok(Response::new(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Refused(refusal())),
                program_version: program_version(),
                serialization: None,
            }));
        }
        if type_url.ends_with("Break") {
            return Err(broke());
        }
        if type_url.ends_with("Hang") {
            if let Some(control) = CONTROL.get() {
                use tokio::io::AsyncWriteExt;
                let _ = control.lock().await.write_all(&[HUNG]).await;
            }
            std::future::pending::<()>().await;
        }
        if type_url.ends_with("Die") {
            std::process::exit(7);
        }
        let event = match type_url.rsplit('.').next() {
            Some("Count") => count(&call.history)?,
            Some("Trace") => Any {
                value: trace.unwrap_or_default().into(),
                ..noted(next)
            },
            _ => noted(next),
        };
        Ok(Response::new(cpb::HandleResponse {
            answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                events: vec![event],
                state: None,
            })),
            program_version: program_version(),
            serialization: None,
        }))
    }

    async fn record(
        &self,
        request: Request<Streaming<cpb::RecordRequest>>,
    ) -> Result<Response<cpb::RecordResponse>, Status> {
        let call: cpb::RecordCall = whole(request.into_inner(), cpb::Parts::gathered).await?;
        let next = call.history.head();
        let type_url = (call.fact.page.as_ref())
            .and_then(|page| page.payload.as_ref())
            .map(|any| any.type_url.clone())
            .unwrap_or_default();
        log(&format!("record {type_url} {}", program_version()));
        Ok(Response::new(cpb::RecordResponse {
            accepted: Some(cpb::Accepted {
                events: vec![noted(next)],
                state: None,
            }),
            program_version: program_version(),
            serialization: None,
        }))
    }
}

/// [`counted`] of the events of `history`, its snapshot decoded, if it has
/// one, as the state this aggregate declares, a message.
fn count(history: &cpb::History) -> Result<Any, Status> {
    let snapshot = history.snapshot.as_ref();
    if let Some(state) = snapshot.and_then(|snapshot| snapshot.state.as_ref()) {
        let kind = angzarr_router::error::PayloadKind::Snapshot;
        angzarr_router::decode_message::<pb::Sequence>(kind, state)
            .map_err(|error| angzarr_proto_status::to_status(&error))?;
    }
    Ok(counted(history.pages.len(), snapshot.is_some()))
}

/// Appends `line` to the fake's call log, if it has one.
fn log(line: &str) {
    if let Some(path) = std::env::var_os(LOG_ENV) {
        let mut file = crate::disk::append(path).unwrap();
        writeln!(file, "{line}").unwrap();
    }
}

/// How many lines of the call log are `line`.
fn logged(line: &str) -> usize {
    std::env::var_os(LOG_ENV)
        .and_then(|path| crate::disk::read_to_string(path).ok())
        .map_or(0, |text| text.lines().filter(|l| *l == line).count())
}

/// An `Any` of `type_url` carrying `value`.
fn packed(type_url: &str, value: Vec<u8>) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: value.into(),
    }
}

/// The answers to the events of one stream, each asked for once the last is given.
type Events<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Each event of `sent` answered by `answer`.
fn each<P>(
    sent: Streaming<P>,
    answer: fn(cpb::EventCall) -> Result<P::Answer, Status>,
) -> Response<Events<P::Answer>>
where
    P: EventPart + Send + 'static,
    P::Answer: Send + 'static,
{
    let mut cover = None;
    let answers = sent.filter_map(move |part| match part {
        Ok(part) => part.taken(&mut cover).expect("in its place").map(answer),
        Err(over) => Some(Err(over)),
    });
    Response::new(Box::pin(answers))
}

/// What the policy answers to `event`.
fn reacted(event: cpb::EventCall) -> Result<cpb::ReactResponse, Status> {
    let type_url = angzarr_router::page_event(&event.event).map_or("", |a| a.type_url.as_str());
    log(&format!("handle {type_url}"));
    let command = match type_url.rsplit('.').next() {
        Some("SeatedBig") => Some(HOLD_TOO_MUCH),
        Some("Seated") => Some(HOLD),
        _ => None,
    };
    let root = event.cover.root.clone();
    let outputs = command
        .map(|command| angzarr_router::policy::command(root, packed(command, Vec::new())))
        .into_iter()
        .collect();
    // Each caused by the event it answers (decision 14.141).
    let sequence = event.event.sequence.unwrap_or_default();
    Ok(cpb::ReactResponse {
        sequence: Some(sequence),
        outputs: angzarr_router::policy::caused_by(outputs, sequence),
    })
}

/// What the projector answers to `event`.
fn projected(event: cpb::EventCall) -> Result<cpb::ProjectResponse, Status> {
    let type_url = angzarr_router::page_event(&event.event).map_or("", |a| a.type_url.as_str());
    let line = format!("handle {type_url}");
    let first = logged(&line) == 0;
    log(&line);
    let fail = |code, reason: &str| status(code, reason, reason, ("type_url", type_url), None);
    if type_url.ends_with("Break") {
        return Err(fail(tonic::Code::Internal, "PROJECTOR_BROKE"));
    }
    if type_url.ends_with("Refuse") {
        return Err(fail(tonic::Code::FailedPrecondition, "VIEW_REFUSED"));
    }
    if type_url.ends_with("Down") {
        return Err(fail(tonic::Code::Unavailable, "VIEW_DB_DOWN"));
    }
    if first && type_url.ends_with("Flaky") {
        return Err(fail(tonic::Code::Unavailable, "VIEW_DB_DOWN"));
    }
    if first && type_url.ends_with("Stale") {
        return Err(fail(tonic::Code::Aborted, "VIEW_STALE"));
    }
    Ok(cpb::ProjectResponse {
        sequence: event.event.sequence,
        ..Default::default()
    })
}

#[tonic::async_trait]
impl PolicyService for Fake {
    type ReactStream = Events<cpb::ReactResponse>;

    async fn react(
        &self,
        request: Request<Streaming<cpb::ReactRequest>>,
    ) -> Result<Response<Self::ReactStream>, Status> {
        Ok(each(request.into_inner(), reacted))
    }

    async fn handle_refusal(
        &self,
        request: Request<Streaming<angzarr_router::pb::RefusedCommand>>,
    ) -> Result<Response<cpb::HandleRefusalResponse>, Status> {
        let request = one(request.into_inner()).await?;
        let typed = request.refusal.unwrap_or_default().type_url;
        log(&format!("refused {typed}"));
        let refused = (request.command.and_then(|c| c.page))
            .and_then(|page| page.payload)
            .map_or(String::new(), |any| any.type_url);
        Ok(Response::new(cpb::HandleRefusalResponse {
            compensation: Some(packed(SEAT_RELEASED, refused.into_bytes())),
            serialization: None,
        }))
    }
}

#[tonic::async_trait]
impl ProjectorService for Fake {
    type ProjectStream = Events<cpb::ProjectResponse>;

    async fn project(
        &self,
        request: Request<Streaming<cpb::ProjectRequest>>,
    ) -> Result<Response<Self::ProjectStream>, Status> {
        Ok(each(request.into_inner(), projected))
    }
}

/// The type of the one event of `trigger`, which a reactor's trigger always is.
fn trigger_type(trigger: &cpb::ReactorTrigger) -> String {
    let book = trigger.trigger.as_ref().expect("a trigger");
    let [page] = &book.pages[..] else {
        panic!("one event: {book:?}");
    };
    let event = angzarr_router::page_event(page).expect("an event");
    event.type_url.clone()
}

#[tonic::async_trait]
impl ReactorService for Fake {
    async fn verdict(
        &self,
        request: Request<Streaming<cpb::VerdictRequest>>,
    ) -> Result<Response<cpb::VerdictResponse>, Status> {
        use cpb::ReactorVerdict::{Deliver, Skip, Unspecified};
        let request = one(request.into_inner()).await?;
        let Some(cpb::verdict_request::Cause::Trigger(trigger)) = request.cause else {
            return Err(Status::unimplemented("no act for a refusal"));
        };
        let type_url = trigger_type(&trigger);
        log(&format!("verdict {type_url}"));
        let (verdict, outputs) = match type_url.rsplit('.').next() {
            Some("Done") => (Skip, vec![cpb::Output::default()]),
            Some("Unsure") => (Unspecified, Vec::new()),
            Some("Both") => (Deliver, vec![cpb::Output::default()]),
            _ => (Deliver, Vec::new()),
        };
        Ok(Response::new(cpb::VerdictResponse {
            verdict: verdict.into(),
            outputs,
        }))
    }

    async fn react(
        &self,
        request: Request<Streaming<cpb::ReactorTrigger>>,
    ) -> Result<Response<cpb::ReactorResponse>, Status> {
        let trigger = one(request.into_inner()).await?;
        let type_url = trigger_type(&trigger);
        log(&format!("act {type_url} {:?}", trigger.key));
        if type_url.ends_with("Break") {
            return Err(broke());
        }
        Ok(Response::new(cpb::ReactorResponse::default()))
    }

    async fn handle_refusal(
        &self,
        _: Request<Streaming<cpb::ReactorRefusal>>,
    ) -> Result<Response<cpb::HandleRefusalResponse>, Status> {
        Err(Status::unimplemented("no act for a refusal"))
    }
}

/// What a `...Count` answers, handed `events` events, and a snapshot or none.
pub(crate) fn counted(events: usize, snapshot: bool) -> Any {
    let told = format!("{events} events, a snapshot: {snapshot}");
    packed(&noted(0).type_url, told.into_bytes())
}

/// The one event a command is answered with: `Noted`, its value the
/// stream's next sequence when the command arrived.
pub(crate) fn noted(next: u64) -> Any {
    Any {
        type_url: "/test.player.v1.Noted".to_string(),
        value: next.to_le_bytes().to_vec().into(),
    }
}

fn broke() -> Status {
    status(
        tonic::Code::Internal,
        "the player's handler broke",
        "PLAYER_BROKE",
        ("seat", "3"),
        None,
    )
}

/// A status as angzarr's client libraries answer one: `code` and
/// `message`, and in its details an ErrorInfo of `reason` and the one
/// `metadata` pair, then `typed`, if any.
fn status(
    code: tonic::Code,
    message: &str,
    reason: &str,
    metadata: (&str, &str),
    typed: Option<Any>,
) -> Status {
    let info = ErrorInfo {
        reason: reason.to_string(),
        domain: "angzarr.io".to_string(),
        metadata: [(metadata.0.to_string(), metadata.1.to_string())].into(),
    };
    let info = Any {
        type_url: "type.googleapis.com/google.rpc.ErrorInfo".to_string(),
        value: info.encode_to_vec().into(),
    };
    let rpc = RpcStatus {
        code: code as i32,
        message: message.to_string(),
        details: std::iter::once(info).chain(typed).map(Into::into).collect(),
    };
    Status::with_details(code, message, rpc.encode_to_vec().into())
}

/// The host's time as a test moves it: each sleep is recorded, moves the
/// clock past it and ends at once, so a wait of any length is the host's
/// to end and a test sees which waits were asked for.
pub(crate) struct Virtual {
    now: std::sync::Mutex<std::time::SystemTime>,
    slept: std::sync::Mutex<Vec<std::time::Duration>>,
}

impl Virtual {
    pub(crate) fn new() -> Virtual {
        Virtual {
            now: std::sync::Mutex::new(std::time::UNIX_EPOCH),
            slept: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Every sleep asked for, in order.
    pub(crate) fn slept(&self) -> Vec<std::time::Duration> {
        self.slept.lock().unwrap().clone()
    }
}

impl angzarr_embedded::Time for Virtual {
    fn sleep(
        &self,
        after: std::time::Duration,
    ) -> angzarr_embedded::angzarr_ports::BoxFuture<'_, ()> {
        self.slept.lock().unwrap().push(after);
        *self.now.lock().unwrap() += after;
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> angzarr_embedded::Timestamp {
        angzarr_embedded::Timestamp::UNIX_EPOCH + self.steady()
    }

    fn steady(&self) -> std::time::Duration {
        let now = *self.now.lock().unwrap();
        now.duration_since(std::time::UNIX_EPOCH)
            .expect("past 1970")
    }

    fn draw(&self) -> f64 {
        0.5
    }
}
