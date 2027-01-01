//! A coordinator attached to a business process that it did not start: the
//! process is another program of its own (the fake child, launched here as
//! Kubernetes would, or a server on a runtime of its own that can be killed
//! outright and holds its answer until told). Nothing is slept for: the
//! observer says what happened, and a test's clock moves only by hand.

use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use angzarr_embedded::angzarr_ports::runtime_readiness::LIVENESS_SERVICE;
use angzarr_embedded::testing::{Logged, MemoryStore};
use angzarr_embedded::Registry;
use angzarr_proto::v1::component_descriptor::Kind;
use angzarr_proto_component::v1::component_service_server::{
    ComponentService, ComponentServiceServer,
};
use angzarr_proto_component::v1::DescribeRequest;
use angzarr_router::cpb::{self, CommandHandlerService};
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;
use coded_diagnostic::Diagnostic;
use test_dir::TestFile;
use tokio::sync::{mpsc, Semaphore};
use tokio_stream::wrappers::{TcpListenerStream, UnixListenerStream};
use tonic::{Request, Response, Status};
use tonic_health::server::HealthReporter;
use tonic_health::ServingStatus;

use super::*;
use crate::clock::ManualClock;
use crate::counted::Logging;
use crate::fake_child::{self, mode};
use crate::{App, TokioTime};

/// Longer than anything here takes: how a broken build fails instead of
/// hanging, never how a test passes.
pub(super) const SAFETY_NET: Duration = Duration::from_secs(30);

/// What a program is told of the process it is attached to, in order.
struct Told(mpsc::UnboundedReceiver<String>);

impl Told {
    async fn next(&mut self) -> String {
        let next = tokio::time::timeout(SAFETY_NET, self.0.recv());
        next.await.expect("told in time").expect("still observed")
    }

    /// The next that is not a try that failed.
    async fn next_but_tries(&mut self) -> String {
        loop {
            let next = self.next().await;
            if !next.starts_with("tried") {
                return next;
            }
        }
    }
}

/// `attach`, and what its program is told: `tried` or `alert` for a try that
/// failed, `published`, `withdrawn`, or `refused` with the error's code.
fn observed(attach: Attach) -> (Attach, Told) {
    let (tell, told) = mpsc::unbounded_channel();
    let observer: Observer = Arc::new(move |_: &str, event: &SupervisorEvent<'_>| {
        let said = match event {
            SupervisorEvent::Applied(true) => "published".to_string(),
            SupervisorEvent::Applied(false) => "withdrawn".to_string(),
            SupervisorEvent::NotDescribed { alert: false, .. } => "tried".to_string(),
            SupervisorEvent::NotDescribed { alert: true, .. } => "alert".to_string(),
            SupervisorEvent::Misconfigured(error) => format!("refused {}", error.code()),
            other => panic!("not of a process attached to: {other:?}"),
        };
        let _ = tell.send(said);
        Box::pin(std::future::ready(()))
    });
    (attach.observed_by(observer), Told(told))
}

/// The orders component on `socket`, attached to on the system's time.
fn orders_on(socket: &Path) -> (Attach, Told) {
    let place = Place::socket(socket);
    observed(Host::attach("orders", place, TokioTime::new()))
}

/// A business process that somebody else started, killed as it is dropped.
struct Started {
    child: Child,
}

impl Started {
    /// The fake component `orders`, of the aggregate `order`, on `socket`; its
    /// version is its process's id. While there is a file at `renamed`, it is
    /// the component that the file names.
    fn on(socket: &Path, renamed: &Path) -> Started {
        Started::with(socket, &[(fake_child::RENAMED_ENV, renamed)])
    }

    /// The same on `socket`, with the variables `more`.
    fn with(socket: &Path, more: &[(&str, &Path)]) -> Started {
        let launch = fake_child::launch();
        let child = Command::new(&launch[0])
            .args(&launch[1..])
            .env(crate::host::SOCKET_ENV, socket)
            .env(fake_child::MODE_ENV, mode::SERVE)
            .env(fake_child::NAME_ENV, "orders")
            .env(fake_child::AGGREGATE_ENV, "order")
            .envs(more.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .expect("the fake starts");
        Started { child }
    }

    fn version(&self) -> String {
        format!("pid-{}", self.child.id())
    }

    fn runs(&mut self) -> bool {
        self.child.try_wait().expect("asked").is_none()
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A business process of this program, on a runtime of its own: dropped, every
/// connection of it breaks, as a killed process's do.
pub(super) struct Process {
    runtime: Option<tokio::runtime::Runtime>,
    health: HealthReporter,
    at: Option<SocketAddr>,
    asked: Arc<AtomicUsize>,
}

/// What it answers `Describe` with, each answer held until `may`, if any, has a
/// permit: given back at once, so one lets every answer go, and none is lost on a
/// call given up that still waits.
struct Describes {
    descriptor: pb::ComponentDescriptor,
    may: Option<Arc<Semaphore>>,
    asked: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ComponentService for Describes {
    async fn describe(
        &self,
        _: Request<DescribeRequest>,
    ) -> Result<Response<pb::ComponentDescriptor>, Status> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        if let Some(may) = &self.may {
            drop(may.acquire().await);
        }
        Ok(Response::new(self.descriptor.clone()))
    }
}

impl Process {
    /// Describing itself as `descriptor`, on `socket`, or on a port of this
    /// machine when it is none.
    pub(super) fn describing(
        descriptor: pb::ComponentDescriptor,
        socket: Option<&Path>,
        may: Option<Arc<Semaphore>>,
    ) -> Process {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("a runtime");
        let asked = Arc::new(AtomicUsize::new(0));
        let describes = ComponentServiceServer::new(Describes {
            descriptor,
            may,
            asked: Arc::clone(&asked),
        });
        let (health, answers) = tonic_health::server::health_reporter();
        said(&runtime, &health, Some(true));
        let server = tonic::transport::Server::builder().add_service(describes);
        let server = server.add_service(answers);
        let _within = runtime.enter();
        let mut at = None;
        match socket {
            Some(socket) => {
                let _ = crate::disk::remove_file(socket);
                let listener = tokio::net::UnixListener::bind(socket).expect("binds");
                runtime.spawn(server.serve_with_incoming(UnixListenerStream::new(listener)));
            }
            None => {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binds");
                listener.set_nonblocking(true).expect("set");
                at = Some(listener.local_addr().expect("bound"));
                let listener = tokio::net::TcpListener::from_std(listener).expect("taken");
                runtime.spawn(server.serve_with_incoming(TcpListenerStream::new(listener)));
            }
        }
        drop(_within);
        Process {
            runtime: Some(runtime),
            health,
            at,
            asked,
        }
    }

    /// Its one thread held, as by a deadlock, until what is handed back is dropped: its
    /// connection stays open, new ones are taken by the system, and nothing is answered.
    pub(super) fn hung(&self) -> std::sync::mpsc::Sender<()> {
        let (goes_on, held) = std::sync::mpsc::channel::<()>();
        let (hangs, is_held) = std::sync::mpsc::channel();
        let runtime = self.runtime.as_ref().expect("runs");
        runtime.spawn(async move {
            let _ = hangs.send(());
            let _ = held.recv();
        });
        is_held.recv().expect("its thread is held");
        goes_on
    }

    /// What it answers when it is asked whether it is alive; `None`: that it does not
    /// know the question.
    pub(super) fn says(&self, alive: Option<bool>) {
        said(self.runtime.as_ref().expect("runs"), &self.health, alive);
    }

    pub(super) fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

/// `health` set on `runtime` to answer `alive` ([`Process::says`]), once this returns.
fn said(runtime: &tokio::runtime::Runtime, health: &HealthReporter, alive: Option<bool>) {
    let mut health = health.clone();
    let (sets, is_set) = std::sync::mpsc::channel();
    runtime.spawn(async move {
        let status = match alive {
            Some(true) => ServingStatus::Serving,
            Some(false) => ServingStatus::NotServing,
            None => ServingStatus::Unknown,
        };
        health.set_service_status(LIVENESS_SERVICE, status).await;
        if alive.is_none() {
            health.clear_service_status(LIVENESS_SERVICE).await;
        }
        let _ = sets.send(());
    });
    is_set.recv().expect("set");
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// `orders` at `version`, of `kind`.
pub(super) fn orders(version: &str, kind: Option<Kind>) -> pb::ComponentDescriptor {
    pb::ComponentDescriptor {
        name: "orders".to_string(),
        program_version: version.to_string(),
        kind,
    }
}

/// An aggregate's kind.
pub(super) fn owning(aggregate: &str) -> Option<Kind> {
    Some(Kind::Aggregate(pb::AggregateDescriptor {
        aggregate: aggregate.to_string(),
        ..Default::default()
    }))
}

/// A policy's kind.
pub(super) fn following(inputs: &[&str]) -> Option<Kind> {
    Some(Kind::Policy(pb::PolicyDescriptor {
        input_aggregates: inputs.iter().map(|input| input.to_string()).collect(),
        ..Default::default()
    }))
}

/// A reactor's kind.
fn acting(inputs: &[&str], idempotent: bool) -> Option<Kind> {
    Some(Kind::Reactor(pb::ReactorDescriptor {
        input_aggregates: inputs.iter().map(|input| input.to_string()).collect(),
        idempotent,
        ..Default::default()
    }))
}

/// An ingester's kind.
fn handing_in(sends: &str) -> Option<Kind> {
    Some(Kind::Ingester(pb::IngesterDescriptor {
        sends: vec![sends.to_string()],
    }))
}

/// A command given to the aggregate behind `host`.
pub(super) async fn commanded(host: &Host) -> Result<cpb::HandleResponse, CodedError> {
    let handler = host.handler("order").expect("the aggregate");
    let command = cpb::HandleCall {
        command: pb::CommandBook {
            cover: Some(pb::Cover {
                aggregate: "order".to_string(),
                ..Default::default()
            }),
            page: Some(pb::CommandPage {
                payload: Some(angzarr_proto::Any {
                    type_url: "/test.order.v1.Place".to_string(),
                    value: Default::default(),
                }),
                ..Default::default()
            }),
        },
        ..Default::default()
    };
    handler.handle(&command, Deadline::NONE).await
}

fn unregistered(conditions: &RuntimeConditions) -> bool {
    conditions.holds(RuntimeCondition::Unregistered)
}

/// The version that the aggregate `order` is registered at.
fn registered(registry: &Registry) -> String {
    let version = registry.catalog().program_version("order");
    version.expect("registered").to_string()
}

/// C-0561 and C-1197: the coordinator comes first, as a sidecar does. It is live
/// and not ready, saying why, until the process is there and described; then it
/// is, and a command reaches the process.
///
/// Why: a probe of liveness that asked for the process would restart the sidecar
/// for ever, and Kubernetes starts the process only after it.
// @spec C-0561, C-1197
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_comes_later_is_described_and_then_given_work() {
    let (socket, renamed) = files();
    let (attach, mut told) = orders_on(&socket);
    let conditions = attach.runtime_conditions();
    let attached = tokio::spawn(attach.start());
    assert_eq!(told.next().await, "tried", "nothing is there yet");

    assert!(unregistered(&conditions));
    let statuses = conditions.statuses();
    assert!(statuses.liveness && !statuses.readiness && !statuses.overall);
    let why = conditions.readiness().failures[0].cause.clone();
    let why = why.expect("the failure that set it");
    assert_eq!(why.code, "angzarr-embedded-host-describe-unreached");

    let process = Started::on(&socket, &renamed);
    let host = attached.await.expect("ran").expect("attached");
    assert!(!unregistered(&conditions), "described");
    let descriptor = host.handler("order").expect("the aggregate").descriptor();
    assert_eq!(descriptor.program_version, process.version());
    commanded(&host).await.expect("handled by the process");
}

/// Attached means that the process is not ours: a stop of the coordinator lets go
/// of it, and it runs on, for the next one that asks.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_lets_go_of_the_process_and_leaves_it_running() {
    let (socket, renamed) = files();
    let mut process = Started::on(&socket, &renamed);
    let host = orders_on(&socket).0.start().await.expect("attached");
    let exits = host.shutdown().await;
    assert_eq!(exits, [("orders".to_string(), ChildExit::LetGo)]);
    let gone = commanded(&host).await.expect_err("let go of");
    assert!(crate::is_retryable(&gone), "{gone:?}");

    let again = orders_on(&socket).0.start().await.expect("attached");
    commanded(&again).await.expect("handled");
    assert!(process.runs());
}

/// Two coordinators attached to one process each have it described, and the stop
/// of one takes nothing from the other: the old and the new copy of a release
/// overlap so.
#[tokio::test(flavor = "multi_thread")]
async fn two_coordinators_share_one_process() {
    let (socket, renamed) = files();
    let _process = Started::on(&socket, &renamed);
    let one = orders_on(&socket).0.start().await.expect("attached");
    let other = orders_on(&socket).0.start().await.expect("attached");
    commanded(&one).await.expect("handled");
    drop(one);
    commanded(&other).await.expect("handled");
}

/// C-0563: a process that goes away and comes back as a new build is registered at
/// the new version, and is given work again. While it is away the runtime is not
/// ready, and a command is answered "try again".
// @spec C-0563
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_comes_back_is_registered_at_its_new_version() {
    let (socket, renamed) = files();
    let first = Started::on(&socket, &renamed);
    let (attach, mut told) = orders_on(&socket);
    let host = attach.start().await.expect("attached");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("registered");
    let app = App::builder(Arc::new(MemoryStore::new()), registry, TokioTime::new());
    let app = app.host(host).spawn_on(crate::counted::current());
    let conditions = app.runtime_conditions();
    assert!(
        conditions.holds(RuntimeCondition::Starting),
        "not started yet"
    );
    let app = app.start().await.expect("started");
    assert!(conditions.statuses().overall, "started, and described");
    assert_eq!(registered(app.registry()), first.version());
    assert_eq!(told.next_but_tries().await, "published");

    drop(first);
    assert_eq!(told.next().await, "withdrawn");
    assert!(unregistered(&conditions));
    let away = commanded(app.host()).await.expect_err("away");
    assert!(crate::is_retryable(&away), "{away:?}");

    let second = Started::on(&socket, &renamed);
    assert_eq!(told.next_but_tries().await, "published");
    assert_eq!(registered(app.registry()), second.version());
    assert!(conditions.statuses().overall);
    commanded(app.host()).await.expect("handled");
}

/// The connection to a process closes, and the process lives on, as HTTP/2 has it after many
/// calls whose time ran out: it is connected to again, and goes on.
///
/// Why: a launched child was once out of work for good then; whoever runs this process sees
/// nothing wrong with it, and would restart nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_living_process_whose_connection_closed_is_connected_to_again() {
    let (socket, _) = files();
    let at = TestFile::new("angzarr-attach", "ctl.sock");
    let control = tokio::net::UnixListener::bind(&*at).expect("binds");
    let mut process = Started::with(&socket, &[(fake_child::CONTROL_ENV, &at)]);
    let (mut fake, _) = control.accept().await.expect("it runs");
    let (attach, mut told) = orders_on(&socket);
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next_but_tries().await, "published");
    for _ in 0..2 {
        let close = [fake_child::CLOSE];
        let closed = tokio::io::AsyncWriteExt::write_all(&mut fake, &close).await;
        closed.expect("told");
        assert_eq!(told.next().await, "withdrawn");
        assert_eq!(told.next_but_tries().await, "published");
        let answered = commanded(&host).await.expect("it goes on");
        assert_eq!(answered.program_version, process.version());
    }
    assert!(process.runs());
}

/// C-0563, the order of it: a process that is back, and has not said what it is, is
/// sent nothing.
///
/// Why: a tonic channel dials again by itself, so a call made in that moment would
/// reach a build that nobody has registered.
// @spec C-0563
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_is_back_gets_no_work_until_it_is_described() {
    let (socket, _) = files();
    let first = Process::describing(orders("1.4.2", owning("order")), Some(&socket), None);
    let (attach, mut told) = orders_on(&socket);
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next_but_tries().await, "published");
    let served = commanded(&host).await.expect_err("it serves Describe only");
    assert!(!crate::is_retryable(&served), "it was reached: {served:?}");

    drop(first);
    assert_eq!(told.next().await, "withdrawn");
    let may = Arc::new(Semaphore::new(0));
    let again = orders("1.5.0", owning("order"));
    let second = Process::describing(again, Some(&socket), Some(Arc::clone(&may)));
    let asked = tokio::time::timeout(SAFETY_NET, async {
        while second.asked() == 0 {
            tokio::task::yield_now().await;
        }
    });
    asked.await.expect("asked again");
    let held = commanded(&host).await.expect_err("not described");
    assert!(crate::is_retryable(&held), "{held:?}");

    may.add_permits(1);
    assert_eq!(told.next_but_tries().await, "published");
    let served = commanded(&host).await.expect_err("it serves Describe only");
    assert!(!crate::is_retryable(&served), "it was reached: {served:?}");
}

/// A process that comes back as another component is refused with an alert, and the
/// runtime stays not ready; once the right one is back, it is taken. So too where the
/// platform named none, and the first description did.
///
/// Why: two deployments that name one address by mistake would otherwise have one
/// component's commands decided by the other's rules.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_that_comes_back_as_another_component_is_refused() {
    let named = |place| Host::attach("orders", place, TokioTime::new());
    let unnamed = |place| Host::attach_any(place, TokioTime::new());
    for attach in [named as fn(Place) -> Attach, unnamed] {
        another_is_refused(attach).await;
    }
}

async fn another_is_refused(attach: fn(Place) -> Attach) {
    let (socket, renamed) = files();
    let first = Started::on(&socket, &renamed);
    let (attach, mut told) = observed(attach(Place::socket(&*socket)));
    let conditions = attach.runtime_conditions();
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next_but_tries().await, "published");
    assert_eq!(host.names().collect::<Vec<_>>(), ["orders"]);
    let aggregate = host.handler("order").expect("the aggregate");

    crate::disk::write(&renamed, "stock").expect("written");
    let other = Started::on(&socket, &renamed);
    drop(first);
    assert_eq!(told.next().await, "withdrawn");
    let refused = "refused ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT";
    assert_eq!(told.next_but_tries().await, refused);
    assert!(unregistered(&conditions));
    commanded(&host).await.expect_err("given no work");
    assert_ne!(aggregate.descriptor().program_version, other.version());

    drop(other);
    crate::disk::remove_file(&renamed).expect("removed");
    let right = Started::on(&socket, &renamed);
    assert_eq!(told.next_but_tries().await, "published");
    assert_eq!(aggregate.descriptor().program_version, right.version());
    commanded(&host).await.expect("handled");
}

/// What a process says of itself when it is back that cannot be taken: another
/// kind, and for a policy other routing, which its application registers as it is
/// built. Each is an alert under a reason of its own.
///
/// Why: other routing is an ordinary release, taken once the coordinator is started
/// anew. An operator told that he deployed a wrong component would look for the
/// fault where there is none.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_back_with_another_shape_is_refused() {
    let cases = [
        (owning("order"), "ANGZARR_REASON_DESCRIPTOR_NO_KIND"),
        (
            following(&["order", "stock"]),
            "angzarr-embedded-host-rerouted",
        ),
    ];
    for (changed, reason) in cases {
        let (socket, _) = files();
        let first = orders("1.4.2", following(&["order"]));
        let first = Process::describing(first, Some(&socket), None);
        let (attach, mut told) = orders_on(&socket);
        let host = attach.start().await.expect("attached");
        assert!(host.policy("orders").is_some());
        assert_eq!(told.next_but_tries().await, "published");
        drop(first);
        assert_eq!(told.next().await, "withdrawn");
        let _second = Process::describing(orders("1.5.0", changed), Some(&socket), None);
        assert_eq!(told.next_but_tries().await, format!("refused {reason}"));
    }
}

/// C-1127: whether its acts tolerate being done again is what a reactor is run by, as
/// its inputs are: its coordinator is started anew for either.
///
/// Why: a reactor that says no longer that it is idempotent, and was believed to be,
/// would act twice at every failure; one that says so newly would be asked for a
/// verdict it has none of.
// @spec C-1127
#[tokio::test(flavor = "multi_thread")]
async fn a_reactor_back_with_another_declaration_is_refused() {
    for (first, changed) in [
        (acting(&["order"], false), acting(&["order"], true)),
        (acting(&["order"], true), acting(&["order"], false)),
        (
            acting(&["order"], false),
            acting(&["order", "stock"], false),
        ),
    ] {
        let (socket, _) = files();
        let process = Process::describing(orders("1.4.2", first), Some(&socket), None);
        let (attach, mut told) = orders_on(&socket);
        let host = attach.start().await.expect("attached");
        assert!(host.reactor("orders").is_some());
        assert_eq!(told.next_but_tries().await, "published");
        drop(process);
        assert_eq!(told.next().await, "withdrawn");
        let _second = Process::describing(orders("1.5.0", changed), Some(&socket), None);
        let refused = "refused angzarr-embedded-host-rerouted";
        assert_eq!(told.next_but_tries().await, refused);
    }
}

/// Why: an ingester's coordinator knows what it may send by its program's word alone, and
/// calls nothing of it: an application over it must start without asking for a limit of its
/// calls. A release that sends something else is taken by a new start, as any other's is.
#[tokio::test(flavor = "multi_thread")]
async fn an_ingester_is_registered_by_its_word_and_never_called() {
    let (socket, _) = files();
    let first = orders("1.4.2", handing_in("test.v1.Paid"));
    let process = Process::describing(first.clone(), Some(&socket), None);
    let (attach, mut told) = orders_on(&socket);
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next_but_tries().await, "published");
    let mut registry = Registry::new();
    host.register(&mut registry).expect("registered");
    assert_eq!(registry.descriptors(), [first]);
    let app = App::builder(Arc::new(MemoryStore::new()), registry, TokioTime::new());
    let app = app.host(host).spawn_on(crate::counted::current());
    let app = Arc::new(app.start().await.expect("the app starts"));
    app.ingester("orders").expect("an ingester");

    drop(process);
    assert_eq!(told.next().await, "withdrawn");
    let changed = orders("1.5.0", handing_in("test.v1.Refunded"));
    let _second = Process::describing(changed, Some(&socket), None);
    let refused = "refused angzarr-embedded-host-rerouted";
    assert_eq!(told.next_but_tries().await, refused);
}

/// C-0564 and C-0687: a descriptor that the coordinator's validation refuses is
/// not registered, and an alert at once, not after some tries: the process
/// answered, and will say the same until it is replaced. An upcaster cannot
/// be attached to.
// @spec C-0564, C-0687
#[tokio::test(flavor = "multi_thread")]
async fn a_descriptor_that_cannot_be_registered_is_an_alert_at_once() {
    let upcaster = Some(Kind::Upcaster(pb::UpcasterDescriptor::default()));
    let cases = [
        (orders("", owning("order")), "MISSING_PROGRAM_VERSION"),
        (orders("1.0.0", None), "DESCRIPTOR_NO_KIND"),
        (orders("1.0.0", upcaster), "DESCRIPTOR_NO_KIND"),
        (orders("1.0.0", owning("")), "DESCRIPTOR_NO_AGGREGATE"),
        (orders("1.0.0", following(&[])), "NO_INPUT_AGGREGATE"),
        (orders("1.0.0", acting(&[], false)), "NO_INPUT_AGGREGATE"),
    ];
    for (descriptor, reason) in cases {
        let (socket, _) = files();
        let _process = Process::describing(descriptor, Some(&socket), None);
        let (attach, mut told) = orders_on(&socket);
        let conditions = attach.runtime_conditions();
        let logged = Logged::new();
        let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
        let attached = tokio::spawn(attach.start());
        let reason = format!("ANGZARR_REASON_{reason}");
        assert_eq!(told.next().await, format!("refused {reason}"));
        let lines = logged.of(angzarr_embedded::log::CHILD);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert_eq!(lines[0].level.as_str(), "ERROR");
        assert_eq!(lines[0].field("component"), Some("orders"));
        assert_eq!(lines[0].field("process"), Some(&*socket.to_string_lossy()));
        assert_eq!(lines[0].field("reason"), Some(&*reason));
        assert!(unregistered(&conditions));
        assert!(!attached.is_finished(), "still waiting for a good one");
        attached.abort();
    }
}

/// C-0566: a process that is not there is tried with growing pauses, each failure
/// said, and alerts only once those have stopped growing.
///
/// Why: a process that merely restarts must page nobody, and one that stays away
/// must. An alert is a line at error, naming the process and the component. Nor is
/// a warning due before the process has ever been there: a sidecar starts first, so
/// every start of every pod would warn, and nobody would read the ones that matter.
// @spec C-0566
#[tokio::test(flavor = "multi_thread")]
async fn tries_alert_once_the_quick_ones_are_spent() {
    let (socket, _) = files();
    let clock = ManualClock::new();
    let place = Place::socket(&*socket);
    let attach = Host::attach("orders", place, Arc::clone(&clock)).retry_on(Backoff {
        initial: SignedDuration::from_secs(1),
        multiplier: 2.0,
        max: SignedDuration::from_secs(4),
        jitter: 0.0,
    });
    let (attach, mut told) = observed(attach);
    let logged = Logged::new();
    let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
    let attached = tokio::spawn(attach.start());
    let mut said = vec![told.next().await];
    for pause in [1, 2, 4, 4] {
        clock.advance(Duration::from_secs(pause));
        said.push(told.next().await);
    }
    assert_eq!(said, ["tried", "tried", "tried", "alert", "alert"]);
    let lines = logged.of(angzarr_embedded::log::CHILD);
    let levels: Vec<_> = lines.iter().map(|line| line.level.as_str()).collect();
    assert_eq!(levels, ["INFO", "INFO", "INFO", "ERROR", "ERROR"]);
    assert_eq!(lines[4].field("component"), Some("orders"));
    assert_eq!(lines[4].field("process"), Some(&*socket.to_string_lossy()));
    assert_eq!(lines[4].field("failed_in_a_row"), Some("5"));
    attached.abort();
}

/// Why: a process that was there and is gone is no normal start.
#[tokio::test(flavor = "multi_thread")]
async fn a_try_at_a_process_that_went_away_warns() {
    let (socket, _) = files();
    let process = Process::describing(orders("1.4.2", owning("order")), Some(&socket), None);
    let (attach, mut told) = orders_on(&socket);
    let logged = Logged::new();
    let attach = attach.spawn_on(Arc::new(Logging(logged.clone())));
    let _host = attach.start().await.expect("attached");
    assert_eq!(told.next_but_tries().await, "published");
    drop(process);
    assert_eq!(told.next().await, "withdrawn");
    assert_eq!(told.next().await, "tried");
    let lines = logged.of(angzarr_embedded::log::CHILD);
    assert_eq!(lines[0].level.as_str(), "WARN");
}

/// A process over TCP that is slow to say what it is is waited for within the limit
/// of a call; past it the call is given up and made anew, and an answer in time is
/// taken.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_description_is_waited_for_and_then_asked_again() {
    let may = Arc::new(Semaphore::new(0));
    let slow = orders("1.4.2", owning("order"));
    let process = Process::describing(slow, None, Some(Arc::clone(&may)));
    let at = format!("http://{}", process.at.expect("on a port"));
    let clock = ManualClock::new();
    let place = Place::address(Endpoint::from_shared(at).expect("an address"));
    let attach = Host::attach("orders", place, Arc::clone(&clock));
    let (attach, mut told) = observed(attach.call_within(Duration::from_secs(5)));
    let attached = tokio::spawn(attach.start());
    let asked = |times| {
        let process = &process;
        let asked = async move {
            while process.asked() < times {
                tokio::task::yield_now().await;
            }
        };
        async move {
            tokio::time::timeout(SAFETY_NET, asked)
                .await
                .expect("asked")
        }
    };
    asked(1).await;
    clock.advance(Duration::from_secs(5));
    assert_eq!(told.next().await, "tried", "given up at the limit");
    clock.advance(Duration::from_millis(100));
    asked(2).await;
    may.add_permits(1);
    let attached = tokio::time::timeout(SAFETY_NET, attached).await;
    let host = attached.expect("in time").expect("ran").expect("attached");
    assert_eq!(told.next().await, "published");
    assert!(host.handler("order").is_some());
}

/// What stands between a coordinator and `to`, and can go silent: from then on it
/// carries nothing either way and says nothing, as a network does whose other
/// machine has vanished.
async fn silenced(to: SocketAddr) -> (SocketAddr, Arc<Semaphore>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("bound");
    let at = listener.local_addr().expect("an address");
    let silence = Arc::new(Semaphore::new(0));
    let falls = Arc::clone(&silence);
    tokio::spawn(async move {
        let (mut near, _) = listener.accept().await.expect("accepted");
        let mut far = tokio::net::TcpStream::connect(to).await.expect("reached");
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut near, &mut far) => {}
            _ = falls.acquire() => std::future::pending().await,
        }
    });
    (at, silence)
}

/// A machine that vanishes while it is called is noticed after about a minute, with
/// nothing set: its component is withdrawn, and dialled anew.
///
/// Why: nothing closes such a connection. Every call on it would run out its time,
/// and the component stay ready, for ever.
#[tokio::test]
async fn a_machine_that_vanished_is_noticed_by_itself() {
    let process = Process::describing(orders("1.4.2", owning("order")), None, None);
    let (at, silence) = silenced(process.at.expect("on a port")).await;
    let endpoint = Endpoint::from_shared(format!("http://{at}")).expect("an address");
    let attach = Host::attach("orders", Place::address(endpoint), ManualClock::new());
    let (attach, mut told) = observed(attach);
    let host = attach.start().await.expect("attached");
    assert_eq!(told.next().await, "published");
    silence.add_permits(1);
    tokio::task::yield_now().await;

    // tokio's clock goes on by itself while nothing is to be done: to the ping,
    // then to the end of its time.
    tokio::time::pause();
    let began = tokio::time::Instant::now();
    let call = tokio::spawn(async move { commanded(&host).await });
    let withdrawn = tokio::time::timeout(Duration::from_secs(600), told.0.recv()).await;
    let withdrawn = withdrawn.expect("noticed").expect("still observed");
    assert_eq!(withdrawn, "withdrawn");
    let after = began.elapsed().as_secs();
    assert!((45..=61).contains(&after), "after {after} s");
    let failed = call.await.expect("ran").expect_err("cut off");
    assert!(crate::is_retryable(&failed), "{failed:?}");
}

/// An address that answers no dial is given up at the limit of a call, and dialled
/// again.
///
/// Why: a firewall that drops what it does not let through answers nothing. The
/// system itself waits two minutes and more for it, and nobody would be told
/// meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_dial_that_nobody_answers_is_given_up() {
    let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
    socket
        .bind("127.0.0.1:0".parse().expect("an address"))
        .expect("bound");
    let listener = socket.listen(1).expect("listening");
    let at = listener.local_addr().expect("an address");
    // Once its queue is full, the system leaves every further dial unanswered.
    let mut waiting = Vec::new();
    while let Ok(queued) = std::net::TcpStream::connect_timeout(&at, Duration::from_millis(200)) {
        waiting.push(queued);
    }
    let endpoint = Endpoint::from_shared(format!("http://{at}")).expect("an address");
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::address(endpoint), Arc::clone(&clock));
    let (attach, mut told) = observed(attach.call_within(Duration::from_secs(5)));
    let attached = tokio::spawn(attach.start());
    clock.advance(Duration::from_secs(5));
    assert_eq!(told.next().await, "tried");
    attached.abort();
}

/// A process that is refused is asked once: its connection is held, and only its end
/// has the place asked again.
///
/// Why: it will say the same until it is replaced. Asked again and again, it would
/// raise an alert each time for one deployment gone wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_process_is_asked_again_only_once_it_is_gone() {
    let (socket, _) = files();
    let refused = Process::describing(orders("", owning("order")), Some(&socket), None);
    let clock = ManualClock::new();
    let attach = Host::attach("orders", Place::socket(&*socket), Arc::clone(&clock));
    let (attach, mut told) = observed(attach);
    let attached = tokio::spawn(attach.start());
    let reason = "refused ANGZARR_REASON_MISSING_PROGRAM_VERSION";
    assert_eq!(told.next().await, reason);
    // A pause before another try would be a sleep on the clock.
    let paused = async {
        while clock.wakes().is_empty() {
            tokio::task::yield_now().await;
        }
    };
    let paused = tokio::time::timeout(Duration::from_millis(100), paused).await;
    assert!(paused.is_err(), "it is not asked again");
    assert_eq!(refused.asked(), 1);

    drop(refused);
    clock.advance(RETRY.max.unsigned_abs());
    assert_eq!(told.next().await, "tried", "gone, it is asked for again");
    attached.abort();
}

/// What a platform that sets nothing gets: a call has 30 seconds, as in the design,
/// and eleven tries, in about half a minute, come before the first alert.
///
/// Why: with a shorter limit a slow decision is cut and made again for ever; with
/// longer pauses a process that is back waits for them.
#[test]
fn a_platform_that_sets_nothing_has_the_designs_limits() {
    let attach = Host::attach("orders", Place::socket("/none"), ManualClock::new());
    assert_eq!(attach.call_within, Duration::from_secs(30));
    assert_eq!(attach.retry.initial, SignedDuration::from_millis(100));
    assert_eq!(attach.retry.max, SignedDuration::from_secs(10));
    let pauses = (0..).map(|pause| attach.retry.base(pause));
    let quick: Vec<_> = pauses.take_while(|base| *base < attach.retry.max).collect();
    assert_eq!(quick.len() + 1, 11, "tries before the first alert");
    let spent: Duration = quick.iter().map(|pause| pause.unsigned_abs()).sum();
    assert!((15..=35).contains(&spent.as_secs()), "{spent:?}");
}

/// Every task is the host's: with a spawner of its own given, none runs on the
/// runtime that the start is awaited on.
#[test]
fn an_attachment_runs_on_the_hosts_spawner() {
    let (socket, _) = files();
    let _process = Process::describing(orders("1.0.0", owning("order")), Some(&socket), None);
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("the host's runtime");
    let spawner = crate::counted::Counting::on(host.handle().clone());
    let time = {
        let _within = host.enter();
        TokioTime::new()
    };
    let place = Place::socket(&*socket);
    let attach = Host::attach("orders", place, time).spawn_on(spawner.clone());
    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("the caller's runtime");
    let _attached = caller.block_on(async {
        let attached = attach.start().await.expect("attached");
        let alive = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        assert_eq!(alive, 0, "no task on the caller's runtime");
        attached
    });
    assert!(
        spawner.spawned() >= 3,
        "the keeper's, and the connection's two"
    );
}

/// A socket's path and the path of the file that renames the fake there.
pub(super) fn files() -> (TestFile, TestFile) {
    let socket = TestFile::new("angzarr-attach", "c.sock");
    (socket, TestFile::new("angzarr-attach", "renamed"))
}
