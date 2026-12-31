//! One component served as a program's `main` serves it, and attached to as its
//! coordinator does. Nothing is slept for. The programs of the example, each a
//! process, are angzarr-component-serve-app's.

use std::ffi::OsString;
use std::future::pending;
use std::num::{NonZeroU32, NonZeroU64};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use angzarr_component_serve::{Component, ServeError};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::policy::PolicyDispatch;
use angzarr_embedded::angzarr_router::{Deadline, cpb};
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::v1::{
    AggregateDescriptor, ComponentDescriptor, EventDescriptor, PolicyDescriptor,
    ProjectorDescriptor, ReactorDescriptor, RefusedCommand,
};
use angzarr_embedded::{Any, BoxFuture, Misconfigured, Registry, Upcaster};
use angzarr_embedded_host::{Host, Place, Supervision, SupervisorEvent, TokioTime, Verdict};
use coded_diagnostic::Diagnostic;
use test_dir::TestDir;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;

/// Longer than anything here takes: how a broken build fails, never how a test
/// passes.
const SAFETY_NET: Duration = Duration::from_secs(30);

/// Business logic whose every answer waits for a permit, and says that it was
/// asked.
struct Held {
    asked: Arc<Semaphore>,
    may: Arc<Semaphore>,
}

impl Held {
    /// Answering, `at_once` calls at a time.
    fn letting(at_once: usize) -> Held {
        Held {
            asked: Arc::new(Semaphore::new(0)),
            may: Arc::new(Semaphore::new(at_once)),
        }
    }
}

impl cpb::CommandHandlerService for Held {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async {
            self.asked.add_permits(1);
            drop(self.may.acquire().await);
            Ok(cpb::HandleResponse::default())
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async { Ok(cpb::RecordResponse::default()) })
    }
}

impl cpb::ProjectorService for Held {
    fn project<'a>(
        &'a self,
        _: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async { Ok(cpb::ProjectResponse::default()) })
    }
}

/// A reactor that has always acted before.
struct Acted;

impl cpb::ReactorService for Acted {
    fn verdict<'a>(
        &'a self,
        _: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(async {
            Ok(cpb::VerdictResponse {
                verdict: cpb::ReactorVerdict::Skip.into(),
                ..Default::default()
            })
        })
    }

    fn react<'a>(
        &'a self,
        _: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async { Ok(cpb::ReactorResponse::default()) })
    }
}

/// A descriptor with every field that a generated one sets.
fn described(name: &str, kind: Kind) -> ComponentDescriptor {
    ComponentDescriptor {
        name: name.to_string(),
        program_version: "1.4.2".to_string(),
        kind: Some(kind),
    }
}

/// The aggregate `name`'s.
fn aggregate(name: &str) -> ComponentDescriptor {
    let kind = AggregateDescriptor {
        aggregate: name.to_string(),
        ..Default::default()
    };
    described(name, Kind::Aggregate(kind))
}

/// The aggregate `name` registered, answering as soon as it is asked.
fn answering(registry: &mut Registry, name: &str) -> Result<(), Misconfigured> {
    let held = Held::letting(1);
    registry.command_handler(name, held, aggregate(name))?;
    Ok(())
}

/// What `component` does on `socket`, and how to stop it.
fn serving(
    component: Component,
    socket: &Path,
) -> (JoinHandle<Result<(), ServeError>>, oneshot::Sender<()>) {
    let (stop, stopped) = oneshot::channel();
    let at = Some(socket.as_os_str().to_owned());
    let stopped = async move {
        let _ = stopped.await;
    };
    (tokio::spawn(component.serve(at, stopped)), stop)
}

/// The component `name` on `socket`, attached to.
async fn attached(name: &str, socket: &Path) -> Host {
    let attach = Host::attach(name, Place::socket(socket), TokioTime::new());
    let attached = tokio::time::timeout(SAFETY_NET, attach.start()).await;
    attached.expect("in time").expect("attached")
}

/// Each kind of component is asked what it is and answers with the descriptor it
/// was registered with, unchanged, and its own service is served.
///
/// Why: a coordinator registers what it is told; a field lost on the way is a rule
/// that nobody keeps.
// @spec C-0565
#[tokio::test(flavor = "multi_thread")]
async fn each_kind_is_described_unchanged() {
    let dir = TestDir::new("component-serve-kinds");
    let order = aggregate("order");
    let policy = described(
        "policy-order-stock",
        Kind::Policy(PolicyDescriptor {
            input_aggregates: vec!["order".to_string()],
            sends: vec!["shop.v1.ReserveStock".to_string()],
            ..Default::default()
        }),
    );
    let projector = described(
        "projector-stock-view",
        Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["stock".to_string()],
        }),
    );
    let socket = |name: &str| dir.path().join(name).join("c.sock");
    let components = [
        Component::registered(|registry: &mut Registry| answering(registry, "order")),
        Component::registered(|registry: &mut Registry| {
            let dispatch = PolicyDispatch::new("policy-order-stock");
            registry.described_policy(policy.clone(), dispatch)?;
            Ok(())
        }),
        Component::registered(|registry: &mut Registry| {
            let held = Held::letting(1);
            registry.described_projector(projector.clone(), held)?;
            Ok(())
        }),
    ];
    let names = ["order", "policy-order-stock", "projector-stock-view"];
    let mut stops = Vec::new();
    for (component, name) in components.into_iter().zip(names) {
        let component = component.expect("one component");
        stops.push(serving(component, &socket(name)));
    }

    let host = attached("order", &socket("order")).await;
    let handler = host.handler("order").expect("an aggregate");
    assert_eq!(handler.descriptor(), order);
    let host = attached("policy-order-stock", &socket("policy-order-stock")).await;
    let handler = host.policy("policy-order-stock").expect("a policy");
    assert_eq!(handler.descriptor(), policy);
    let host = attached("projector-stock-view", &socket("projector-stock-view")).await;
    let handler = host.projector("projector-stock-view").expect("a projector");
    assert_eq!(handler.descriptor(), projector);
    let asked = cpb::EventCall::default();
    cpb::ProjectorService::project(&handler, &asked, Deadline::NONE)
        .await
        .expect("projected");
}

/// An upcaster served beside its component is taken by the component's coordinator, with
/// rules and with none yet.
///
/// Why: its author names the component and writes rules; were anything else asked of him,
/// or did its description lack something, every old event would wait.
#[tokio::test(flavor = "multi_thread")]
async fn an_upcaster_is_described_as_its_coordinator_takes_it() {
    let none = || Upcaster::new("order-upcaster", "order");
    let casts = |upcaster: Upcaster, from: &str| {
        upcaster.on_event(from, "shop.v1.OrderPlaced", |event| Ok(event.clone()))
    };
    let two = casts(casts(none(), "shop.v0.OrderPlaced"), "shop.v0.Ordered");
    for upcaster in [none(), two] {
        let dir = TestDir::new("component-serve-upcaster");
        let [own, beside] = ["own", "beside"].map(|name| dir.path().join(name).join("c.sock"));
        let mut order = aggregate("order");
        if let Some(Kind::Aggregate(kind)) = &mut order.kind {
            kind.events = vec![EventDescriptor {
                type_name: "shop.v1.OrderPlaced".to_string(),
                ..Default::default()
            }];
        }
        let component = Component::registered(|registry: &mut Registry| {
            registry.command_handler("order", Held::letting(1), order)?;
            Ok(())
        });
        let _own = serving(component.expect("one component"), &own);
        let _beside = serving(Component::upcaster(upcaster), &beside);
        let attach = Host::attach("order", Place::socket(&*own), TokioTime::new());
        let attached = attach.upcaster(Place::socket(&*beside)).start().await;
        let host = attached.expect("attached");
        let mut registry = Registry::new();
        host.register(&mut registry).expect("registered");
        let taken = tokio::time::timeout(SAFETY_NET, async {
            while !registry.check().expect("sound").unchecked.is_empty() {
                tokio::task::yield_now().await;
            }
        });
        taken.await.expect("described");
    }
}

/// A reactor is described with whether it is idempotent, and asked for its own verdict.
///
/// Why: that word decides whether its coordinator asks for a verdict before each act;
/// and a verdict that is not the author's own would have the act done twice, or never.
// @spec C-0565
#[tokio::test(flavor = "multi_thread")]
async fn a_reactor_says_whether_it_is_idempotent_and_gives_its_own_verdict() {
    let dir = TestDir::new("component-serve-reactor");
    const NAME: &str = "reactor-order-receipts";
    for idempotent in [false, true] {
        let reactor = described(
            NAME,
            Kind::Reactor(ReactorDescriptor {
                input_aggregates: vec!["order".to_string()],
                idempotent,
                ..Default::default()
            }),
        );
        let component = Component::registered(|registry: &mut Registry| {
            match idempotent {
                true => registry.idempotent_reactor(reactor.clone(), Acted)?,
                false => registry.reactor(reactor.clone(), Acted)?,
            };
            Ok(())
        });
        let socket = dir.path().join(idempotent.to_string()).join("c.sock");
        let (_served, _stop) = serving(component.expect("one component"), &socket);
        let host = attached(NAME, &socket).await;
        let handler = host.reactor(NAME).expect("a reactor");
        assert_eq!(handler.descriptor(), reactor);
        let asked = cpb::VerdictRequest::default();
        let verdict = cpb::ReactorService::verdict(&handler, &asked, Deadline::NONE).await;
        let verdict = verdict.expect("answered").verdict();
        assert_eq!(verdict, cpb::ReactorVerdict::Skip);
        let asked = cpb::ReactorTrigger::default();
        let acted = cpb::ReactorService::react(&handler, &asked, Deadline::NONE).await;
        acted.expect("acted");
    }
}

/// A call of `handle` under way in `Held`, and what holds it.
struct UnderWay {
    may: Arc<Semaphore>,
    served: JoinHandle<Result<(), ServeError>>,
    stop: oneshot::Sender<()>,
    called: JoinHandle<Result<cpb::HandleResponse, CodedError>>,
}

/// One call that the component on `socket` has begun, `set` its settings.
async fn under_way(socket: &Path, set: impl FnOnce(Component) -> Component) -> UnderWay {
    let held = Held::letting(0);
    let (asked, may) = (Arc::clone(&held.asked), Arc::clone(&held.may));
    let component = Component::registered(|registry: &mut Registry| {
        registry.command_handler("order", held, aggregate("order"))?;
        Ok(())
    });
    let (served, stop) = serving(set(component.expect("one component")), socket);
    let host = attached("order", socket).await;
    let called = tokio::spawn(async move {
        let handler = host.handler("order").expect("an aggregate");
        let call = cpb::HandleCall::default();
        cpb::CommandHandlerService::handle(&handler, &call, Deadline::NONE).await
    });
    let begun = tokio::time::timeout(SAFETY_NET, asked.acquire()).await;
    drop(begun.expect("in time").expect("asked"));
    UnderWay {
        may,
        served,
        stop,
        called,
    }
}

/// `task`'s answer, within the safety net.
async fn answer<T>(task: JoinHandle<T>) -> T {
    let ended = tokio::time::timeout(SAFETY_NET, task).await;
    ended.expect("in time").expect("ran")
}

/// Told to stop, the program takes no new call and lets the one under way end.
///
/// Why: every release stops every program; work cut in the middle is work done
/// twice.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_under_way_ends_before_the_program() {
    let dir = TestDir::new("component-serve-stop");
    let socket = dir.path().join("private").join("c.sock");
    let call = under_way(&socket, |component| component).await;
    call.stop.send(()).expect("served");
    let refused = tokio::time::timeout(SAFETY_NET, async {
        while UnixStream::connect(&socket).is_ok() {
            tokio::task::yield_now().await;
        }
    });
    refused.await.expect("no new connection");
    assert!(!call.served.is_finished(), "waiting for the call");
    call.may.add_permits(1);
    answer(call.called).await.expect("the call's own answer");
    assert_eq!(answer(call.served).await, Ok(()));
}

/// A call that outlasts the time it is given to end is cut off.
///
/// Why: a call that never ends must not keep the program until it is killed.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_never_ends_does_not_hold_the_program() {
    let dir = TestDir::new("component-serve-cut");
    let socket = dir.path().join("private").join("c.sock");
    let brief = |component: Component| component.stop_within(Duration::ZERO);
    let call = under_way(&socket, brief).await;
    call.stop.send(()).expect("served");
    assert_eq!(answer(call.served).await, Ok(()));
    assert!(answer(call.called).await.is_err(), "cut off");
}

/// A coordinator's connection lives as long as the coordinator keeps it: a day
/// later it is the same one.
///
/// Why: the server's own default ends each after an hour, which would take every
/// coordinator out of service each hour, and cut the calls under way.
#[tokio::test]
async fn a_connection_is_not_ended_for_its_age() {
    let dir = TestDir::new("component-serve-age");
    let socket = dir.path().join("private").join("c.sock");
    let component = Component::registered(|registry: &mut Registry| answering(registry, "order"));
    let (_served, _stop) = serving(component.expect("one component"), &socket);
    let (tell, mut told) = mpsc::unbounded_channel();
    let attach = Host::attach("order", Place::socket(&*socket), TokioTime::new());
    let attach = attach.observed_by(Arc::new(move |_: &str, event: &SupervisorEvent<'_>| {
        if let SupervisorEvent::Applied(up) = event {
            let _ = tell.send(*up);
        }
        Box::pin(std::future::ready(()))
    }));
    let host = attach.start().await.expect("attached");
    assert_eq!(told.recv().await, Some(true));

    let handler = host.handler("order").expect("an aggregate");
    // Twice: an age that is reached first begins its grace.
    for _ in 0..2 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(24 * 60 * 60)).await;
        tokio::time::resume();
        for _ in 0..100 {
            let call = cpb::HandleCall::default();
            let answered = cpb::CommandHandlerService::handle(&handler, &call, Deadline::NONE);
            answered.await.expect("answered");
        }
    }
    assert!(told.try_recv().is_err(), "never withdrawn");
}

/// The names of what `register` registers, where it is not one component that can
/// be served alone.
fn not_one(register: impl FnOnce(&mut Registry) -> Result<(), Misconfigured>) -> String {
    match Component::registered(register).err() {
        Some(ServeError::NotOneComponent { registered }) => registered,
        other => panic!("{other:?}"),
    }
}

/// A program that registers nothing, two components, or an aggregate
/// whose old events something upcasts does not start.
///
/// Why: its coordinator would be told of one component and never of the rest, or
/// be handed old events that nobody reads.
#[test]
fn only_one_component_that_can_be_attached_to_is_served() {
    assert_eq!(not_one(|_| Ok(())), "");
    let two = |registry: &mut Registry| {
        answering(registry, "order")?;
        answering(registry, "stock")
    };
    assert_eq!(not_one(two), "order, stock");
    let upcast = |registry: &mut Registry| {
        answering(registry, "order")?;
        registry.upcast_with("order", Upcaster::new("order-upcaster", "order"))?;
        Ok(())
    };
    assert_eq!(not_one(upcast), "order");
}

/// What the registry refuses is answered with its own code and args.
///
/// Why: the author reads the same words as in a program that runs everything.
#[test]
fn a_refused_registration_says_why() {
    let nameless = |registry: &mut Registry| {
        let mut unversioned = aggregate("order");
        unversioned.program_version.clear();
        let held = Held::letting(1);
        registry.command_handler("order", held, unversioned)?;
        Ok(())
    };
    let refused = Component::registered(nameless).err().expect("refused");
    let cause = Misconfigured::MissingProgramVersion {
        component: "order".to_string(),
    };
    assert_eq!(refused.code(), cause.code());
    assert_eq!(refused.to_string(), cause.to_string());
    let said = format!("{refused:?}");
    assert!(said.contains("program version"), "in words: {said}");
}

/// A program told nothing, a path that depends on where it runs, or an address
/// with no port says so and ends.
///
/// Why: served somewhere else than its coordinator looks, it would be waited for
/// without end.
#[tokio::test]
async fn a_place_that_is_none_is_refused() {
    for place in [
        None,
        Some("run/c.sock"),
        Some("127.0.0.1"),
        Some("orders:50051"),
    ] {
        let component =
            Component::registered(|registry: &mut Registry| answering(registry, "order"));
        let component = component.expect("one component");
        let served = component.serve(place.map(OsString::from), pending()).await;
        let place = place.unwrap_or_default().to_string();
        assert_eq!(served, Err(ServeError::NoPlace { place }));
    }
}

/// A place that another server holds is refused with the server's error.
///
/// Why: two programs of one place would each get a part of the work.
#[tokio::test]
async fn a_place_that_is_taken_is_refused() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bound");
    let place = taken.local_addr().expect("an address").to_string();
    let component = Component::registered(|registry: &mut Registry| answering(registry, "order"));
    let component = component.expect("one component");
    let served = component.serve(Some(place.into()), pending()).await;
    let error = served.expect_err("refused");
    assert!(matches!(error, ServeError::Listen(_)), "{error:?}");
    assert_eq!(error.code(), "angzarr-coordinator-grpc-listen-io");
    let said = format!("{error:?}");
    assert!(!said.contains("listen-io"), "in words: {said}");
}

/// Business logic that holds its thread until it is told to go on, as a long computation
/// or a slow file does.
struct Blocks {
    asked: Arc<Semaphore>,
    may: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}

impl Blocks {
    /// The logic, how it says that it was asked, and how it is told to go on.
    fn new() -> (Blocks, Arc<Semaphore>, std::sync::mpsc::Sender<()>) {
        let (go_on, may) = std::sync::mpsc::channel();
        let asked = Arc::new(Semaphore::new(0));
        let blocks = Blocks {
            asked: Arc::clone(&asked),
            may: std::sync::Mutex::new(may),
        };
        (blocks, asked, go_on)
    }

    fn answers<T: Default>(&self) -> T {
        self.asked.add_permits(1);
        let _ = self.may.lock().expect("one call").recv();
        T::default()
    }
}

impl cpb::CommandHandlerService for Blocks {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }
}

impl cpb::PolicyService for Blocks {
    fn react<'a>(
        &'a self,
        _: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a RefusedCommand,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }
}

impl cpb::ProjectorService for Blocks {
    fn project<'a>(
        &'a self,
        _: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }
}

impl cpb::ReactorService for Blocks {
    fn verdict<'a>(
        &'a self,
        _: &'a cpb::VerdictRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }

    fn react<'a>(
        &'a self,
        _: &'a cpb::ReactorTrigger,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }

    fn handle_refusal<'a>(
        &'a self,
        _: &'a cpb::ReactorRefusal,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async { Ok(self.answers()) })
    }
}

/// The logic of a component of one kind, registered as `NAME`.
type Registers = fn(&mut Registry, Blocks) -> Result<(), Misconfigured>;

/// One call of it, by its coordinator.
type Asks = for<'a> fn(&'a Host) -> BoxFuture<'a, Result<(), CodedError>>;

const NAME: &str = "long";

/// The upcaster beside it, as its coordinator names it.
const UPCASTER: &str = "long-upcaster";

fn commands(registry: &mut Registry, blocks: Blocks) -> Result<(), Misconfigured> {
    registry.command_handler(NAME, blocks, aggregate(NAME))?;
    Ok(())
}

fn policy(registry: &mut Registry, blocks: Blocks) -> Result<(), Misconfigured> {
    let kind = Kind::Policy(PolicyDescriptor {
        input_aggregates: vec!["order".to_string()],
        sends: vec!["shop.v1.ReserveStock".to_string()],
        ..Default::default()
    });
    registry.described_policy(described(NAME, kind), blocks)?;
    Ok(())
}

fn projector(registry: &mut Registry, blocks: Blocks) -> Result<(), Misconfigured> {
    let kind = Kind::Projector(ProjectorDescriptor {
        input_aggregates: vec!["stock".to_string()],
    });
    registry.described_projector(described(NAME, kind), blocks)?;
    Ok(())
}

fn reactor(registry: &mut Registry, blocks: Blocks) -> Result<(), Misconfigured> {
    let kind = Kind::Reactor(ReactorDescriptor {
        input_aggregates: vec!["order".to_string()],
        ..Default::default()
    });
    registry.reactor(described(NAME, kind), blocks)?;
    Ok(())
}

/// Every call that a component of its kind has, but an upcaster's.
const CALLS: [(&str, Registers, Asks); 8] = [
    ("aggregate: handle", commands, |host| {
        Box::pin(async {
            let logic = host.handler(NAME).expect("an aggregate");
            let call = cpb::HandleCall::default();
            let asked = cpb::CommandHandlerService::handle(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("aggregate: record", commands, |host| {
        Box::pin(async {
            let logic = host.handler(NAME).expect("an aggregate");
            let call = cpb::RecordCall::default();
            let asked = cpb::CommandHandlerService::record(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("policy: react", policy, |host| {
        Box::pin(async {
            let logic = host.policy(NAME).expect("a policy");
            let call = cpb::EventCall::default();
            let asked = cpb::PolicyService::react(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("policy: refusal", policy, |host| {
        Box::pin(async {
            let logic = host.policy(NAME).expect("a policy");
            let call = RefusedCommand::default();
            let asked = cpb::PolicyService::handle_refusal(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("projector: project", projector, |host| {
        Box::pin(async {
            let logic = host.projector(NAME).expect("a projector");
            let call = cpb::EventCall::default();
            let asked = cpb::ProjectorService::project(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("reactor: verdict", reactor, |host| {
        Box::pin(async {
            let logic = host.reactor(NAME).expect("a reactor");
            let call = cpb::VerdictRequest::default();
            let asked = cpb::ReactorService::verdict(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("reactor: react", reactor, |host| {
        Box::pin(async {
            let logic = host.reactor(NAME).expect("a reactor");
            let call = cpb::ReactorTrigger::default();
            let asked = cpb::ReactorService::react(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
    ("reactor: refusal", reactor, |host| {
        Box::pin(async {
            let logic = host.reactor(NAME).expect("a reactor");
            let call = cpb::ReactorRefusal::default();
            let asked = cpb::ReactorService::handle_refusal(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    }),
];

/// What five health checks in a row find of the program `name`, `component` or the
/// upcaster beside it, served on one processor, while a call of `asks` holds it, and
/// whether its coordinator takes it for one that hangs.
async fn judged_while_held(
    (component, beside, name): (Component, Option<Component>, &'static str),
    (asked, go_on): (Arc<Semaphore>, std::sync::mpsc::Sender<()>),
    asks: Asks,
) -> (Vec<Verdict>, bool) {
    let dir = TestDir::new("component-serve-long");
    let place = |name: &str| dir.path().join(name).join("c.sock");
    let programs: Vec<_> = [Some((component, NAME)), beside.map(|it| (it, UPCASTER))]
        .into_iter()
        .flatten()
        .map(|(served, name)| {
            let program = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("a runtime");
            let at = Some(place(name).into_os_string());
            program.spawn(served.serve(at, pending()));
            program
        })
        .collect();

    let (tell, mut told) = mpsc::unbounded_channel();
    let often = Supervision {
        health_check_interval_ms: NonZeroU64::new(10).expect("not 0"),
        health_check_deadline_ms: NonZeroU64::new(1000).expect("not 0"),
        liveness_failure_threshold: NonZeroU32::MIN,
        ..Supervision::default()
    };
    let attach = Host::attach(NAME, Place::socket(place(NAME)), TokioTime::new());
    let attach = attach.supervised_by(often);
    let mut attach = attach.observed_by(Arc::new(move |of: &str, event: &SupervisorEvent<'_>| {
        if let (true, SupervisorEvent::Judged(verdict)) = (of == name, event) {
            let _ = tell.send(*verdict);
        }
        Box::pin(std::future::ready(()))
    }));
    let mut hangs = attach.hangs().logic();
    if name == UPCASTER {
        attach = attach.upcaster(Place::socket(place(UPCASTER)));
        hangs = attach.hangs().upcaster();
    }
    let attached = tokio::time::timeout(SAFETY_NET, attach.start()).await;
    let host = attached.expect("in time").expect("attached");
    // It is given work by now.
    let judged = tokio::time::timeout(SAFETY_NET, told.recv()).await;
    judged.expect("in time").expect("judged");
    let called = tokio::spawn(async move { asks(&host).await });
    let begun = tokio::time::timeout(SAFETY_NET, asked.acquire()).await;
    drop(begun.expect("in time").expect("asked"));
    while told.try_recv().is_ok() {}
    let mut verdicts = Vec::new();
    for _ in 1..=5 {
        let next = tokio::time::timeout(SAFETY_NET, told.recv()).await;
        verdicts.push(next.expect("in time").expect("judged"));
    }
    let hung = *hangs.borrow();
    go_on.send(()).expect("still held");
    // Its answer is empty, which is no answer to some calls; that it ends is asked here.
    let ended = tokio::time::timeout(SAFETY_NET, called).await;
    let _ = ended.expect("in time").expect("no panic");
    for program in programs {
        program.shutdown_background();
    }
    (verdicts, hung)
}

/// C-2562: a program on one processor that is held by one call answers each health check
/// meanwhile, so its coordinator does not take it for one that hangs: every kind of
/// component, and each call that it has.
///
/// Why: business logic may compute for minutes, or wait for a file, and a container often
/// has one processor. A restart would lose the work, and the next try would end so too.
/// Each call has its own shape on the wire, and some of them run the logic only as their
/// answer is sent.
// @spec C-2562
#[tokio::test(flavor = "multi_thread")]
async fn a_long_call_is_no_hang() {
    let mut judged = Vec::new();
    for (call, registers, asks) in CALLS {
        let (blocks, asked, go_on) = Blocks::new();
        let component =
            Component::registered(|registry: &mut Registry| registers(registry, blocks));
        let component = component.expect("one component");
        let served = (component, None, NAME);
        judged.push((call, judged_while_held(served, (asked, go_on), asks).await));
    }
    let up = CALLS.map(|(call, ..)| (call, (vec![Verdict::Up; 5], false)));
    assert_eq!(judged, up);
}

/// C-2562 for an upcaster, a program of its own.
///
/// Why: it is handed all the old events of a stream at once. Taken for one that hangs,
/// it would never get through a long stream.
// @spec C-2562
#[tokio::test(flavor = "multi_thread")]
async fn a_long_upcast_is_no_hang() {
    const OLD: &str = "shop.v0.OrderPlaced";
    let mut order = aggregate(NAME);
    if let Some(Kind::Aggregate(kind)) = &mut order.kind {
        kind.events = vec![EventDescriptor {
            type_name: "shop.v1.OrderPlaced".to_string(),
            ..Default::default()
        }];
    }
    let component = Component::registered(|registry: &mut Registry| {
        registry.command_handler(NAME, Held::letting(1), order)?;
        Ok(())
    });
    let (blocks, asked, go_on) = Blocks::new();
    let upcaster = Upcaster::new(UPCASTER, NAME);
    let upcaster = upcaster.on_event(OLD, "shop.v1.OrderPlaced", move |event| {
        blocks.answers::<()>();
        Ok(event.clone())
    });
    let beside = Some(Component::upcaster(upcaster));
    let served = (component.expect("one component"), beside, UPCASTER);
    let judged = judged_while_held(served, (asked, go_on), |host| {
        Box::pin(async {
            let logic = host.upcaster(UPCASTER).expect("an upcaster");
            let old = Any {
                type_url: format!("type.googleapis.com/{OLD}"),
                ..Any::default()
            };
            let call = cpb::UpcastCall {
                payloads: vec![cpb::UpcastRequest {
                    input: Some(cpb::upcast_request::Input::LonePayload(old)),
                    serialization: None,
                }],
            };
            let asked = cpb::UpcasterService::upcast(&logic, &call, Deadline::NONE);
            asked.await.map(drop)
        })
    });
    assert_eq!(judged.await, (vec![Verdict::Up; 5], false));
}
