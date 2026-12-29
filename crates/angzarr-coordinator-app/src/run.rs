//! The coordinator: its two ports, its database, its broker and its business process,
//! and what they are joined into.

use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Exposure, NoReads, Reach, Trusted};
use angzarr_coordinator_grpc::{Edge, Listener, Running, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_server::StreamAdminServiceServer;
use angzarr_embedded::v1::{ComponentDescriptor, component_descriptor::Kind};
use angzarr_embedded::{Registry, Spawn, Time};
use angzarr_embedded_host::{App, AppBuilder, Attach, Elsewhere, Host, HostError, SupervisorEvent, TokioSpawn, TokioTime};
use angzarr_embedded_serve::{ServedApp, edge, reads, serve, serve_admin};
use angzarr_otel::{Sending, Service, Telemetry};
use angzarr_store_postgres::PostgresStore;
use angzarr_store_postgres::sqlx::postgres::PgPool;
use coded_diagnostic::{Diagnostic, Report};
use tokio::signal::unix::{SignalKind, signal};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

use crate::bus::{self, Joined};
use crate::deletes::Deletes;
use crate::drained;
use crate::error::AppError;
use crate::hangs;
use crate::not_yet::NotYet;
use crate::settings::Settings;
use crate::store;

/// How long each may take that is let go of when the time for a stop is over: the ports,
/// of which what is still open then is told of its end, the broker and the database.
const LAST: Duration = Duration::from_secs(1);

/// How long an aggregate that is drained still takes its callers' commands. Kubernetes
/// sends calls to a pod for a moment after it began to end it; one sent to a pod that is
/// gone already is not even refused, and its caller waits for over a minute.
const STILL_CALLED: Duration = Duration::from_secs(3);

/// Who measures, where the name that it is given is not used.
const PROGRAM: &str = "angzarr-coordinator";

/// The release that this is of.
const VERSION: &str = include_str!("../../../VERSION");

/// An application of the one component.
type Coordinator = Arc<App<Arc<PostgresStore>>>;

/// The application started, and whether it has callers: an aggregate has.
struct Started {
    app: Coordinator,
    is_called: bool,
}

fn report(error: impl Diagnostic) -> Report {
    Report::of(&error)
}

/// What the program runs on.
#[derive(Clone)]
struct On {
    spawn: Arc<dyn Spawn>,
    time: Arc<TokioTime>,
}

/// The two ports.
struct Ports {
    ordinary: Running,
    management: Running,
}

/// What is let go of when the program ends.
struct Opened {
    pool: PgPool,
    joined: Joined,
    /// Once it is known what is sent as.
    sending: Option<Sending>,
}

impl Opened {
    /// `telemetry` sent from here on if it has its name already; else handed back.
    fn sends_named(&mut self, telemetry: Option<Telemetry>) -> Option<Telemetry> {
        let telemetry = telemetry?;
        if !telemetry.is_named() {
            return Some(telemetry);
        }
        self.sends(telemetry, PROGRAM);
        None
    }

    /// What is measured and traced is sent from here on, as `name`'s.
    fn sends(&mut self, telemetry: Telemetry, name: &str) {
        let version = Some(VERSION.trim());
        let sending = telemetry.begin(Service { name, version });
        self.joined.measured(sending.metrics());
        self.sending = Some(sending);
    }
}

/// Why a running coordinator ends.
enum Ending {
    Terminated,
    Drained,
    Failed(Report),
}

/// The coordinator as `settings` say, until it is told to stop: by SIGTERM, or by
/// `drain`, after which it still waits for SIGTERM.
///
/// # Errors
///
/// Why it cannot run, or run on. All that it can wait for, it waits for.
pub async fn run(settings: Settings, telemetry: Option<Telemetry>) -> Result<(), Report> {
    let mut terminated = std::pin::pin!(angzarr_component_serve::terminated().map_err(report)?);
    let drained = signal(SignalKind::user_defined1()).map_err(|error| AppError::system(&error));
    let mut drained = drained.map_err(report)?;
    let on = On {
        spawn: Arc::new(TokioSpawn::current()),
        time: Arc::new(TokioTime::new()),
    };
    let (rerouted, mut refused) = mpsc::unbounded_channel();
    let attach = with_upcaster(&settings, attaching(&settings, &on, rerouted));
    let is_drained = drained_port(&settings).await?;
    // The two ports last: nothing after them ends the program but by a stop.
    let mut opened = Opened {
        pool: store::pool(&settings.store),
        joined: bus::joined(&settings.bus, on.time.clone()).await?,
        sending: None,
    };
    let unnamed = opened.sends_named(telemetry);
    let ports = ports(&settings, &on, &attach).await?;
    hangs::told(&ports.management, &attach.hangs(), &on.spawn).await;
    let mut coordinator = None;
    let mut ending = tokio::select! {
        biased;
        () = &mut terminated => Ending::Terminated,
        _ = drained.recv() => Ending::Drained,
        Some(refused) = refused.recv() => Ending::Failed(refused),
        Err(failed) = async {
            let started = started(&settings, &on, (attach, unnamed), &mut opened).await?;
            served(&ports, &coordinator.insert(started).app, &on)?;
            std::future::pending::<Result<(), Report>>().await
        } => Ending::Failed(failed),
    };
    let is_called = coordinator.as_ref().is_some_and(|on| on.is_called);
    if is_called && matches!(ending, Ending::Drained) {
        ending = still_called(&*on.time, &mut terminated).await;
    }
    let within = settings.stop_within;
    stopped(
        coordinator.as_ref().map(|on| &on.app),
        ports,
        opened,
        (within, &*on.time),
    )
    .await;
    match ending {
        Ending::Terminated => Ok(()),
        Ending::Failed(why) => Err(why),
        Ending::Drained => {
            tracing::info!("drained");
            is_drained.send_replace(true);
            terminated.await;
            Ok(())
        }
    }
}

/// How the program ends that is drained, after the time in which calls may still come:
/// or before that, being told to stop, which is heard once.
async fn still_called(time: &dyn Time, terminated: impl Future<Output = ()>) -> Ending {
    tokio::select! {
        () = terminated => Ending::Terminated,
        () = time.sleep(STILL_CALLED) => Ending::Drained,
    }
}

/// The port on which the business process's hook waits, answered once `true` is sent.
async fn drained_port(settings: &Settings) -> Result<watch::Sender<bool>, Report> {
    let waiting = TcpListener::bind(settings.drained).await;
    let waiting = waiting.map_err(|error| report(AppError::system(&error)))?;
    let (is_drained, seen) = watch::channel(false);
    tokio::spawn(drained::told(waiting, seen));
    Ok(is_drained)
}

/// The business process about to be attached to. One that comes back declared
/// otherwise (another input or output, or a reactor that is idempotent no more) is a release that only a new start takes, which is told to `rerouted`.
fn attaching(settings: &Settings, on: &On, rerouted: mpsc::UnboundedSender<Report>) -> Attach {
    let attach = Host::attach_any(settings.place.clone(), on.time.clone());
    attach
        .spawn_on(Arc::clone(&on.spawn))
        .call_within(settings.logic_within)
        .observed_by(Arc::new(move |_, event| {
            if let SupervisorEvent::Misconfigured(error @ HostError::Rerouted { .. }) = event {
                // Closed where the program ends already.
                let _ = rerouted.send(Report::of(*error));
            }
            Box::pin(async {})
        }))
}

/// `attach`, and the component's upcaster, where the settings name one.
fn with_upcaster(settings: &Settings, attach: Attach) -> Attach {
    match &settings.upcaster {
        Some(place) => attach.upcaster(place.clone()),
        None => attach,
    }
}

/// The two ports bound: alive from here on, and not ready.
async fn ports(settings: &Settings, on: &On, attach: &Attach) -> Result<Ports, Report> {
    let server = |at| {
        Server::builder(Arc::clone(&on.spawn), on.time.clone())
            .runtime(attach.runtime_conditions())
            .listen(Listener::tcp(at))
    };
    let halves = angzarr_coordinator::Coordinator::new(NotYet, NoReads, Trusted);
    let early = Edge::new(Arc::new(halves), Arc::clone(&on.spawn), on.time.clone());
    let early = CommandHandlerCoordinatorServiceServer::new(early);
    let ordinary = server(settings.listen).add_service(early);
    let ordinary = ordinary.add_service(StreamAdminServiceServer::new(Deletes(None)));
    let ordinary = ordinary.bind().await;
    let management = server(settings.management).bind().await;
    match (ordinary, management) {
        (Ok(ordinary), Ok(management)) => Ok(Ports {
            ordinary,
            management,
        }),
        (Err(why), Err(_)) => Err(report(why)),
        (Ok(open), Err(why)) | (Err(why), Ok(open)) => {
            // Why the program ends is `why`, whatever comes of this.
            let _ = open.shutdown_within(LAST).await;
            Err(report(why))
        }
    }
}

/// `builder` with the start time that `settings` give the component of `descriptor`, if
/// any: a policy's or a reactor's.
///
/// # Errors
///
/// It is given to another.
fn handling_from(
    builder: AppBuilder<Arc<PostgresStore>>,
    settings: &Settings,
    descriptor: &ComponentDescriptor,
) -> Result<AppBuilder<Arc<PostgresStore>>, Report> {
    let Some(from) = settings.handle_from else {
        return Ok(builder);
    };
    let component = descriptor.name.clone();
    match &descriptor.kind {
        Some(Kind::Policy(_) | Kind::Reactor(_)) => {
            Ok(builder.component_handles_from(component, from))
        }
        Some(Kind::Projector(_)) => Err(report(AppError::ProjectorHandlesAll { component })),
        _ => Err(report(AppError::AggregateHandlesNone { component })),
    }
}

/// The aggregates whose events the component handles; none for an aggregate, which
/// handles its own commands alone.
fn inputs(descriptor: &ComponentDescriptor) -> Option<&[String]> {
    match descriptor.kind.as_ref()? {
        Kind::Policy(policy) => Some(&policy.input_aggregates),
        Kind::Projector(projector) => Some(&projector.input_aggregates),
        Kind::Reactor(reactor) => Some(&reactor.input_aggregates),
        _ => None,
    }
}

/// The application of the component that the business process says it is, started, once
/// the process and the database are there.
async fn started(
    settings: &Settings,
    on: &On,
    (attach, telemetry): (Attach, Option<Telemetry>),
    opened: &mut Opened,
) -> Result<Started, Report> {
    let store = store::opened(&opened.pool, on.time.clone()).await?;
    let host = attach.start().await.map_err(report)?;
    let mut registry = Registry::new();
    host.register(&mut registry).map_err(report)?;
    let descriptor = registry.descriptors()[0].clone();
    let inputs = inputs(&descriptor);
    if let Some(telemetry) = telemetry {
        // An aggregate's service, by which the others find it too (src/addresses.rs).
        let name = match inputs {
            None => format!("agg-{}", descriptor.name),
            Some(_) => descriptor.name.clone(),
        };
        opened.sends(telemetry, &name);
    }
    if let Some(inputs) = inputs {
        let addresses = settings.addresses.clone();
        let at = move |aggregate: &str| addresses.of(aggregate);
        let elsewhere = Elsewhere::at(at, on.time.clone());
        for aggregate in inputs {
            let remote = registry.remote(aggregate, elsewhere.remote(aggregate));
            remote.map_err(report)?;
        }
        registry.others(elsewhere.others()).map_err(report)?;
    }
    let builder = App::builder(store, registry, on.time.clone())
        .host(host)
        .spawn_on(Arc::clone(&on.spawn))
        .logic_within(settings.logic_within);
    let builder = handling_from(builder, settings, &descriptor)?;
    let builder = match &opened.sending {
        Some(sending) => builder.metrics(sending.metrics()).traces(sending.traces()),
        None => builder,
    };
    let builder = match inputs {
        None => builder
            .publish_to(Arc::clone(&opened.joined.publishes))
            .exposed(Exposure::new([(descriptor.name.as_str(), Reach::Ip)])),
        Some(inputs) => {
            let inputs: Vec<&str> = inputs.iter().map(String::as_str).collect();
            builder.fed_by(&inputs, Arc::clone(&opened.joined.feeds))
        }
    };
    let app = builder.start().await.map_err(report)?;
    if inputs.is_some() {
        opened.joined.watch(descriptor.name.clone());
    }
    let kind = angzarr_embedded::kind_of(&descriptor).as_str_name();
    tracing::info!(component = descriptor.name, kind, "started");
    Ok(Started {
        app: Arc::new(app),
        is_called: inputs.is_none(),
    })
}

/// `app` served, on the connections that are open too: its component's callers on the
/// one port, and an operator on the other.
fn served(ports: &Ports, app: &Coordinator, on: &On) -> Result<(), Report> {
    let store = Arc::clone(app.stores());
    let reads = reads(store, app.exposure().clone(), app);
    let commands = ServedApp::new(Arc::clone(app));
    let (spawn, time) = (Arc::clone(&on.spawn), on.time.clone());
    let edge = edge(commands, reads, Trusted, spawn, time);
    let ordinary = ports.ordinary.serves(|server| {
        let deletes = Deletes(Some(Arc::clone(app)));
        serve(server, edge).add_service(StreamAdminServiceServer::new(deletes))
    });
    ordinary.map_err(report)?;
    let management = ports.management.serves(|server| serve_admin(server, app));
    management.map_err(report)
}

/// All of it ended in order, `within` its time: out of service, the callers let go, what is
/// under way finished, the broker, and the database last. Whatever does not answer is waited
/// for no longer than what is left of the time ([`LAST`] at least): the platform has one time
/// for this stop and the business process's.
async fn stopped(
    app: Option<&Coordinator>,
    ports: Ports,
    opened: Opened,
    (within, time): (Duration, &dyn Time),
) {
    let began = time.steady();
    let left = || within.saturating_sub(time.steady().saturating_sub(began));
    // The callers' port first: a caller who keeps his connection is told to make another,
    // which goes to the next pod. The application would refuse him.
    let mut closing = std::pin::pin!(ports.ordinary.shutdown_within(within + LAST));
    let closed = tokio::select! {
        biased;
        closed = &mut closing => Some(closed),
        () = time.sleep(LAST.min(within / 2)) => None,
    };
    if let Some(app) = app {
        app.shutdown(left()).await;
    }
    let closing = match closed {
        Some(closed) => closed,
        None => closing.await,
    };
    let left = || left().max(LAST);
    // Whoever watches the health stays connected to the end.
    let closing = closing.and(ports.management.shutdown_within(LAST).await);
    if let Err(error) = closing {
        tracing::warn!(why = %error, "a port did not close well");
    }
    opened.joined.left(left()).await;
    // At once with the database, of which nothing more is measured.
    let last = async {
        if let Some(sending) = opened.sending {
            sending.stop(left()).await;
        }
    };
    tokio::join!(store::closed(&opened.pool, left(), time), last);
}
