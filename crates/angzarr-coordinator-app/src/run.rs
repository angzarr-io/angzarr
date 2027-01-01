//! The coordinator: its two ports, its database, its broker and its business process, or
//! the components inside the program, and what they are joined into.

use std::sync::Arc;
use std::time::Duration;

use angzarr_coordinator::{Exposure, NoReads, Reach, Trusted};
use angzarr_coordinator_grpc::{Edge, Listener, Running, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorServiceServer;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_server::StreamAdminServiceServer;
use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::v1::{ComponentDescriptor, RuntimeCondition, component_descriptor::Kind};
use angzarr_embedded::{Registry, Spawn, Time};
use angzarr_embedded_host::{App, AppBuilder, Attach, Elsewhere, Host, HostError, SupervisorEvent, TokioSpawn};
use angzarr_embedded_serve::{ServedApp, edge, reads, serve, serve_admin};
use angzarr_otel::{Sending, Service, Telemetry};
use angzarr_store_postgres::{PostgresStore, PostgresTables};
use angzarr_store_postgres::sqlx::postgres::PgPool;
use coded_diagnostic::{Diagnostic, Report};
use tokio::signal::unix::{SignalKind, signal};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};

use crate::addresses;
use crate::bus::{self, Joined};
use crate::deletes::Deletes;
use crate::drained;
use crate::error::{AppError, Asked, Wrong};
use crate::hangs;
use crate::inside::{Inside, Work};
use crate::intake::Intake;
use crate::not_yet::NotYet;
use crate::settings::{Of, Process, Settings, name};
use crate::store;

/// How long each may take that is let go of when the time for a stop is over: the ports,
/// of which what is still open then is told of its end, the broker and the database.
const LAST: Duration = Duration::from_secs(1);

/// How long an aggregate that is drained still takes its callers' commands. Kubernetes
/// sends calls to a pod for a moment after it began to end it; one sent to a pod that is
/// gone already is not even refused, and its caller waits for over a minute.
const STILL_CALLED: Duration = Duration::from_secs(3);

/// What of the program is starting until the application is served on both ports. The
/// application is ready by itself a moment before, and whoever is sent to a ready pod is
/// answered: no longer that nothing is there yet.
const SERVED: &str = "served";

/// Who measures, where the name that it is given is not used.
const PROGRAM: &str = "angzarr-coordinator";

/// The release that this is of.
const VERSION: &str = include_str!("../../../VERSION");

/// An application of the one component, or of those inside.
type Coordinator = Arc<App<Arc<PostgresStore>>>;

/// How the component has its work.
#[derive(Clone, Copy)]
enum Has<'a> {
    /// From whoever calls it, an aggregate, for the streams of this name.
    Callers(&'a str),
    /// From the events of these aggregates.
    Events(&'a [String]),
    /// From an outside source, which its own program reads.
    Source,
}

/// The application started, whether it has callers, as an aggregate has, and what runs
/// beside it.
struct Started {
    app: Coordinator,
    is_called: bool,
    beside: Work,
}

/// An ingester's coordinator was given no socket for its program.
fn no_socket() -> Report {
    report(Wrong::new(name::COORDINATOR_SOCKET, None, Asked::Socket))
}

fn report(error: impl Diagnostic) -> Report {
    Report::of(&error)
}

/// What the program runs on.
#[derive(Clone)]
struct On {
    spawn: Arc<dyn Spawn>,
    time: Arc<dyn Time>,
}

/// What is coordinated, about to be registered.
enum Component {
    Process(Box<Attach>),
    /// And the conditions of the runtime, which a process attached to brings its own of.
    Inside(Arc<dyn Inside>, RuntimeConditions),
}

impl Component {
    /// What `settings` name. Of a process that comes back declared otherwise `rerouted` is
    /// told.
    fn of(settings: &Settings, on: &On, rerouted: mpsc::UnboundedSender<Report>) -> Component {
        match &settings.of {
            Of::Process(process) => {
                Component::Process(Box::new(attaching(process, settings, on, rerouted)))
            }
            Of::Inside(inside) => {
                Component::Inside(Arc::clone(inside), RuntimeConditions::starting())
            }
        }
    }

    /// Whether a process hangs, told on `management` from here on.
    async fn hangs_told(&self, management: &Running, spawn: &Arc<dyn Spawn>) {
        if let Component::Process(attach) = self {
            hangs::told(management, &attach.hangs(), spawn).await;
        }
    }

    fn conditions(&self) -> RuntimeConditions {
        match self {
            Component::Process(attach) => attach.runtime_conditions(),
            Component::Inside(_, conditions) => conditions.clone(),
        }
    }

    /// Put into `registry`, once a process is there.
    async fn registered(
        self,
        registry: &mut Registry,
        tables: PostgresTables,
    ) -> Result<(Host, Work), Report> {
        match self {
            Component::Process(attach) => {
                let host = attach.start().await.map_err(report)?;
                host.register(registry).map_err(report)?;
                Ok((host, Box::new(|_, _| Box::pin(std::future::pending()))))
            }
            Component::Inside(inside, _) => {
                Ok((Host::none(), inside.register(registry, tables).await?))
            }
        }
    }
}

/// The two ports.
struct Ports {
    ordinary: Running,
    management: Running,
}

/// What is let go of when the program ends.
struct Opened {
    pool: PgPool,
    /// Where an ingester's program hands in; none once it is known that it is none.
    intake: Option<Intake>,
    /// None where none was given, and once it is known that the component needs none.
    joined: Option<Joined>,
    /// Once it is known what is sent as.
    sending: Option<Sending>,
}

impl Opened {
    /// What `settings` say of it, each opened or waited for.
    async fn by(settings: &Settings, on: &On) -> Result<Opened, Report> {
        // Before anything that takes time: the program beside this one calls as it starts.
        let intake = intake(settings, on).await?;
        let joined = match &settings.bus {
            Some(bus) => Some(bus::joined(bus, Arc::clone(&on.time)).await?),
            None => None,
        };
        Ok(Opened {
            pool: store::pool(&settings.store),
            intake,
            joined,
            sending: None,
        })
    }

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
        if let Some(joined) = &mut self.joined {
            joined.measured(sending.metrics());
        }
        self.sending = Some(sending);
    }

    /// The broker, of a component that needs one.
    ///
    /// # Errors
    ///
    /// None was given.
    fn joined(&mut self) -> Result<&mut Joined, Report> {
        let none = || report(Wrong::new(name::EVENT_BUS_URL, None, Asked::Broker));
        self.joined.as_mut().ok_or_else(none)
    }

    /// The broker let go of, by a component that needs none, `within` that time.
    async fn leaves_broker(&mut self, within: Duration) {
        if let Some(joined) = self.joined.take() {
            joined.left(within).await;
        }
    }

    /// The socket of the ingester's program closed.
    async fn takes_no_more(&mut self) {
        if let Some(intake) = self.intake.take()
            && let Err(error) = intake.closed(LAST).await
        {
            tracing::warn!(why = %error, "the ingester's socket did not close well");
        }
    }

    /// What `app`'s ingester `name` is handed is taken in from here on.
    fn takes_in(&self, app: &Coordinator, name: &str) -> Result<(), Report> {
        let intake = self.intake.as_ref().ok_or_else(no_socket)?;
        intake.answers(app.ingester(name).map_err(report)?);
        Ok(())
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
pub async fn run(
    settings: Settings,
    telemetry: Option<Telemetry>,
    time: Arc<dyn Time>,
) -> Result<(), Report> {
    let mut terminated = std::pin::pin!(angzarr_component_serve::terminated().map_err(report)?);
    let drained = signal(SignalKind::user_defined1()).map_err(|error| AppError::system(&error));
    let mut drained = drained.map_err(report)?;
    let on = On {
        spawn: Arc::new(TokioSpawn::current()),
        time,
    };
    let (rerouted, mut refused) = mpsc::unbounded_channel();
    let component = Component::of(&settings, &on, rerouted);
    let is_drained = drained_port(&settings).await?;
    let mut opened = Opened::by(&settings, &on).await?;
    let unnamed = opened.sends_named(telemetry);
    let conditions = component.conditions();
    conditions.set(RuntimeCondition::Starting, SERVED, None);
    // The two ports last: nothing after them ends the program but by a stop.
    let ports = ports(&settings, &on, &conditions).await?;
    component.hangs_told(&ports.management, &on.spawn).await;
    let mut coordinator = None;
    let mut is_called = false;
    let mut ending = tokio::select! {
        biased;
        () = &mut terminated => Ending::Terminated,
        _ = drained.recv() => Ending::Drained,
        Some(refused) = refused.recv() => Ending::Failed(refused),
        Err(failed) = async {
            let started = started(&settings, &on, (component, unnamed), &mut opened).await?;
            let app = Arc::clone(&started.app);
            is_called = started.is_called;
            served(&ports, coordinator.insert(started.app), &on)?;
            conditions.clear(RuntimeCondition::Starting, SERVED);
            (started.beside)(app.into(), Arc::clone(&on.time)).await;
            std::future::pending::<Result<(), Report>>().await
        } => Ending::Failed(failed),
    };
    if is_called && matches!(ending, Ending::Drained) {
        ending = still_called(&*on.time, &mut terminated).await;
    }
    let within = settings.stop_within;
    stopped(coordinator.as_ref(), ports, opened, (within, &*on.time)).await;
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

/// The socket at which `settings` have an ingester's program hand its facts in, if any.
async fn intake(settings: &Settings, on: &On) -> Result<Option<Intake>, Report> {
    let Some(at) = &settings.taken_in_at else {
        if let Of::Process(_) = settings.of {
            // Known before its program says that it is one, which it may end too soon to do.
            let variable = name::COORDINATOR_SOCKET;
            tracing::info!("{variable} is not set, so an ingester could not run here");
        }
        return Ok(None);
    };
    let bound = Intake::bound(at, Arc::clone(&on.spawn), Arc::clone(&on.time)).await;
    bound.map(Some)
}

/// The business process about to be attached to. One that comes back declared
/// otherwise (another input or output, or a reactor that is idempotent no more) is a release
/// that only a new start takes, which is told to `rerouted`.
fn attaching(
    process: &Process,
    settings: &Settings,
    on: &On,
    rerouted: mpsc::UnboundedSender<Report>,
) -> Attach {
    let attach = Host::attach_any(process.place.clone(), on.time.clone());
    with_upcaster(process, attach)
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

/// `attach`, and the component's upcaster, if it has one.
fn with_upcaster(process: &Process, attach: Attach) -> Attach {
    match &process.upcaster {
        Some(place) => attach.upcaster(place.clone()),
        None => attach,
    }
}

/// The two ports bound: alive from here on, and not ready.
async fn ports(
    settings: &Settings,
    on: &On,
    conditions: &RuntimeConditions,
) -> Result<Ports, Report> {
    let server = |at| {
        Server::builder(Arc::clone(&on.spawn), on.time.clone())
            .runtime(conditions.clone())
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
        Some(Kind::Ingester(_)) => Err(report(AppError::IngesterHandlesNone { component })),
        _ => Err(report(AppError::AggregateHandlesNone { component })),
    }
}

/// `builder` with the number of streams at once that `settings` give the component of
/// `descriptor`, if any: a policy's, a projector's or a reactor's.
///
/// # Errors
///
/// It is given to another.
fn working_on(
    builder: AppBuilder<Arc<PostgresStore>>,
    settings: &Settings,
    descriptor: &ComponentDescriptor,
) -> Result<AppBuilder<Arc<PostgresStore>>, Report> {
    let component = descriptor.name.clone();
    match (settings.streams_at_once, Has::of(descriptor)) {
        (None, _) => Ok(builder),
        (Some(streams), Has::Events(_)) => {
            Ok(builder.component_streams_at_once(component, streams.get()))
        }
        _ => Err(report(AppError::NoHandler { component })),
    }
}

/// `builder` with the number of crashes that `settings` give the component of
/// `descriptor`, if any: an ingester's too, whose facts have dead letters.
///
/// # Errors
///
/// It is given to an aggregate.
fn giving_up(
    builder: AppBuilder<Arc<PostgresStore>>,
    settings: &Settings,
    descriptor: &ComponentDescriptor,
) -> Result<AppBuilder<Arc<PostgresStore>>, Report> {
    let component = descriptor.name.clone();
    match (settings.dead_letter_after_crashes, Has::of(descriptor)) {
        (None, _) => Ok(builder),
        (Some(_), Has::Callers(_)) => Err(report(AppError::NothingGivenUp { component })),
        (Some(crashes), _) => Ok(builder.dead_letter_after_crashes(crashes)),
    }
}

impl Has<'_> {
    /// As the component of `descriptor` does.
    fn of(descriptor: &ComponentDescriptor) -> Has<'_> {
        match &descriptor.kind {
            Some(Kind::Policy(policy)) => Has::Events(&policy.input_aggregates),
            Some(Kind::Projector(projector)) => Has::Events(&projector.input_aggregates),
            Some(Kind::Reactor(reactor)) => Has::Events(&reactor.input_aggregates),
            Some(Kind::Ingester(_)) => Has::Source,
            Some(Kind::Aggregate(owns)) => Has::Callers(&owns.aggregate),
            _ => Has::Callers(&descriptor.name),
        }
    }

    fn is_called(self) -> bool {
        matches!(self, Has::Callers(_))
    }

    /// Who may reach it from other pods: whoever calls an aggregate names its streams, and
    /// not the component.
    fn exposure(self) -> Exposure {
        match self {
            Has::Callers(aggregate) => Exposure::new([(aggregate, Reach::Ip)]),
            Has::Events(_) | Has::Source => Exposure::default(),
        }
    }

    /// `registry` told where the aggregates of other pods are, as `settings` say: those
    /// whose events it is brought, and whichever others it sends to.
    fn finds_others(
        self,
        registry: &mut Registry,
        settings: &Settings,
        on: &On,
    ) -> Result<(), Report> {
        let addresses = settings.addresses.clone();
        let at = move |aggregate: &str| addresses.of(aggregate);
        let elsewhere = Elsewhere::at(at, on.time.clone());
        let inputs = match self {
            Has::Events(inputs) => inputs,
            Has::Callers(_) | Has::Source => &[],
        };
        for aggregate in inputs {
            let remote = registry.remote(aggregate, elsewhere.remote(aggregate));
            remote.map_err(report)?;
        }
        registry.others(elsewhere.others()).map_err(report)?;
        Ok(())
    }
}

/// The name under which the component of `descriptor` sends what is measured and traced:
/// an aggregate's is that of the [`service`](addresses::service) by which the others find
/// it, any other's its own.
fn sent_as(descriptor: &ComponentDescriptor) -> String {
    match &descriptor.kind {
        Some(Kind::Aggregate(owns)) => addresses::service(&owns.aggregate),
        _ => descriptor.name.clone(),
    }
}

/// The application of what is coordinated, started, once the database is there, and the
/// business process, which says what component it is.
async fn started(
    settings: &Settings,
    on: &On,
    (component, telemetry): (Component, Option<Telemetry>),
    opened: &mut Opened,
) -> Result<Started, Report> {
    let schema = settings.store.schema.as_deref();
    let store = store::opened(&opened.pool, schema, on.time.clone()).await?;
    let mut registry = Registry::new();
    let conditions = component.conditions();
    let is_inside = matches!(component, Component::Inside(..));
    let tables = store::tables(&opened.pool, schema, on.time.clone());
    let (host, beside) = component.registered(&mut registry, tables).await?;
    let descriptor = registry.descriptors().first().cloned();
    let descriptor = descriptor.ok_or_else(|| report(AppError::NothingInside))?;
    let has = Has::of(&descriptor);
    if let Some(telemetry) = telemetry {
        opened.sends(telemetry, &sent_as(&descriptor));
    }
    if is_inside || !has.is_called() {
        has.finds_others(&mut registry, settings, on)?;
    }
    let builder = App::builder(store, registry, on.time.clone())
        .host(host)
        .conditions(conditions)
        .spawn_on(Arc::clone(&on.spawn))
        .logic_within(settings.logic_within);
    let builder = handling_from(builder, settings, &descriptor)?;
    let builder = working_on(builder, settings, &descriptor)?;
    let builder = giving_up(builder, settings, &descriptor)?;
    let builder = match &opened.sending {
        Some(sending) => builder.metrics(sending.metrics()).traces(sending.traces()),
        None => builder,
    };
    let builder = has_its_work(builder, has, &descriptor.name, opened).await?;
    let app = Arc::new(builder.start().await.map_err(report)?);
    if let Has::Source = has {
        opened.takes_in(&app, &descriptor.name)?;
    }
    let kind = angzarr_embedded::kind_of(&descriptor).as_str_name();
    tracing::info!(component = descriptor.name, kind, "started");
    Ok(Started {
        app,
        is_called: has.is_called(),
        beside,
    })
}

/// `builder` with the component `name` joined to where it `has` its work from: the broker,
/// which an ingester has nothing to do with, or the socket of its program, which only an
/// ingester has.
async fn has_its_work(
    builder: AppBuilder<Arc<PostgresStore>>,
    has: Has<'_>,
    name: &str,
    opened: &mut Opened,
) -> Result<AppBuilder<Arc<PostgresStore>>, Report> {
    if let Has::Source = has {
        opened.leaves_broker(Duration::ZERO).await;
        let there = opened.intake.is_some();
        return there.then_some(builder).ok_or_else(no_socket);
    }
    if let Some(intake) = opened.intake.take() {
        intake.closed(Duration::ZERO).await?;
    }
    let joined = opened.joined()?;
    let Has::Events(inputs) = has else {
        let builder = builder.publish_to(Arc::clone(&joined.publishes));
        return Ok(builder.exposed(has.exposure()));
    };
    let inputs: Vec<&str> = inputs.iter().map(String::as_str).collect();
    joined.watch(name.to_string());
    Ok(builder.fed_by(&inputs, Arc::clone(&joined.feeds)))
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
    mut opened: Opened,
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
    // After the application, which tells an ingester's program that it stops.
    opened.takes_no_more().await;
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
    opened.leaves_broker(left()).await;
    // At once with the database, of which nothing more is measured.
    let last = async {
        if let Some(sending) = opened.sending {
            sending.stop(left()).await;
        }
    };
    tokio::join!(store::closed(&opened.pool, left(), time), last);
}

#[cfg(test)]
#[path = "run.test.rs"]
mod tests;
