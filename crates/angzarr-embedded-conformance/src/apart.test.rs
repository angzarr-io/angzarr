//! An application whose handlers run in another process than its store: a second
//! App ([`crate::tests::hosted`]) with a store of its own, which has the
//! scenario's handlers and none of the aggregates that they follow. It is fed over
//! a connection to the scenario's own process, or by the broker that this one
//! publishes to; it reads there what it missed, and sends there what its policies
//! send. Both run in this one program: what crosses a connection is all that they
//! share, and what a handler was handed, which the steps read.

use std::sync::{Arc, Mutex};

use angzarr_coordinator::{Allowlist, BodyKind, ReadOp};
use angzarr_coordinator_grpc::Running;
use angzarr_embedded::angzarr_bus::event_hub::Feeds;
use angzarr_embedded::angzarr_bus::{Scope, Time};
use angzarr_embedded::v1::Cover;
use angzarr_embedded::v1::ReadinessCondition;
use angzarr_embedded::{Letter, Publishes, Registry, Remote};
use angzarr_embedded_host::{AppBuilder, RemoteCoordinator};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_store_remote::RemoteStore;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tonic::codegen::tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::service::Interceptor;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{GrpcMethod, Request, Status};

use crate::tests::buses::Bus;
use crate::tests::clock::ManualClock;
use crate::tests::hosted::{until, until_passing, Store, TEN_SECONDS};
use crate::tests::policy::locked;
use crate::tests::processes::connected;
use crate::tests::rabbit::Rabbit;
use crate::tests::server::NatsServer;
use crate::tests::told_broker::{Said, Watched};
use crate::tests::traces::Shown;
use crate::tests::world::Coordinator;

/// What an App puts its events on.
pub(crate) type Events = Arc<dyn Publishes + Send + Sync>;

/// The other process, and what joins it to the scenario's own.
pub(crate) struct Apart {
    /// Its App, and the aggregates that it has itself, if any.
    pub(crate) world: Box<Coordinator>,
    line: Line,
    /// The scenario's own App, served to it.
    served: Option<Running>,
    /// The calls that it made to the scenario's own, by name.
    asked: Arc<Mutex<Vec<String>>>,
    /// Whether it is away: it does not run.
    pub(crate) away: bool,
    /// The broker that feeds it, where one does.
    broker: Option<Arc<dyn Feeds>>,
    /// What the broker said and was told, where a scenario asks
    /// ([`Apart::watches_its_broker`]).
    pub(crate) noted: Arc<Mutex<Vec<Said>>>,
}

/// The way to the scenario's own process: a connection that is lost is opened
/// again, while that process is served.
#[derive(Clone, Default)]
struct Line(Arc<Mutex<Option<mpsc::UnboundedSender<TcpStream>>>>);

impl Line {
    fn channel(&self) -> Channel {
        let line = self.clone();
        let connects = tower::service_fn(move |_: Uri| {
            let line = line.clone();
            async move {
                let (ours, theirs) = connected().await;
                let to = locked(&line.0).clone();
                match to.is_some_and(|to| to.send(theirs).is_ok()) {
                    true => Ok(TokioIo::new(ours)),
                    false => Err(std::io::Error::from(std::io::ErrorKind::NotConnected)),
                }
            }
        });
        Endpoint::from_static("http://process.invalid").connect_with_connector_lazy(connects)
    }
}

/// Keeps the name of each call that it lets through.
#[derive(Clone)]
struct Noted(Arc<Mutex<Vec<String>>>);

impl Interceptor for Noted {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let method = request.extensions().get::<GrpcMethod<'_>>();
        locked(&self.0).push(method.expect("a call").method().to_string());
        Ok(request)
    }
}

/// Where a process has the events of aggregates that it does not have.
pub(crate) struct Source {
    aggregates: Vec<String>,
    channel: Channel,
    asked: Noted,
    feeds: Option<Arc<dyn Feeds>>,
    time: Arc<ManualClock>,
}

impl Source {
    fn store(&self) -> RemoteStore<Noted> {
        RemoteStore::intercepted(self.channel.clone(), self.asked.clone())
    }

    /// Its aggregates registered as elsewhere: sent to, and read, there.
    pub(crate) fn register(&self, registry: &mut Registry) {
        for aggregate in &self.aggregates {
            let client = CommandHandlerCoordinatorServiceClient::new(self.channel.clone());
            let time = Arc::clone(&self.time);
            let sent = RemoteCoordinator::new(aggregate, client, time);
            let registered = registry.remote(aggregate, Remote::new(sent).events(self.store()));
            registered.unwrap_or_else(|e| panic!("{aggregate} registers remote: {e}"));
        }
    }

    /// The App of `builder`, fed by what brings the events.
    pub(crate) fn feeds(&self, builder: AppBuilder<Arc<Store>>) -> AppBuilder<Arc<Store>> {
        let aggregates: Vec<&str> = self.aggregates.iter().map(String::as_str).collect();
        let feeds = self.feeds.clone();
        builder.fed_by(&aggregates, feeds.unwrap_or_else(|| Arc::new(self.store())))
    }
}

impl Apart {
    /// One that shares the time of `w`, and tells what `w`'s tells.
    fn new(w: &mut Coordinator) -> Apart {
        let mut world = Box::new(Coordinator::on_an_app());
        world.hosted().clock = Arc::clone(&w.hosted().clock);
        world.told = Arc::clone(&w.told);
        world.failed = Arc::clone(&w.failed);
        world.logged = w.logged.clone();
        world.traced = w.traced.as_deref().map(Shown::by_another_program);
        Apart {
            world,
            line: Line::default(),
            served: None,
            asked: Arc::default(),
            away: false,
            broker: None,
            noted: Arc::default(),
        }
    }

    /// What its broker says and is told is noted from now on.
    pub(crate) fn watches_its_broker(&mut self) {
        let watched = Watched::over(self.broker.take().expect("a broker"));
        self.noted = watched.noted();
        self.broker = Some(Arc::new(watched));
    }

    /// The names of the calls made to the scenario's own process so far.
    pub(crate) fn asked(&self) -> Vec<String> {
        locked(&self.asked).clone()
    }
}

impl Coordinator {
    /// The application is configured as a row words it: its handlers run where
    /// `runs` says, and `bus` carries their events. Its store publishes to the
    /// broker, if that is one, whoever is fed by it.
    pub(crate) fn configured_as(&mut self, runs: &str, bus: &str) {
        let mut rabbit = None;
        let events: Option<Events> = match bus {
            "the in-process bus" => None,
            "NATS" => {
                let joined = match self.apps.bus.take() {
                    Some(joined) => joined,
                    None => Bus::joined_by(self, NatsServer::start()),
                };
                let events = joined.this.events(self);
                self.apps.bus = Some(joined);
                Some(Arc::new(events))
            }
            "RabbitMQ" => {
                let joined = rabbit.insert(Rabbit::joined_by(self));
                Some(Arc::clone(&joined.this) as Events)
            }
            other => panic!("no such event bus: {other}"),
        };
        self.apps.apart = match runs {
            "beside the store" => None,
            "in another process" => Some(Apart::new(self)),
            other => panic!("handlers do not run {other}"),
        };
        if let (Some(apart), Some(_)) = (&mut self.apps.apart, &events) {
            apart.broker = Some(match (&rabbit, &self.apps.bus) {
                (Some(rabbit), _) => rabbit.events_for(&mut apart.world),
                (None, bus) => {
                    let bus = bus.as_ref().expect("a broker");
                    Arc::new(bus.events_for(&mut apart.world))
                }
            });
        }
        self.hosted().publishes_to = events;
        self.apps.rabbit = rabbit;
    }

    /// The handler `name` of `aggregate` was connected to its broker before now, which
    /// keeps for it what comes from then on.
    pub(crate) fn ran_apart(&mut self, name: &str, aggregate: &str) {
        let time: Arc<dyn Time> = Arc::clone(&self.hosted().clock) as Arc<dyn Time>;
        let apart = self.apart();
        let feeds = apart.broker.clone().expect("a broker");
        let scope = Scope::aggregate(aggregate);
        let opened = feeds.open(name, &scope, time);
        let opened = apart.world.hosted().block_outside(opened);
        opened.map(drop).expect("connected");
    }

    /// The process that has the handlers.
    pub(crate) fn apart(&mut self) -> &mut Apart {
        self.apps.apart.as_mut().expect("its handlers run apart")
    }

    /// Where its handlers run: a process apart, or this one.
    pub(crate) fn handlers(&mut self) -> &mut Coordinator {
        match self.apps.apart.is_some() {
            true => &mut self.apart().world,
            false => self,
        }
    }

    /// The process that has the handlers, if there is one, runs, and is served.
    pub(crate) fn starts_apart(&mut self) {
        let Some(mut apart) = self.apps.apart.take() else {
            return;
        };
        if apart.served.is_none() {
            apart.served = Some(self.serves(&apart.line));
        }
        if !apart.away && !apart.world.hosted().is_running() {
            self.gives_handlers(&mut apart);
            apart.world.started();
        }
        if !apart.away {
            // What is told on a connection's making is told to nobody before it.
            let clock = Arc::clone(&self.hosted().clock);
            let handlers = apart.world.followed();
            until_passing(&clock, "the handlers apart are connected", || {
                (handlers.iter()).all(|(name, _)| apart.world.is_connected(name))
            });
        }
        self.apps.apart = Some(apart);
    }

    /// The scenario's own App, served to whoever comes by `line`.
    fn serves(&mut self, line: &Line) -> Running {
        let mut allowed = Allowlist::none()
            .read(ReadOp::Subscribe)
            .read(ReadOp::Events);
        for def in &self.policies {
            for sent in locked(&def.script).sends(&def.output) {
                let sent = format!("/{sent}");
                allowed = allowed.send(BodyKind::Command, sent.clone());
                allowed = allowed.send(BodyKind::Fact, sent);
            }
        }
        for sent in self.reactors.sends() {
            allowed = allowed.send(BodyKind::Fact, format!("/{sent}"));
        }
        let time = Arc::clone(&self.hosted().clock);
        let (to, ends) = mpsc::unbounded_channel();
        let ends = UnboundedReceiverStream::new(ends).map(Ok);
        let served = self.hosted().running().served(ends, allowed, time);
        *locked(&line.0) = Some(to);
        served
    }

    /// The handlers of the scenario, as they are now, are those of `apart`, and
    /// what they follow is elsewhere unless `apart` has it.
    fn gives_handlers(&mut self, apart: &mut Apart) {
        let time = Arc::clone(&self.hosted().clock);
        let world = &mut *apart.world;
        world.projecting = self.projecting.clone();
        world.projectors = self.projectors.clone();
        world.policies = self.policies.clone();
        world.reactors = self.reactors.clone();
        world.configured.registered = self.configured.registered;
        world.caught.inline = self.caught.inline;
        world.retry = self.retry;
        let held = self.aggregates.keys();
        let aggregates = held.filter(|one| !self.absent.contains(*one)).cloned();
        let channel = (world.hosted()).block_outside(async { apart.line.channel() });
        world.apps.source = Some(Arc::new(Source {
            aggregates: aggregates.collect(),
            channel,
            asked: Noted(Arc::clone(&apart.asked)),
            feeds: apart.broker.clone(),
            time,
        }));
    }

    /// Whether the handler `name`, which runs here, has its connections.
    pub(crate) fn is_connected(&mut self, name: &str) -> bool {
        let running = self.hosted().running();
        let asked = running.app.component_readiness(&(), name);
        let readiness = running.block_on("its readiness", asked).expect("it stands");
        !(readiness.conditions).contains(&ReadinessCondition::Disconnected.into())
    }

    /// The handlers' process loses the scenario's own, which cannot be reached.
    pub(crate) fn loses_the_line(&mut self) {
        let apart = self.apart();
        *locked(&apart.line.0) = None;
        let served = apart.served.take().expect("served");
        let runs = self.hosted().running();
        let stopped = runs.begin(served.shutdown_within(TEN_SECONDS));
        let stopped = runs.block_on("the server's stop", stopped);
        stopped.expect("it does not panic").expect("it stops");
        let handlers = self.apart().world.followed();
        until("the handlers apart lost it", || {
            let world = &mut self.apart().world;
            !(handlers.iter()).any(|(name, _)| world.is_connected(name))
        });
    }

    /// Every handler apart is past each event of the scenario's own store, or
    /// stands at one that has its dead letter.
    pub(crate) fn settled_apart(&mut self) {
        if self.apps.apart.as_ref().is_none_or(|apart| apart.away) {
            return;
        }
        let clock = Arc::clone(&self.hosted().clock);
        until_passing(&clock, "the handlers apart are done", || {
            self.quiet();
            self.apart().world.quiet();
            self.behind_apart().is_none()
        });
    }

    /// A handler, and the stream that it has yet to be done with.
    fn behind_apart(&self) -> Option<(String, Cover)> {
        let world = &self.apps.apart.as_ref()?.world;
        let letters = world.letters();
        let is_done = |name: &str, stream: &Cover| {
            let stopped = |l: &&Letter| l.handler == name;
            world.position(name, stream) >= self.pages(stream).len() as u64
                || (letters.iter().filter(stopped)).any(|l| l.stream == *stream)
        };
        (world.followed().into_iter())
            .flat_map(|(name, sources)| sources.into_iter().map(move |of| (name.clone(), of)))
            .flat_map(|(name, of)| {
                let streams = self.store_covers(&of).into_iter();
                streams.map(move |stream| (name.clone(), stream))
            })
            .find(|(name, stream)| !is_done(name, stream))
    }

    /// The scenario's handlers that run, each with the aggregates that it follows.
    fn followed(&self) -> Vec<(String, Vec<String>)> {
        let registry = self.registry();
        let projecting = self.projecting.iter().map(|one| (&one.name, &one.sources));
        let recording = self
            .projectors
            .iter()
            .map(|(name, one)| (name, &one.aggregates));
        let policies = self.policies.iter().map(|one| (&one.name, &one.inputs));
        let known = projecting.chain(recording).chain(policies);
        (known.map(|(name, sources)| (name.clone(), sources.clone())))
            .chain(self.reactors.followed())
            .filter(|(name, _)| registry.kind_of(name).is_some())
            .collect()
    }
}
