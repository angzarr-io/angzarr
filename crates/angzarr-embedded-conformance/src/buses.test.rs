//! The other processes that a scenario's App reaches over a command bus: each an
//! App of its own ([`crate::tests::hosted`]) on its own file, joined to one real
//! nats-server by a connection of its own, as its host makes it. What crosses
//! the server is all that they share.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus_nats::{CommandReceiver, CommandSender, NatsTransport, Settings};
use angzarr_embedded::angzarr_bus::format;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult,
    CommandSyncResult, HandleSyncRequest, RecordSyncRequest,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{CommandBook, Cover, DeliveryOutcome, EventPage, ReferenceBook};
use angzarr_embedded::{Registry, Remote};
use angzarr_embedded_host::App;
use async_nats::connection::State;
use async_nats::jetstream;
use prost::Message as _;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::codegen::tokio_stream::StreamExt as _;

use crate::tests::door::Door;
use crate::tests::hosted::{until, Store, SAFETY_NET};
use crate::tests::policy::locked;
use crate::tests::server::NatsServer;
use crate::tests::world::Coordinator;

/// The size of a message that the command bus carries, where a scenario turns
/// on it.
pub(crate) const LIMIT: usize = 16 * 1024;

/// The largest message that a scenario's event bus carries, in bytes: nats-server's default.
pub(crate) const MOST: usize = 1024 * 1024;

/// The server of a scenario's buses, and who joined it.
pub(crate) struct Bus {
    server: Option<NatsServer>,
    door: Door,
    /// The scenario's own process.
    pub(crate) this: Joined,
    /// The others, each holding streams of its own.
    pub(crate) others: Vec<Other>,
}

/// Another process.
pub(crate) struct Other {
    pub(crate) world: Box<Coordinator>,
    pub(crate) joined: Joined,
}

/// What a broker was sent: an event, and the format that its header names.
pub(crate) type Message = (EventPage, Option<String>);

/// A process's place on the command bus.
pub(crate) struct Joined {
    client: async_nats::Client,
    /// Its coordinator, once it listens.
    pub(crate) taken: Option<Arc<Taken>>,
    listening: Option<Listening>,
}

/// What a process listens for.
pub(crate) enum To<'a> {
    Stream(&'a Cover),
    /// Every stream of the aggregate.
    Aggregate(&'a str),
}

/// What a process takes from the command bus, being taken.
struct Listening {
    stop: oneshot::Sender<()>,
    ended: JoinHandle<()>,
}

/// A process's App as the command bus calls it, and what it answered.
pub(crate) struct Taken {
    app: Arc<App<Arc<Store>>>,
    given: AtomicUsize,
    answers: Mutex<Vec<DeliveryOutcome>>,
    /// Its next answer never leaves the process.
    loses: AtomicBool,
}

/// How a process sends to an aggregate over the command bus.
#[derive(Clone)]
pub(crate) struct SentOver {
    aggregate: String,
    sender: CommandSender,
}

impl SentOver {
    /// The aggregate registered as elsewhere, waited for `within`, if the
    /// platform says.
    pub(crate) fn register(&self, registry: &mut Registry, within: Option<Duration>) {
        let remote = Remote::new(self.sender.clone());
        let remote = match within {
            Some(limit) => remote.limit(limit),
            None => remote,
        };
        let registered = registry.remote(&self.aggregate, remote);
        registered.unwrap_or_else(|e| panic!("{} registers remote: {e}", self.aggregate));
    }
}

impl Bus {
    /// A server, and `w`'s process joined to it.
    pub(crate) fn joined_by(w: &mut Coordinator, server: NatsServer) -> Bus {
        let door = w.hosted().block_outside(Door::to(&server));
        let this = Joined::to(w, &door);
        Bus {
            server: Some(server),
            door,
            this,
            others: Vec::new(),
        }
    }

    /// Another process joined: `world`, on an App.
    pub(crate) fn joins(&mut self, mut world: Box<Coordinator>) {
        let joined = Joined::to(&mut world, &self.door);
        self.others.push(Other { world, joined });
    }

    /// The event bus, as the process of `world` has it.
    pub(crate) fn events_for(&self, world: &mut Coordinator) -> NatsTransport {
        Joined::to(world, &self.door).events(world)
    }

    /// Each process, by the connection that its host made.
    fn clients(&self) -> Vec<async_nats::Client> {
        let others = self.others.iter().map(|other| other.joined.client.clone());
        std::iter::once(self.this.client.clone())
            .chain(others)
            .collect()
    }

    /// How often each process was connected.
    pub(crate) fn connected(&self) -> Vec<u64> {
        let connects = |client: &async_nats::Client| {
            let statistics = client.statistics();
            statistics.connects.load(Ordering::SeqCst)
        };
        self.clients().iter().map(connects).collect()
    }

    /// The server goes away, and comes back: every process saw it go, and is
    /// connected again.
    pub(crate) fn server_goes_and_comes_back(&mut self, w: &mut Coordinator) {
        self.server_goes();
        self.server_comes_back(w);
    }

    /// The server goes away, and every process saw it go.
    pub(crate) fn server_goes(&mut self) {
        self.door.leads_nowhere();
        self.server.as_mut().expect("a server").stop();
        self.all_are("the processes lost the server", State::Disconnected);
    }

    /// It comes back on what it kept, and every process is connected again.
    pub(crate) fn server_comes_back(&mut self, w: &mut Coordinator) {
        let server = self.server.take().expect("a server").start_again();
        self.door.leads_to(&server);
        self.server = Some(server);
        self.all_are("the processes are connected again", State::Connected);
        for client in &self.clients() {
            // What each listens for is known to the server again.
            w.hosted().block_outside(round_trip(client));
        }
    }
}

impl Bus {
    /// Every process is `state`, soon.
    fn all_are(&self, what: &str, state: State) {
        let clients = self.clients();
        until(what, || {
            clients.iter().all(|c| c.connection_state() == state)
        });
    }
}

/// The server has all that `client` sent it before this: a flush says only that
/// it has left.
async fn round_trip(client: &async_nats::Client) {
    let inbox = client.new_inbox();
    let mut echo = client.subscribe(inbox.clone()).await.expect("subscribed");
    client.publish(inbox, "".into()).await.expect("published");
    let echoed = tokio::time::timeout(SAFETY_NET, echo.next()).await;
    echoed.expect("the server answers").expect("connected");
}

impl Joined {
    /// The process of `w` joined through `door`.
    fn to(w: &mut Coordinator, door: &Door) -> Joined {
        let options = async_nats::ConnectOptions::new()
            .reconnect_delay_callback(|_| Duration::from_millis(20));
        let client = w.hosted().block_outside(options.connect(door.url()));
        Joined {
            client: client.expect("connected"),
            taken: None,
            listening: None,
        }
    }

    /// The process's event bus, its JetStream stream made.
    pub(crate) fn events(&self, w: &mut Coordinator) -> NatsTransport {
        w.hosted().block_outside(async {
            // A try while the server is away ends soon.
            let context = jetstream::context::ContextBuilder::new()
                .timeout(Duration::from_millis(500))
                .build(self.client.clone());
            let events = NatsTransport::with_context(context, Settings::default());
            events.ensure_stream().await.expect("its stream");
            events
        })
    }

    /// Every message of the event bus, in the order that the server took them.
    pub(crate) fn sent(&self, w: &mut Coordinator) -> Vec<EventPage> {
        let messages = self.messages(w).into_iter();
        messages.map(|(page, _)| page).collect()
    }

    /// The same, each with the format that its header names.
    pub(crate) fn messages(&self, w: &mut Coordinator) -> Vec<Message> {
        w.hosted().block_outside(async {
            let context = jetstream::new(self.client.clone());
            let stream = context.get_stream(Settings::default().stream).await;
            let stream = stream.expect("the stream");
            let mut sent = Vec::new();
            for at in 1..=stream.cached_info().state.last_sequence {
                let message = stream.get_raw_message(at).await.expect("a message");
                let format = message.headers.get(format::HEADER);
                let page = EventPage::decode(message.payload).expect("a page");
                sent.push((page, format.map(ToString::to_string)));
            }
            sent
        })
    }

    /// What reaches `aggregate` from the process of `w`.
    pub(crate) fn sends_to(&self, w: &mut Coordinator, aggregate: &str) -> SentOver {
        let time = Arc::clone(&w.hosted().clock);
        SentOver {
            aggregate: aggregate.to_string(),
            sender: CommandSender::new(self.client.clone(), time),
        }
    }

    /// The App of `w`, started, listens for `to`.
    pub(crate) fn listens(&mut self, w: &mut Coordinator, to: To<'_>) {
        let app = Arc::clone(&w.started().app);
        let taken = self.taken.get_or_insert_with(|| {
            Arc::new(Taken {
                app,
                given: AtomicUsize::new(0),
                answers: Mutex::default(),
                loses: AtomicBool::new(false),
            })
        });
        let receiver = CommandReceiver::new(self.client.clone(), Arc::clone(taken));
        let hosted = w.hosted();
        let commands = hosted.block_outside(async {
            let commands = match to {
                To::Stream(stream) => receiver.stream(stream).await,
                To::Aggregate(aggregate) => receiver.aggregate(aggregate).await,
            };
            let commands = commands.expect("it listens");
            // Another process's message, sent from here on, finds it.
            round_trip(&self.client).await;
            commands
        });
        let (stop, stopped) = oneshot::channel::<()>();
        let ended = hosted.begin_outside(commands.serve(async move {
            let _asked = stopped.await;
        }));
        self.listening = Some(Listening { stop, ended });
    }

    /// The process is asked to stop taking from the command bus: what ends once
    /// it has.
    pub(crate) fn stops(&mut self) -> JoinHandle<()> {
        let listening = self.listening.take().expect("it listens");
        listening.stop.send(()).expect("it is served");
        listening.ended
    }

    /// The App that the command bus calls.
    pub(crate) fn taken(&self) -> &Taken {
        self.taken.as_ref().expect("it listens")
    }

    /// `book` sent from the process of `w`, with no limit: its answer, awaited by
    /// whoever asks.
    pub(crate) fn sends(&self, w: &mut Coordinator, book: CommandBook) -> Sent {
        let sender = self.sends_to(w, "").sender;
        let call = async move { sender.handle(&book, Deadline::NONE).await };
        w.hosted().begin_outside(call)
    }
}

/// A command on its way over the command bus.
pub(crate) type Sent = JoinHandle<Result<CommandResult, CodedError>>;

impl Taken {
    /// The App still runs that listened first.
    pub(crate) fn is(&self, app: &Arc<App<Arc<Store>>>) -> bool {
        Arc::ptr_eq(&self.app, app)
    }

    /// How many messages the process took from the command bus.
    pub(crate) fn given(&self) -> usize {
        self.given.load(Ordering::SeqCst)
    }

    /// What it answered to each message that it recorded.
    pub(crate) fn answers(&self) -> Vec<DeliveryOutcome> {
        locked(&self.answers).clone()
    }

    pub(crate) fn loses_the_next_answer(&self) {
        self.loses.store(true, Ordering::SeqCst);
    }

    /// `accepted` is answered, unless that answer is lost.
    async fn answered(&self, accepted: Option<&Accepted>) {
        if let Some(accepted) = accepted {
            locked(&self.answers).push(accepted.delivery());
        }
        if self.loses.swap(false, Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }
}

impl CommandHandlerCoordinatorService for Taken {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        self.given.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let answer = CommandHandlerCoordinatorService::handle(&self.app, book, deadline).await;
            let accepted = match &answer {
                Ok(CommandResult {
                    answer: Some(command_result::Answer::Accepted(accepted)),
                    ..
                }) => Some(accepted),
                _ => None,
            };
            self.answered(accepted).await;
            answer
        })
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        self.given.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let answer = CommandHandlerCoordinatorService::record(&self.app, book, deadline).await;
            self.answered(answer.as_ref().ok()).await;
            answer
        })
    }

    fn handle_sync<'a>(
        &'a self,
        _: &'a HandleSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        unreachable!("the kernel forwards by Handle")
    }

    fn record_sync<'a>(
        &'a self,
        _: &'a RecordSyncRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        unreachable!("the kernel forwards by Record")
    }
}

impl Coordinator {
    /// This process joins a command bus on `server`, and sends what is for
    /// `aggregate`, which it does not hold, over it.
    pub(crate) fn joins_a_bus(&mut self, server: NatsServer, aggregate: &str) {
        let bus = Bus::joined_by(self, server);
        self.absent.insert(aggregate.to_string());
        let over = bus.this.sends_to(self, aggregate);
        self.apps.sends_over = Some(over);
        self.apps.bus = Some(bus);
    }

    /// The command bus of the scenario.
    pub(crate) fn bus(&mut self) -> &mut Bus {
        self.apps.bus.as_mut().expect("a command bus")
    }

    /// The scenario's `at`th other process.
    pub(crate) fn other(&mut self, at: usize) -> &mut Other {
        &mut self.bus().others[at]
    }

    /// The `at`th process beside the scenario's own, whatever reaches it.
    pub(crate) fn elsewhere(&mut self, at: usize) -> &mut Coordinator {
        match &mut self.apps.bus {
            Some(bus) => &mut bus.others[at].world,
            None => &mut self.apps.processes[at].world,
        }
    }
}

impl Other {
    /// It listens for `stream`.
    pub(crate) fn listens(&mut self, stream: &Cover) {
        self.joined.listens(&mut self.world, To::Stream(stream));
    }
}
