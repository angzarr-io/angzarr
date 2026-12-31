//! Other processes that hold streams of an aggregate that the scenario's App
//! sends to: each an App of its own ([`crate::tests::hosted`]) on its own
//! file, served as an embedded application is served, over one connection
//! that either side opened ([`Process::holding`]), or over whichever one its
//! callers open by the way to it ([`Line`]). The App registers the aggregate as elsewhere
//! (`Registry::remote`), and hands in what picks the connection for a stream
//! ([`Reached`]). All of them run in this one program: what crosses a
//! connection is all that they share.

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::{Allowlist, Arrival, BodyKind, ReadOp};
use angzarr_coordinator_grpc::{Listener, Running, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult,
    CommandSyncResult, DeleteStreamResponse, EndStreamRequest, EndStreamResponse,
    HandleSyncRequest, RecordSyncRequest, StreamAdminService,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    CommandBook, Cover, DeleteStreamRequest, DeliveryOutcome, EventBook, EventPage, ReferenceBook,
    Uuid,
};
use angzarr_embedded::Registry;
use angzarr_embedded::Remote;
use angzarr_embedded_host::{RemoteCoordinator, TokioSpawn};
use angzarr_embedded_serve::{edge, reads, serve, ServedApp};
use angzarr_proto_status::call::{unavailable, Logic, TRANSPORT};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::event_query_service_client::EventQueryServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::subscribe_request::Target;
use angzarr_proto_transport_distributed::v1::subscribe_response::What;
use angzarr_proto_transport_distributed::v1::{Query, SubscribeRequest, SubscribeResponse};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tonic::codegen::tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::Streaming;

use crate::tests::clock::ManualClock;
use crate::tests::hosted::{self, Stopping, SAFETY_NET, TEN_SECONDS};
use crate::tests::policy::locked;
use crate::tests::queries::Allowed;
use crate::tests::world::Coordinator;

/// Which side opened the connection between the App and another process.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum OpenedBy {
    /// The App's process, to where the other listens.
    This,
    /// The other, which listens nowhere, to where the App's listens.
    Other,
}

/// Another process, which holds some streams, and the connection to it.
pub(crate) struct Process {
    pub(crate) world: Box<Coordinator>,
    /// It serves for as long as this is held.
    served: Option<Running>,
    /// Who may send it what, once it runs.
    allowed: Allowlist,
    /// The way to it, where its callers open the connection.
    pub(crate) line: Line,
    /// How often its one connection was asked for: again, once it is lost.
    asked: Arc<AtomicUsize>,
    /// What reaches it, and what that calls over.
    client: RemoteCoordinator<Channel>,
    pub(crate) channel: Channel,
    roots: Vec<Uuid>,
}

/// The way to a process, where nobody listens until it is [open](Line::opens): a
/// connection that is lost is made again, while there is one to be had.
#[derive(Clone, Default)]
pub(crate) struct Line(Arc<Mutex<Ends>>);

#[derive(Default)]
struct Ends {
    /// Who takes the other end of each connection.
    to: Option<mpsc::UnboundedSender<TcpStream>>,
    /// A handle on each connection that was made.
    made: Vec<std::net::TcpStream>,
    /// The next connection brings nothing back.
    loses: bool,
}

impl Line {
    /// What calls over it. It connects at its first call.
    pub(crate) fn channel(&self) -> Channel {
        let line = self.clone();
        let connects = tower::service_fn(move |_: Uri| {
            let line = line.clone();
            async move {
                let (ours, theirs) = match line.next_loses() {
                    true => one_way().await,
                    false => connected().await,
                };
                match line.leads(theirs) {
                    true => Ok(TokioIo::new(ours)),
                    false => Err(std::io::Error::from(std::io::ErrorKind::NotConnected)),
                }
            }
        });
        Endpoint::from_static("http://process.invalid").connect_with_connector_lazy(connects)
    }

    /// Whether somebody took `end`.
    fn leads(&self, end: TcpStream) -> bool {
        let mut ends = locked(&self.0);
        let Some(to) = ends.to.clone() else {
            return false;
        };
        let end = end.into_std().expect("a connection");
        let handle = end.try_clone().expect("a handle on it");
        let end = TcpStream::from_std(end).expect("a connection");
        let taken = to.send(end).is_ok();
        if taken {
            ends.made.push(handle);
        }
        taken
    }

    /// Whoever is served what this gives has the other ends from now on.
    pub(crate) fn opens(&self) -> Ending {
        let (to, ends) = mpsc::unbounded_channel();
        locked(&self.0).to = Some(to);
        UnboundedReceiverStream::new(ends).map(Ok)
    }

    /// Nobody can connect any more.
    pub(crate) fn closes(&self) {
        locked(&self.0).to = None;
    }

    /// Every connection drops, and can be made again.
    pub(crate) fn drops(&self) {
        for one in &locked(&self.0).made {
            // One that is over already is no connection.
            let _over = one.shutdown(std::net::Shutdown::Both);
        }
    }

    /// What is sent over the next connection arrives, and no answer comes back,
    /// until that one [drops](Line::drops).
    pub(crate) fn loses_the_next_answers(&self) {
        locked(&self.0).loses = true;
    }

    fn next_loses(&self) -> bool {
        std::mem::take(&mut locked(&self.0).loses)
    }

    /// How many connections were made.
    pub(crate) fn made(&self) -> usize {
        locked(&self.0).made.len()
    }
}

/// The ends of a line's connections, as a server takes them.
pub(crate) type Ending = tonic::codegen::tokio_stream::adapters::Map<
    UnboundedReceiverStream<TcpStream>,
    fn(TcpStream) -> std::io::Result<TcpStream>,
>;

/// The connection for each stream of an aggregate held elsewhere, as the
/// App's platform says it.
#[derive(Clone)]
pub(crate) struct Reached {
    aggregate: String,
    by: Arc<Vec<(Uuid, RemoteCoordinator<Channel>)>>,
    /// Whether the platform has no connection for it now.
    away: Arc<AtomicBool>,
    /// What each message that was recorded was answered, where the answer arrived.
    answers: Arc<Mutex<Vec<DeliveryOutcome>>>,
}

/// A connection within this machine: the end of who connected, and that of who
/// accepted, where nothing listens any more.
pub(crate) async fn connected() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let at = listener.local_addr().expect("an address");
    let (opened, accepted) = tokio::join!(TcpStream::connect(at), listener.accept());
    let (accepted, _) = accepted.expect("accepted");
    (opened.expect("connected"), accepted)
}

/// [`connected`], with what who accepted sends lost on the way. Once that end is shut,
/// so is the other.
async fn one_way() -> (TcpStream, TcpStream) {
    let (ours, mut near) = connected().await;
    let (mut far, theirs) = connected().await;
    tokio::spawn(async move {
        let (mut sent, _back) = near.split();
        let (mut answers, mut arrives) = far.split();
        let mut lost = tokio::io::sink();
        // Whichever ends first, the connection is over.
        tokio::select! {
            _ = tokio::io::copy(&mut sent, &mut arrives) => {}
            _ = tokio::io::copy(&mut answers, &mut lost) => {}
        }
    });
    (ours, theirs)
}

/// The channel over `end` and no other connection, counting on `asked` how
/// often it asks for one: one that is lost is not opened again.
async fn channel_over(end: TcpStream, asked: Arc<AtomicUsize>) -> Channel {
    let end = Mutex::new(Some(end));
    let once = tower::service_fn(move |_: Uri| {
        asked.fetch_add(1, Ordering::SeqCst);
        let end = locked(&end).take();
        let lost = || std::io::Error::from(std::io::ErrorKind::NotConnected);
        std::future::ready(end.map(TokioIo::new).ok_or_else(lost))
    });
    let endpoint = Endpoint::from_static("http://process.invalid");
    let channel = endpoint.connect_with_connector(once).await;
    channel.expect("a channel over the connection")
}

/// An App whose `aggregate` takes `commands` and `facts`, and who may send them.
fn taking(aggregate: &str, commands: &[&str], facts: &[&str]) -> (Box<Coordinator>, Allowlist) {
    let mut world = Box::new(Coordinator::on_an_app());
    let business = world.business(aggregate);
    let mut allowed = Allowlist::none();
    for command in commands {
        business.sent(command);
        allowed = allowed.send(BodyKind::Command, business.type_url(command));
    }
    for fact in facts {
        business.declare_fact(fact);
        allowed = allowed.send(BodyKind::Fact, business.type_url(fact));
    }
    (world, allowed)
}

/// What reaches, over `channel`, the process that holds streams of `aggregate`.
fn client(w: &mut Coordinator, channel: Channel, aggregate: &str) -> RemoteCoordinator<Channel> {
    let client = CommandHandlerCoordinatorServiceClient::new(channel);
    let time = Arc::clone(&w.hosted().clock);
    RemoteCoordinator::new(aggregate, client, time)
}

fn roots(streams: &[Cover]) -> Vec<Uuid> {
    let root = |stream: &Cover| stream.root.clone().expect("a rooted stream");
    streams.iter().map(root).collect()
}

impl Process {
    /// Another process, holding `stream`, connected by `opened`, whose
    /// aggregate takes `messages`: the bare names of commands, then of facts.
    pub(crate) fn holding(
        w: &mut Coordinator,
        stream: &Cover,
        (commands, facts): (&[&str], &[&str]),
        opened: OpenedBy,
    ) -> Process {
        let (mut world, allowed) = taking(&stream.aggregate, commands, facts);
        let (connecting, accepted) = w.hosted().block_outside(connected());
        let (ours, theirs) = match opened {
            OpenedBy::This => (connecting, accepted),
            OpenedBy::Other => (accepted, connecting),
        };
        let served = world.served_over(theirs, allowed);
        let asked = Arc::<AtomicUsize>::default();
        let channel = channel_over(ours, Arc::clone(&asked));
        let channel = w.hosted().block_outside(channel);
        Process {
            world,
            served: Some(served),
            allowed: Allowlist::none(),
            line: Line::default(),
            asked,
            client: client(w, channel.clone(), &stream.aggregate),
            channel,
            roots: roots(std::slice::from_ref(stream)),
        }
    }

    /// Another process, whose aggregate takes `command` and is to hold `streams`, all of
    /// that one. It does not run: nobody is at the end of the way to it.
    pub(crate) fn away(w: &mut Coordinator, streams: &[Cover], command: &str) -> Process {
        let aggregate = &streams[0].aggregate;
        let (world, allowed) = taking(aggregate, &[command], &[]);
        let line = Line::default();
        let channel = w.hosted().block_outside(async { line.channel() });
        Process {
            world,
            served: None,
            allowed,
            line,
            asked: Arc::default(),
            client: client(w, channel.clone(), aggregate),
            channel,
            roots: roots(streams),
        }
    }

    /// It runs from now on.
    pub(crate) fn starts(&mut self) {
        assert!(self.served.is_none(), "it is away");
        let served = (self.world).served_on(&self.line, self.allowed.clone());
        self.served = Some(served);
    }

    /// It is asked to stop, `within` of its clock: its App turns away what comes from
    /// now on.
    pub(crate) fn stopping(&mut self, within: Duration) -> Stopping {
        self.world.hosted().stopping(within)
    }

    /// `stopping`, to its end: what it had taken is answered, and the process ends.
    pub(crate) fn stops(&mut self, stopping: Stopping) {
        let served = self.served.take().expect("it runs");
        let hosted = self.world.hosted();
        let (line, outside) = (&self.line, &*hosted);
        let (ended, stopped) = stopping.ended(|| {
            line.closes();
            outside.block_outside(served.shutdown_within(TEN_SECONDS))
        });
        assert!(ended, "the application stops");
        stopped.expect("its server stops");
    }

    /// It was reached over the one connection that the platform supplied, and
    /// neither side lost that and asked for another: the only way to one is to
    /// ask the platform, as neither knows an address of the other's.
    pub(crate) fn has_one_connection(&self) {
        assert_eq!(self.asked.load(Ordering::SeqCst), 1);
    }
}

impl Reached {
    /// The connection to each of `processes` for the stream it holds.
    pub(crate) fn over(aggregate: &str, processes: &[Process]) -> Reached {
        let to = |p: &Process| {
            let client = p.client.clone();
            let roots = p.roots.clone().into_iter();
            roots.map(move |root| (root, client.clone()))
        };
        Reached::by(aggregate, processes.iter().flat_map(to).collect())
    }

    /// `stream`, held by the process that `channel` leads to, reached from that of `w`.
    pub(crate) fn along(w: &mut Coordinator, channel: Channel, stream: &Cover) -> Reached {
        let client = client(w, channel, &stream.aggregate);
        let root = stream.root.clone().expect("a rooted stream");
        Reached::by(&stream.aggregate, vec![(root, client)])
    }

    fn by(aggregate: &str, by: Vec<(Uuid, RemoteCoordinator<Channel>)>) -> Reached {
        Reached {
            aggregate: aggregate.to_string(),
            by: Arc::new(by),
            away: Arc::default(),
            answers: Arc::default(),
        }
    }

    /// What each message that was recorded was answered, where the answer arrived.
    pub(crate) fn answers(&self) -> Vec<DeliveryOutcome> {
        locked(&self.answers).clone()
    }

    /// `accepted` arrived.
    fn answered(&self, accepted: &Accepted) {
        locked(&self.answers).push(accepted.delivery());
    }

    /// From here on there is a connection, or none.
    pub(crate) fn is_away(&self, away: bool) {
        self.away.store(away, Ordering::SeqCst);
    }

    /// Nothing, or that there is no connection now.
    fn connects(&self) -> Result<(), CodedError> {
        match self.away.load(Ordering::SeqCst) {
            false => Ok(()),
            // As its client says where there is none.
            true => Err(unavailable(Logic::Aggregate(&self.aggregate), TRANSPORT)),
        }
    }

    /// The aggregate registered as held elsewhere, which is waited for `within`,
    /// if the platform says.
    pub(crate) fn register(&self, registry: &mut Registry, within: Option<Duration>) {
        let remote = Remote::new(self.clone()).deletes(self.clone());
        let remote = match within {
            Some(limit) => remote.limit(limit),
            None => remote,
        };
        let registered = registry.remote(&self.aggregate, remote);
        registered.unwrap_or_else(|e| panic!("{} registers remote: {e}", self.aggregate));
    }

    /// What reaches the process that holds the stream `cover`.
    fn to(&self, cover: Option<&Cover>) -> &RemoteCoordinator<Channel> {
        let root = cover.and_then(|cover| cover.root.as_ref());
        let held = self.by.iter().find(|(held, _)| Some(held) == root);
        &held.expect("a stream that a process holds").1
    }
}

impl CommandHandlerCoordinatorService for Reached {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        Box::pin(async move {
            self.connects()?;
            let answer = self.to(book.cover.as_ref()).handle(book, deadline).await?;
            if let Some(command_result::Answer::Accepted(accepted)) = &answer.answer {
                self.answered(accepted);
            }
            Ok(answer)
        })
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(async move {
            self.connects()?;
            let accepted = self.to(book.cover.as_ref()).record(book, deadline).await?;
            self.answered(&accepted);
            Ok(accepted)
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

impl StreamAdminService for Reached {
    fn delete_stream<'a>(
        &'a self,
        _: &'a DeleteStreamRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<DeleteStreamResponse, CodedError>> {
        unreachable!("no scenario here deletes a stream held elsewhere")
    }

    fn end_stream<'a>(
        &'a self,
        _: &'a EndStreamRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<EndStreamResponse, CodedError>> {
        unreachable!("nothing here ends a stream")
    }
}

/// A client of the scenario's App, over a connection to it.
pub(crate) struct Client {
    _served: Running,
    channel: Channel,
}

impl Client {
    /// `book`, sent by `runs`' App's process with a deadline `within` of now:
    /// what it is answered, if it fails.
    pub(crate) fn sends(
        &self,
        runs: &hosted::Running,
        book: CommandBook,
        within: Duration,
    ) -> tokio::task::JoinHandle<Result<(), tonic::Status>> {
        let mut client = CommandHandlerCoordinatorServiceClient::new(self.channel.clone());
        let mut request = tonic::Request::new(book);
        request.set_timeout(within);
        runs.begin(async move { client.handle(request).await.map(drop) })
    }
}

/// What `answer` comes to, before [`SAFETY_NET`] is over.
async fn in_time<T>(answer: impl Future<Output = T>) -> T {
    let answer = tokio::time::timeout(SAFETY_NET, answer).await;
    answer.expect("it is told in time")
}

/// A client that reads streams at an App, over a connection to it.
pub(crate) struct Reader {
    _served: Running,
    client: EventQueryServiceClient<Channel>,
}

/// A read that a client has begun: it was given the first of what it is answered,
/// and has not asked for the rest.
pub(crate) struct Reading {
    first: EventBook,
    rest: Streaming<EventBook>,
}

impl Reader {
    /// It begins to read `stream`.
    pub(crate) async fn begins(&mut self, stream: &Cover) -> Reading {
        let query = Query {
            cover: Some(stream.clone()),
            selection: None,
        };
        let answered = in_time(self.client.get_events(query)).await;
        let mut rest = answered.expect("answered").into_inner();
        let first = in_time(rest.message()).await.expect("no error");
        let first = first.expect("one book at the least");
        Reading { first, rest }
    }

    /// The events that a read of `stream` gives, from its start to its end.
    pub(crate) async fn reads(&mut self, stream: &Cover) -> Vec<EventPage> {
        self.begins(stream).await.finished().await
    }
}

impl Reading {
    /// How many events it has been given.
    pub(crate) fn given(&self) -> usize {
        self.first.pages.len()
    }

    /// The events that it gives, once it is read to its end.
    pub(crate) async fn finished(mut self) -> Vec<EventPage> {
        let mut pages = self.first.pages;
        while let Some(book) = in_time(self.rest.message()).await.expect("no error") {
            pages.extend(book.pages);
        }
        pages
    }
}

/// A subscription open at the scenario's App, over a connection to it.
pub(crate) struct Subscription {
    served: Running,
    told: Streaming<SubscribeResponse>,
}

/// The sequences of the events in what a subscriber is told.
fn sequences(told: SubscribeResponse) -> Vec<u64> {
    match told.what {
        Some(What::Events(book)) => book.pages.iter().map(EventPage::plain_sequence).collect(),
        _ => Vec::new(),
    }
}

impl Subscription {
    /// What it is told next.
    async fn next(&mut self) -> SubscribeResponse {
        let next = in_time(self.told.next()).await;
        next.expect("it goes on").expect("no error")
    }

    /// The sequence of every event that it was sent: those up to `last`, and
    /// what still came until the App, asked then to serve it no more, was done.
    pub(crate) fn sent(mut self, w: &mut Coordinator, last: u64) -> Vec<u64> {
        let mut sent = Vec::new();
        let hosted = w.hosted();
        while !sent.contains(&last) {
            sent.extend(sequences(hosted.block_outside(self.next())));
        }
        drop(self.served);
        hosted.block_outside(async {
            while let Some(Ok(told)) = self.told.next().await {
                sent.extend(sequences(told));
            }
        });
        sent
    }

    /// The App's server stops, as a host stops it within ten seconds, and the client reads on to the end: what it is told
    /// last. `runs` is what the server runs on.
    pub(crate) fn stopped(self, runs: &hosted::Running) -> tonic::Status {
        let Subscription { served, mut told } = self;
        let stopping = runs.begin(served.shutdown_within(TEN_SECONDS));
        let last = runs.block_on("the subscription", async {
            loop {
                match told.message().await {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("the client is told nothing"),
                    Err(last) => return last,
                }
            }
        });
        let stopped = runs.block_on("the server's stop", stopping);
        stopped.expect("it does not panic").expect("it stops");
        last
    }
}

impl Coordinator {
    /// A client subscribed to `target` at the App: a stream, or an aggregate's.
    pub(crate) fn subscribes(&mut self, target: Target) -> Subscription {
        let allowed = Allowlist::none().read(ReadOp::Subscribe);
        let (ours, theirs) = self.hosted().block_outside(connected());
        let served = self.served_over(theirs, allowed);
        let hosted = self.hosted();
        let channel = hosted.block_outside(channel_over(ours, Arc::default()));
        let request = SubscribeRequest {
            target: Some(target),
        };
        let mut client = EventStreamServiceClient::new(channel);
        let opened = hosted.block_outside(client.subscribe(request));
        let mut subscription = Subscription {
            served,
            told: opened.expect("subscribed").into_inner(),
        };
        let first = hosted.block_outside(subscription.next());
        assert!(matches!(first.what, Some(What::Connected(_))), "{first:?}");
        subscription
    }

    /// A client of the App that may send `aggregate` the command `command`.
    pub(crate) fn client(&mut self, aggregate: &str, command: &str) -> Client {
        let allowed = Allowlist::none();
        let allowed = allowed.send(
            BodyKind::Command,
            self.business(aggregate).type_url(command),
        );
        let (ours, theirs) = self.hosted().block_outside(connected());
        let served = self.served_over(theirs, allowed);
        let channel = channel_over(ours, Arc::default());
        Client {
            _served: served,
            channel: self.hosted().block_outside(channel),
        }
    }

    /// A client that reads at the App.
    pub(crate) fn reader(&mut self) -> Reader {
        let (ours, theirs) = self.hosted().block_outside(connected());
        let served = self.served_over(theirs, Allowlist::none().read(ReadOp::Events));
        self.reader_over(ours, served)
    }

    /// A client that reads at `copy`, another process of the application.
    pub(crate) fn reader_at(&mut self, copy: &hosted::Running) -> Reader {
        let (ours, theirs) = self.hosted().block_outside(connected());
        let time = Arc::clone(&self.hosted().clock);
        let allowed = Allowlist::none().read(ReadOp::Events);
        self.reader_over(ours, copy.served_over(theirs, allowed, time))
    }

    fn reader_over(&mut self, ours: TcpStream, served: Running) -> Reader {
        let channel = channel_over(ours, Arc::default());
        let channel = self.hosted().block_outside(channel);
        Reader {
            _served: served,
            client: EventQueryServiceClient::new(channel),
        }
    }

    /// The App, started, served to whoever comes by `line`.
    pub(crate) fn served_on(&mut self, line: &Line, allowed: Allowlist) -> Running {
        let time = Arc::clone(&self.hosted().clock);
        self.started().served(line.opens(), allowed, time)
    }

    /// The `at`th process beside the scenario's own.
    pub(crate) fn elsewhere(&mut self, at: usize) -> &mut Coordinator {
        &mut self.apps.processes[at].world
    }

    /// [`hosted::Running::served_over`], of the App, started.
    fn served_over(&mut self, end: TcpStream, allowed: Allowlist) -> Running {
        let time = Arc::clone(&self.hosted().clock);
        self.started().served_over(end, allowed, time)
    }
}

impl hosted::Running {
    /// Its App, served over `end` alone to who may do what `allowed` lists.
    fn served_over(&self, end: TcpStream, allowed: Allowlist, time: Arc<ManualClock>) -> Running {
        let one = tonic::codegen::tokio_stream::once(Ok(end));
        self.served(
            one.chain(tonic::codegen::tokio_stream::pending()),
            allowed,
            time,
        )
    }

    /// Its App, served over each of `ends` to who may do what `allowed` lists.
    pub(crate) fn served<E>(&self, ends: E, allowed: Allowlist, time: Arc<ManualClock>) -> Running
    where
        E: tonic::codegen::tokio_stream::Stream<Item = std::io::Result<TcpStream>>
            + Send
            + Unpin
            + 'static,
    {
        let running = self;
        let app = Arc::clone(&running.app);
        let store = Arc::clone(&running.store);
        let served = async move {
            let spawn = Arc::new(TokioSpawn::current());
            let read = reads(store, app.exposure().clone(), &app);
            let commands = ServedApp::new(app);
            let edge = edge(
                commands,
                read,
                Allowed(allowed),
                spawn.clone(),
                time.clone(),
            );
            let listener = Listener::incoming(ends, Arrival::Loopback);
            let server = Server::builder(spawn, time).listen(listener);
            serve(server, edge).bind().await.expect("served")
        };
        running.block_on("the serving", served)
    }
}
