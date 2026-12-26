//! Other processes that hold streams of an aggregate that the scenario's App
//! sends to: each an App of its own ([`crate::tests::hosted`]) on its own
//! file, served as an embedded application is served, over one connection
//! that either side opened. The App registers the aggregate as elsewhere
//! (`Registry::remote`), and hands in what picks the connection for a stream
//! ([`Reached`]). All of them run in this one program: what crosses a
//! connection is all that they share.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_coordinator::{Allowlist, Arrival, BodyKind, ReadOp};
use angzarr_coordinator_grpc::{Listener, Running, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    Accepted, AcceptedSync, CommandHandlerCoordinatorService, CommandResult, CommandSyncResult,
    DeleteStreamResponse, EndStreamRequest, EndStreamResponse, HandleSyncRequest,
    RecordSyncRequest, StreamAdminService,
};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{CommandBook, Cover, DeleteStreamRequest, ReferenceBook, Uuid};
use angzarr_embedded::Registry;
use angzarr_embedded::Remote;
use angzarr_embedded_host::{RemoteCoordinator, TokioSpawn};
use angzarr_embedded_serve::{edge, reads, serve, ServedApp};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::event_stream_service_client::EventStreamServiceClient;
use angzarr_proto_transport_distributed::v1::{
    subscribe_request, AggregateFrom, SubscribeRequest, SubscribeResponse,
};
use hyper_util::rt::TokioIo;
use tokio::net::{TcpListener, TcpStream};
use tonic::codegen::tokio_stream::StreamExt as _;
use tonic::transport::{Channel, Endpoint, Uri};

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

/// Another process, which holds one stream, and the connection to it.
pub(crate) struct Process {
    pub(crate) world: Box<Coordinator>,
    /// It serves for as long as this is held.
    _served: Running,
    /// How often its connection was asked for: again, once it is lost.
    asked: Arc<AtomicUsize>,
    /// What reaches it.
    client: RemoteCoordinator<Channel>,
    root: Uuid,
}

/// The connection for each stream of an aggregate held elsewhere, as the
/// App's platform says it.
#[derive(Clone)]
pub(crate) struct Reached {
    aggregate: String,
    by: Arc<Vec<(Uuid, RemoteCoordinator<Channel>)>>,
}

/// A connection within this machine: the end of who connected, and that of who
/// accepted, where nothing listens any more.
async fn connected() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let at = listener.local_addr().expect("an address");
    let (opened, accepted) = tokio::join!(TcpStream::connect(at), listener.accept());
    let (accepted, _) = accepted.expect("accepted");
    (opened.expect("connected"), accepted)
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

impl Process {
    /// Another process, holding `stream`, connected by `opened`, whose
    /// aggregate takes `messages`: the bare names of commands, then of facts.
    pub(crate) fn holding(
        w: &mut Coordinator,
        stream: &Cover,
        (commands, facts): (&[&str], &[&str]),
        opened: OpenedBy,
    ) -> Process {
        let mut world = Box::new(Coordinator::on_an_app());
        let business = world.business(&stream.aggregate);
        let mut allowed = Allowlist::none();
        for command in commands {
            business.sent(command);
            allowed = allowed.send(BodyKind::Command, business.type_url(command));
        }
        for fact in facts {
            business.declare_fact(fact);
            allowed = allowed.send(BodyKind::Fact, business.type_url(fact));
        }
        let (connecting, accepted) = w.hosted().block_outside(connected());
        let (ours, theirs) = match opened {
            OpenedBy::This => (connecting, accepted),
            OpenedBy::Other => (accepted, connecting),
        };
        let served = world.served_over(theirs, allowed);
        let asked = Arc::<AtomicUsize>::default();
        let channel = channel_over(ours, Arc::clone(&asked));
        let channel = w.hosted().block_outside(channel);
        let client = CommandHandlerCoordinatorServiceClient::new(channel);
        let time = Arc::clone(&w.hosted().clock);
        Process {
            world,
            _served: served,
            asked,
            client: RemoteCoordinator::new(&stream.aggregate, client, time),
            root: stream.root.clone().expect("a rooted stream"),
        }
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
        let by = processes.iter().map(|p| (p.root.clone(), p.client.clone()));
        Reached {
            aggregate: aggregate.to_string(),
            by: Arc::new(by.collect()),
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
        self.to(book.cover.as_ref()).handle(book, deadline)
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        self.to(book.cover.as_ref()).record(book, deadline)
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
        runs: &crate::tests::hosted::Running,
        book: CommandBook,
        within: Duration,
    ) -> tokio::task::JoinHandle<Result<(), tonic::Status>> {
        let mut client = CommandHandlerCoordinatorServiceClient::new(self.channel.clone());
        let mut request = tonic::Request::new(book);
        request.set_timeout(within);
        runs.begin(async move { client.handle(request).await.map(drop) })
    }
}

/// A client that is subscribed to an aggregate of the scenario's App, over a
/// connection to it.
pub(crate) struct Subscriber {
    served: Running,
    books: tonic::Streaming<SubscribeResponse>,
}

impl Subscriber {
    /// The App's server stops, and the client reads on to the end: what it is told
    /// last. `runs` is what the server runs on.
    pub(crate) fn stopped(self, runs: &crate::tests::hosted::Running) -> tonic::Status {
        let Subscriber { served, mut books } = self;
        let stopping = runs.begin(served.shutdown());
        let told = runs.block_on("the subscription", async {
            loop {
                match books.message().await {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("the client is told nothing"),
                    Err(told) => return told,
                }
            }
        });
        let stopped = runs.block_on("the server's stop", stopping);
        stopped.expect("it does not panic").expect("it stops");
        told
    }
}

impl Coordinator {
    /// A client that is subscribed to `aggregate`.
    pub(crate) fn subscribes(&mut self, aggregate: &str) -> Subscriber {
        let (ours, theirs) = self.hosted().block_outside(connected());
        let served = self.served_over(theirs, Allowlist::none().read(ReadOp::Subscribe));
        let channel = channel_over(ours, Arc::default());
        let channel = self.hosted().block_outside(channel);
        let mut client = EventStreamServiceClient::new(channel);
        let from = AggregateFrom {
            aggregate: aggregate.to_string(),
        };
        let request = SubscribeRequest {
            target: Some(subscribe_request::Target::Aggregate(from)),
        };
        let books = self.hosted().block_outside(client.subscribe(request));
        Subscriber {
            served,
            books: books.expect("subscribed").into_inner(),
        }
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

    /// The App, started, served over `end` alone to who may send what
    /// `allowed` lists.
    fn served_over(&mut self, end: TcpStream, allowed: Allowlist) -> Running {
        let time = Arc::clone(&self.hosted().clock);
        let running = self.started();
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
            let one = tonic::codegen::tokio_stream::once(Ok::<_, std::io::Error>(end));
            let one = one.chain(tonic::codegen::tokio_stream::pending());
            let listener = Listener::incoming(one, Arrival::Loopback);
            let server = Server::builder(spawn, time).listen(listener);
            serve(server, edge).bind().await.expect("served")
        };
        running.block_on("the serving", served)
    }
}
