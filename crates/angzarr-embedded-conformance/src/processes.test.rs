//! Other processes that hold streams of an aggregate that the scenario's App
//! sends to: each an App of its own ([`crate::tests::hosted`]) on its own
//! file, served as an embedded application is served, over one connection
//! that either side opened. The App registers the aggregate as elsewhere
//! (`Registry::remote`), and hands in what picks the connection for a stream
//! ([`Reached`]). All of them run in this one program: what crosses a
//! connection is all that they share.

use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Mutex};

use angzarr_coordinator::{Allowlist, Arrival, BodyKind};
use angzarr_coordinator_grpc::{BoundEndpoint, Listener, Running, Server};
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
use angzarr_embedded_host::{RemoteCoordinator, TokioSpawn, TokioTime};
use angzarr_embedded_serve::{edge, reads, serve, ServedApp};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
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
    served: Running,
    /// Where the connection was accepted: one more would wait there.
    accepting: TcpListener,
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

/// A connection within this machine: the end of who connected, that of who
/// accepted, and where it was accepted.
async fn connected() -> (TcpStream, TcpStream, TcpListener) {
    let accepting = TcpListener::bind("127.0.0.1:0").expect("a free port");
    accepting.set_nonblocking(true).expect("set");
    let at: SocketAddr = accepting.local_addr().expect("an address");
    let listener = accepting.try_clone().expect("the same listener");
    let listener = tokio::net::TcpListener::from_std(listener).expect("in a runtime");
    let (opened, accepted) = tokio::join!(TcpStream::connect(at), listener.accept());
    let (accepted, _) = accepted.expect("accepted");
    (opened.expect("connected"), accepted, accepting)
}

/// The channel over `end` and no other connection: one that is lost is not
/// opened again.
async fn channel_over(end: TcpStream) -> Channel {
    let end = Mutex::new(Some(end));
    let once = tower::service_fn(move |_: Uri| {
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
        let (connecting, accepted, accepting) = w.hosted().block_outside(connected());
        let (ours, theirs) = match opened {
            OpenedBy::This => (connecting, accepted),
            OpenedBy::Other => (accepted, connecting),
        };
        let served = world.served_over(theirs, allowed);
        let channel = w.hosted().block_outside(channel_over(ours));
        let client = CommandHandlerCoordinatorServiceClient::new(channel);
        let time = Arc::clone(&w.hosted().clock);
        Process {
            world,
            served,
            accepting,
            client: RemoteCoordinator::new(&stream.aggregate, client, time),
            root: stream.root.clone().expect("a rooted stream"),
        }
    }

    /// It was reached over the one connection it has, and it listens nowhere:
    /// nothing else connected to where that one was accepted.
    pub(crate) fn has_one_connection(&self) {
        let another = self.accepting.accept();
        let none = another.expect_err("no other connection");
        assert_eq!(none.kind(), std::io::ErrorKind::WouldBlock);
        let listens = self.served.bound().endpoints();
        let handed = BoundEndpoint::Incoming {
            arrival: Arrival::Loopback,
        };
        assert_eq!(listens, [handed]);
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

    /// The aggregate registered as held elsewhere.
    pub(crate) fn register(&self, registry: &mut Registry) {
        let registered = registry.remote(&self.aggregate, self.clone(), self.clone());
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

impl Coordinator {
    /// The App, started, served over `end` alone to who may send what
    /// `allowed` lists.
    fn served_over(&mut self, end: TcpStream, allowed: Allowlist) -> Running {
        let sampled = self.sampled_now();
        let running = self.started();
        let app = Arc::clone(&running.app);
        let store = Arc::clone(&running.store);
        let served = async move {
            let spawn = Arc::new(TokioSpawn::current());
            let read = reads(store, app.exposure().clone(), &app);
            let commands = ServedApp::new(app, move || sampled.clone());
            let time = Arc::new(TokioTime::new());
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
